//! The internal messages that move keys between nodes, and the refusals a
//! node sends instead of running a command for a key it doesn't serve.
//!
//! | Message | Arguments |
//! |---|---|
//! | `NODE.PREPARE` | `<epoch> <next epoch> <vnodes> <node>...` |
//! | `NODE.IMPORT` | `<next epoch>` then, per key, `<key> S <value>` or `<key> L <n> <item>...` |
//! | `NODE.COMMIT` | `<next epoch>` |
//!
//! A `PREPARE` reply (the snapshot of a node's outgoing keys) is an array of
//! `[key, "string", value]` and `[key, "list", [item, ...]]` entries.

use bytes::Bytes;
use micro_redis::db::Value;
use micro_redis::Frame;

use crate::Ring;

/// Why a node refused a command. A refused command was not executed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The node doesn't own the key under its committed ring, which is at
    /// this epoch.
    Moved(u64),
    /// The node owns the key but it is moving away in the change to this
    /// epoch, so it is frozen until that change commits.
    TryAgain(u64),
}

impl Refusal {
    /// The epoch the refusal names.
    pub fn epoch(self) -> u64 {
        match self {
            Refusal::Moved(e) | Refusal::TryAgain(e) => e,
        }
    }

    pub fn to_frame(self) -> Frame {
        match self {
            Refusal::Moved(e) => Frame::error(format!("MOVED {e}")),
            Refusal::TryAgain(e) => Frame::error(format!("TRYAGAIN {e}")),
        }
    }

    /// The refusal in `reply`, if it is one.
    pub fn parse(reply: &Frame) -> Option<Refusal> {
        let Frame::Error(msg) = reply else {
            return None;
        };
        let (kind, epoch) = msg.split_once(' ')?;
        let epoch = epoch.parse().ok()?;
        match kind {
            "MOVED" => Some(Refusal::Moved(epoch)),
            "TRYAGAIN" => Some(Refusal::TryAgain(epoch)),
            _ => None,
        }
    }
}

/// One key and its whole value, as it travels from the old owner to the new.
pub type Entry = (Bytes, Value);

fn num(n: impl ToString) -> Bytes {
    Bytes::from(n.to_string())
}

fn parse_num<T: std::str::FromStr>(arg: Option<&Bytes>, what: &str) -> Result<T, String> {
    let arg = arg.ok_or_else(|| format!("missing {what}"))?;
    std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("{what} is not a valid number"))
}

/// `NODE.PREPARE <epoch> <next epoch> <vnodes> <node>...`
pub fn prepare_args(epoch: u64, next_epoch: u64, next_ring: &Ring) -> Vec<Bytes> {
    let mut args = vec![
        Bytes::from_static(b"NODE.PREPARE"),
        num(epoch),
        num(next_epoch),
        num(next_ring.vnodes()),
    ];
    args.extend(next_ring.nodes().map(|n| Bytes::from(n.to_string())));
    args
}

/// The inverse of [`prepare_args`]: `(epoch, next_epoch, next_ring)`.
/// `args` includes the command name.
pub fn parse_prepare(args: &[Bytes]) -> Result<(u64, u64, Ring), String> {
    let epoch = parse_num(args.get(1), "epoch")?;
    let next_epoch: u64 = parse_num(args.get(2), "next epoch")?;
    let vnodes: usize = parse_num(args.get(3), "vnodes")?;
    if next_epoch <= epoch {
        return Err("the next epoch must be greater than the current one".into());
    }
    let mut nodes = Vec::new();
    for node in args.iter().skip(4) {
        nodes.push(
            std::str::from_utf8(node)
                .map_err(|_| "node address is not UTF-8".to_string())?
                .to_string(),
        );
    }
    Ok((epoch, next_epoch, Ring::with_nodes(vnodes, nodes)))
}

/// `NODE.COMMIT <next epoch>`
pub fn commit_args(next_epoch: u64) -> Vec<Bytes> {
    vec![Bytes::from_static(b"NODE.COMMIT"), num(next_epoch)]
}

/// The inverse of [`commit_args`]. `args` includes the command name.
pub fn parse_commit(args: &[Bytes]) -> Result<u64, String> {
    if args.len() != 2 {
        return Err("expected NODE.COMMIT <epoch>".into());
    }
    parse_num(args.get(1), "epoch")
}

/// A `PREPARE` reply: every outgoing key with its value.
pub fn snapshot_frame(entries: &[Entry]) -> Frame {
    Frame::Array(
        entries
            .iter()
            .map(|(key, value)| {
                let (kind, value) = match value {
                    Value::Str(s) => ("string", Frame::Bulk(s.clone())),
                    Value::List(items) => (
                        "list",
                        Frame::Array(items.iter().cloned().map(Frame::Bulk).collect()),
                    ),
                };
                Frame::Array(vec![Frame::Bulk(key.clone()), Frame::bulk(kind), value])
            })
            .collect(),
    )
}

/// The inverse of [`snapshot_frame`].
pub fn parse_snapshot(frame: &Frame) -> Result<Vec<Entry>, String> {
    let items = match frame {
        Frame::Array(items) => items,
        Frame::Error(msg) => return Err(msg.clone()),
        other => return Err(format!("expected a snapshot array, got {other:?}")),
    };
    items
        .iter()
        .map(|item| match item {
            Frame::Array(parts) => match parts.as_slice() {
                [Frame::Bulk(key), Frame::Bulk(kind), Frame::Bulk(s)] if kind == "string" => {
                    Ok((key.clone(), Value::Str(s.clone())))
                }
                [Frame::Bulk(key), Frame::Bulk(kind), Frame::Array(list)] if kind == "list" => {
                    let items = list
                        .iter()
                        .map(|i| match i {
                            Frame::Bulk(b) => Ok(b.clone()),
                            other => Err(format!("expected a list item, got {other:?}")),
                        })
                        .collect::<Result<_, _>>()?;
                    Ok((key.clone(), Value::List(items)))
                }
                _ => Err(format!("malformed snapshot entry {parts:?}")),
            },
            other => Err(format!("expected a snapshot entry, got {other:?}")),
        })
        .collect()
}

/// How many arguments `entry` takes up in an `IMPORT`.
pub fn import_len(entry: &Entry) -> usize {
    match &entry.1 {
        Value::Str(_) => 3,
        Value::List(items) => 3 + items.len(),
    }
}

/// `NODE.IMPORT <next epoch> <key> S <value> <key> L <n> <item>... ...`
pub fn import_args(next_epoch: u64, entries: &[Entry]) -> Vec<Bytes> {
    let mut args = vec![Bytes::from_static(b"NODE.IMPORT"), num(next_epoch)];
    for (key, value) in entries {
        args.push(key.clone());
        match value {
            Value::Str(s) => {
                args.push(Bytes::from_static(b"S"));
                args.push(s.clone());
            }
            Value::List(items) => {
                args.push(Bytes::from_static(b"L"));
                args.push(num(items.len()));
                args.extend(items.iter().cloned());
            }
        }
    }
    args
}

/// The inverse of [`import_args`]: `(next_epoch, entries)`. `args` includes
/// the command name.
pub fn parse_import(args: &[Bytes]) -> Result<(u64, Vec<Entry>), String> {
    let epoch = parse_num(args.get(1), "epoch")?;
    let mut rest = args.iter().skip(2);
    let mut entries = Vec::new();
    while let Some(key) = rest.next() {
        let kind = rest.next().ok_or("missing value type")?;
        let value = match &kind[..] {
            b"S" => Value::Str(rest.next().ok_or("missing string value")?.clone()),
            b"L" => {
                let n: usize = parse_num(rest.next(), "list length")?;
                let items: std::collections::VecDeque<Bytes> =
                    rest.by_ref().take(n).cloned().collect();
                if items.len() != n {
                    return Err("list is shorter than its length".into());
                }
                Value::List(items)
            }
            _ => return Err("value type must be S or L".into()),
        };
        entries.push((key.clone(), value));
    }
    Ok((epoch, entries))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::from(s.to_string())
    }

    fn entries() -> Vec<Entry> {
        vec![
            (b("s"), Value::Str(b("v"))),
            (b("l"), Value::List([b("a"), b("b")].into())),
            (b("empty"), Value::List(Default::default())),
            (b("bin\r\n"), Value::Str(b(""))),
        ]
    }

    #[test]
    fn refusals_round_trip() {
        for r in [Refusal::Moved(3), Refusal::TryAgain(9)] {
            assert_eq!(Refusal::parse(&r.to_frame()), Some(r));
        }
        assert_eq!(Refusal::parse(&Frame::error("WRONGTYPE Operation")), None);
        assert_eq!(Refusal::parse(&Frame::error("MOVED x")), None);
        assert_eq!(Refusal::parse(&Frame::ok()), None);
    }

    #[test]
    fn snapshot_round_trip() {
        let e = entries();
        assert_eq!(parse_snapshot(&snapshot_frame(&e)).unwrap(), e);
        assert!(parse_snapshot(&Frame::error("ERR x")).is_err());
    }

    #[test]
    fn import_round_trip() {
        let e = entries();
        let args = import_args(4, &e);
        assert_eq!(args.len(), 2 + e.iter().map(import_len).sum::<usize>());
        assert_eq!(parse_import(&args).unwrap(), (4, e));
        let mut short = import_args(4, &[(b("l"), Value::List([b("a")].into()))]);
        short.pop();
        assert!(parse_import(&short).is_err());
    }

    #[test]
    fn prepare_and_commit_round_trip() {
        let ring = Ring::with_nodes(7, ["a:1", "b:2"]);
        assert_eq!(
            parse_prepare(&prepare_args(2, 3, &ring)).unwrap(),
            (2, 3, ring)
        );
        assert!(parse_prepare(&prepare_args(3, 3, &Ring::new(1))).is_err());
        assert_eq!(parse_commit(&commit_args(5)).unwrap(), 5);
    }
}
