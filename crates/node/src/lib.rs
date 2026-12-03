//! Storage node: the reference Micro-Redis key space, an ownership check in
//! front of it, and the internal `NODE.*` commands that move keys.
//!
//! # Ownership
//!
//! A node is either `Stable` at an epoch, or `Moving` from its epoch to the
//! next one while a membership change is under way. It serves a key only if
//! its committed ring maps the key to it and, during a change, the key isn't
//! leaving. Anything else is refused with `MOVED <epoch>` or `TRYAGAIN <next
//! epoch>`, and a refused command is never executed.
//!
//! The ownership state sits behind one mutex. A client command holds it from
//! the ownership check until it has executed, and `PREPARE`, `IMPORT` and
//! `COMMIT` hold it while they change state and touch the key space. So
//! "check + execute" is atomic with respect to freezing and committing: a
//! write either ran before the freeze (and is in the snapshot) or is refused.
//! Command execution is synchronous, so the lock is never held across an
//! `.await`. Lock order is always ownership state, then key space.
//!
//! # Leaving the cluster
//!
//! Once `remove-node` has returned, the operator may stop the node, and a
//! router may then find its connection dead. The router retries the write if
//! the node is off the ring, which is only safe if every write this node ever
//! executed has been answered. So a node that is leaving answers `COMMIT` only
//! after the replies to all its writes are in the sockets (see [`Unsent`]).
//!
//! # Internal commands
//!
//! | Command | Reply |
//! |---|---|
//! | `NODE.KEYCOUNT` | how many keys the node holds |
//! | `NODE.STATE` | `[epoch, next epoch or -1, keycount, own address]` |
//! | `NODE.PREPARE <e> <e'> <vnodes> <node>...` | freeze outgoing keys, reply with their snapshot |
//! | `NODE.IMPORT <e'> <key> S <v> / <key> L <n> <item>...` | store incoming keys, reply `OK` |
//! | `NODE.COMMIT <e'>` | switch to the new ring, drop keys given away, reply `OK` |
//!
//! Each of them is idempotent, so the coordinator can resend after a
//! connection error. A message that arrives late, after the change it belongs
//! to has committed, finds the node at a different epoch and is refused with
//! an error, without effect.

use std::io;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use micro_redis::cmd::Command;
use micro_redis::connection::Connection;
use micro_redis::db::Value;
use micro_redis::{Db, Frame};
use mrc_common::proto::{self, Entry, Refusal};
use mrc_common::{net, Ring};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// Which keys this node serves.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Ownership {
    Stable {
        epoch: u64,
        ring: Ring,
    },
    Moving {
        epoch: u64,
        ring: Ring,
        next_epoch: u64,
        next_ring: Ring,
    },
}

impl Ownership {
    fn epoch(&self) -> u64 {
        match self {
            Ownership::Stable { epoch, .. } | Ownership::Moving { epoch, .. } => *epoch,
        }
    }

    /// The committed ring.
    fn ring(&self) -> &Ring {
        match self {
            Ownership::Stable { ring, .. } | Ownership::Moving { ring, .. } => ring,
        }
    }

    /// Why `me` must not serve `key` right now, if it mustn't.
    ///
    /// This looks at the key's position on the ring, not at whether the key
    /// exists, so a `SET` that would create a key in a moving range is
    /// refused too.
    fn refusal(&self, me: &str, key: &[u8]) -> Option<Refusal> {
        let owns = self.ring().owner(key) == Some(me);
        match self {
            Ownership::Stable { epoch, .. } => (!owns).then_some(Refusal::Moved(*epoch)),
            // Incoming keys stay refused until COMMIT.
            Ownership::Moving { epoch, .. } if !owns => Some(Refusal::Moved(*epoch)),
            Ownership::Moving {
                next_epoch,
                next_ring,
                ..
            } => (next_ring.owner(key) != Some(me)).then_some(Refusal::TryAgain(*next_epoch)),
        }
    }

    /// Would a `PREPARE` that starts from epoch `from` apply to this state?
    ///
    /// A fresh node (epoch 0, empty ring) accepts any starting epoch: it
    /// joins a cluster that has already been through changes it wasn't part
    /// of. That is safe only because a fresh node holds no keys; the
    /// coordinator checks that before it starts a change.
    fn starts_from(epoch: u64, ring: &Ring, from: u64) -> bool {
        epoch == from || (epoch == 0 && ring.is_empty())
    }
}

/// A storage node: its address as it appears on the ring, its ownership
/// state and its key space.
pub struct Node {
    me: String,
    state: Mutex<Ownership>,
    db: Db,
    /// How many executed writes have replies that aren't in a socket yet.
    unsent: Arc<watch::Sender<usize>>,
}

/// Held from a write's execution until its reply has been flushed. Dropping
/// it, also when the connection breaks, counts the write as answered.
#[derive(Debug)]
pub struct Unsent(Arc<watch::Sender<usize>>);

impl Unsent {
    fn new(count: &Arc<watch::Sender<usize>>) -> Unsent {
        count.send_modify(|n| *n += 1);
        Unsent(count.clone())
    }
}

impl Drop for Unsent {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

impl Node {
    /// A fresh node, at epoch 0 with an empty ring. It owns nothing until a
    /// `PREPARE`/`COMMIT` pair brings it into the cluster.
    pub fn new(me: impl Into<String>) -> Node {
        Node {
            me: me.into(),
            state: Mutex::new(Ownership::Stable {
                epoch: 0,
                ring: Ring::new(1),
            }),
            db: Db::new(),
            unsent: Arc::new(watch::Sender::new(0)),
        }
    }

    /// This node's address on the ring.
    pub fn addr(&self) -> &str {
        &self.me
    }

    fn lock(&self) -> MutexGuard<'_, Ownership> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn key_count(&self) -> usize {
        self.db.with_data(|data| data.len())
    }

    /// Run one request and return its reply.
    pub fn handle(&self, request: Frame) -> Frame {
        self.execute(request).0
    }

    /// Run one request. If it was a write that executed, the caller must hold
    /// on to the [`Unsent`] until the reply has been flushed.
    pub fn execute(&self, request: Frame) -> (Frame, Option<Unsent>) {
        let name = net::command_name(&request).unwrap_or_default();
        if name.starts_with("NODE.") {
            let Some(args) = net::request_args(&request) else {
                return (
                    Frame::error("ERR Protocol error: expected an array of bulk strings"),
                    None,
                );
            };
            return (self.internal(&name, &args), None);
        }
        let cmd = match Command::parse(request) {
            Ok(cmd) => cmd,
            Err(err) => return (err, None),
        };
        let state = self.lock();
        // A multi-key EXISTS is refused as a whole if any key would be. The
        // refusal with the highest epoch is the one most likely to tell the
        // router its ring is out of date.
        let refusal = keys_of(&cmd)
            .iter()
            .filter_map(|key| state.refusal(&self.me, key))
            .max_by_key(|r| r.epoch());
        match refusal {
            Some(refusal) => (refusal.to_frame(), None),
            // Still holding `state`: see the module docs. Counting under the
            // same lock means that after `PREPARE` no unanswered write on a
            // frozen key is missing from the count.
            None => {
                let unsent = matches!(cmd, Command::Set(..) | Command::Push { .. })
                    .then(|| Unsent::new(&self.unsent));
                (cmd.execute(&self.db), unsent)
            }
        }
    }

    /// Wait until every write this node executed has been answered, if it has
    /// left the ring. A node that left executes nothing, so the count only
    /// falls. A node that is still on the ring doesn't wait: it keeps taking
    /// writes, and nobody is about to stop it.
    async fn drained_if_removed(&self) {
        let removed = matches!(
            &*self.lock(),
            Ownership::Stable { ring, .. } if !ring.contains(&self.me)
        );
        if removed {
            // Fails only if the sender is gone, and `self` holds it.
            let _ = self.unsent.subscribe().wait_for(|n| *n == 0).await;
        }
    }

    fn internal(&self, name: &str, args: &[Bytes]) -> Frame {
        let result = match (name, args.len()) {
            ("NODE.KEYCOUNT", 1) => Ok(Frame::Integer(self.key_count() as i64)),
            ("NODE.STATE", 1) => Ok(self.state_reply()),
            ("NODE.PREPARE", n) if n >= 4 => self.prepare(args),
            ("NODE.IMPORT", n) if n >= 2 => self.import(args),
            ("NODE.COMMIT", 2) => self.commit(args),
            _ => Err(format!(
                "unknown command or wrong number of arguments for '{name}'"
            )),
        };
        result.unwrap_or_else(|msg| Frame::error(format!("ERR {msg}")))
    }

    fn state_reply(&self) -> Frame {
        let state = self.lock();
        let next = match &*state {
            Ownership::Stable { .. } => -1,
            Ownership::Moving { next_epoch, .. } => *next_epoch as i64,
        };
        Frame::Array(vec![
            Frame::Integer(state.epoch() as i64),
            Frame::Integer(next),
            Frame::Integer(self.key_count() as i64),
            Frame::bulk(self.me.clone()),
        ])
    }

    /// `NODE.PREPARE <e> <e'> <vnodes> <node>...`: start moving to `e'`.
    ///
    /// Under one hold of the lock: become `Moving`, which freezes every key
    /// this node gives away, and snapshot exactly those keys. No write can
    /// slip in between, so the snapshot is final.
    fn prepare(&self, args: &[Bytes]) -> Result<Frame, String> {
        let (from, to, next_ring) = proto::parse_prepare(args)?;
        let mut state = self.lock();
        match &*state {
            Ownership::Stable { epoch, ring } if Ownership::starts_from(*epoch, ring, from) => {
                if !ring.contains(&self.me) && !next_ring.contains(&self.me) {
                    return Err(format!(
                        "{} is in neither the current nor the next ring; check the node's --advertise address",
                        self.me
                    ));
                }
                eprintln!("prepare: epoch {epoch} -> {to}");
                *state = Ownership::Moving {
                    epoch: *epoch,
                    ring: ring.clone(),
                    next_epoch: to,
                    next_ring,
                };
            }
            // A resend of the PREPARE we already applied. The frozen keys
            // can't have changed, so the snapshot below is the same one.
            Ownership::Moving {
                epoch,
                ring,
                next_epoch,
                next_ring: pending,
            } if *next_epoch == to
                && *pending == next_ring
                && Ownership::starts_from(*epoch, ring, from) => {}
            other => {
                return Err(format!(
                    "PREPARE {from} -> {to} doesn't apply to this node's state ({})",
                    describe(other)
                ))
            }
        }
        let Ownership::Moving {
            ring, next_ring, ..
        } = &*state
        else {
            unreachable!("just became Moving")
        };
        let mut outgoing: Vec<Entry> = self.db.with_data(|data| {
            data.iter()
                .filter(|(key, _)| {
                    ring.owner(key) == Some(&self.me) && next_ring.owner(key) != Some(&self.me)
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect()
        });
        outgoing.sort_by(|a, b| a.0.cmp(&b.0));
        eprintln!("prepare: {} key(s) outgoing", outgoing.len());
        Ok(proto::snapshot_frame(&outgoing))
    }

    /// `NODE.IMPORT <e'> ...`: store keys that become ours at `e'`.
    ///
    /// They stay refused until `COMMIT`, so storing them is invisible to
    /// clients. Whole values are replaced, so a resend is harmless.
    fn import(&self, args: &[Bytes]) -> Result<Frame, String> {
        let (to, entries) = proto::parse_import(args)?;
        let state = self.lock();
        let Ownership::Moving {
            ring,
            next_epoch,
            next_ring,
            ..
        } = &*state
        else {
            return Err(format!(
                "IMPORT for epoch {to} but this node isn't moving ({})",
                describe(&state)
            ));
        };
        if *next_epoch != to {
            return Err(format!(
                "IMPORT for epoch {to} but this node is moving to {next_epoch}"
            ));
        }
        // Check every key before storing any, so a bad batch has no effect.
        if let Some((key, _)) = entries.iter().find(|(key, _)| {
            ring.owner(key) == Some(&self.me) || next_ring.owner(key) != Some(&self.me)
        }) {
            return Err(format!(
                "IMPORT of key {:?}, which isn't incoming here",
                String::from_utf8_lossy(key)
            ));
        }
        let n = entries.len();
        self.db.with_data(|data| {
            for (key, value) in entries {
                data.insert(key, value);
            }
        });
        eprintln!("import: {n} key(s) for epoch {to}");
        Ok(Frame::ok())
    }

    /// `NODE.COMMIT <e'>`: switch to the new ring and drop every key it no
    /// longer maps here. By the time this arrives, their new owners hold
    /// them: the coordinator commits only after every `IMPORT` is
    /// acknowledged.
    fn commit(&self, args: &[Bytes]) -> Result<Frame, String> {
        let to = proto::parse_commit(args)?;
        let mut state = self.lock();
        match &*state {
            Ownership::Moving {
                next_epoch,
                next_ring,
                ..
            } if *next_epoch == to => {
                let ring = next_ring.clone();
                let before = self.key_count();
                self.db
                    .with_data(|data| data.retain(|key, _| ring.owner(key) == Some(&self.me)));
                let dropped = before - self.key_count();
                *state = Ownership::Stable { epoch: to, ring };
                eprintln!("commit: epoch {to}, dropped {dropped} key(s) given away");
                Ok(Frame::ok())
            }
            Ownership::Stable { epoch, .. } if *epoch == to => Ok(Frame::ok()),
            other => Err(format!(
                "COMMIT {to} doesn't apply to this node's state ({})",
                describe(other)
            )),
        }
    }

    /// The node's whole value for `key`, bypassing the ownership check.
    /// For tests.
    pub fn peek(&self, key: &[u8]) -> Option<Value> {
        self.db.with_data(|data| data.get(key).cloned())
    }
}

fn describe(state: &Ownership) -> String {
    match state {
        Ownership::Stable { epoch, .. } => format!("stable at epoch {epoch}"),
        Ownership::Moving {
            epoch, next_epoch, ..
        } => format!("moving from epoch {epoch} to {next_epoch}"),
    }
}

/// The keys a command touches.
fn keys_of(cmd: &Command) -> &[Bytes] {
    match cmd {
        Command::Get(key) | Command::Set(key, _) | Command::LLen(key) => std::slice::from_ref(key),
        Command::Push { key, .. } | Command::LRange { key, .. } => std::slice::from_ref(key),
        Command::Exists(keys) => keys,
        Command::Ping(_) | Command::Select(_) => &[],
    }
}

/// Serve `node` on `listener` forever.
pub async fn run(listener: TcpListener, node: Arc<Node>) -> io::Result<()> {
    net::accept_loop(listener, move |socket| serve(socket, node.clone())).await
}

/// Answer one connection's requests, in order, until it hangs up.
async fn serve(socket: TcpStream, node: Arc<Node>) -> io::Result<()> {
    let mut conn = Connection::new(socket);
    loop {
        let request = match conn.read_request().await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                // Like Redis: report the protocol error, then hang up.
                conn.write_frame(&Frame::error(format!("ERR Protocol error: {e}")))
                    .await?;
                conn.flush().await?;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        // An empty inline line is ignored, as in Redis.
        if request == Frame::Array(vec![]) {
            continue;
        }
        let commit = net::command_name(&request).as_deref() == Some("NODE.COMMIT");
        let (reply, unsent) = node.execute(request);
        if commit {
            // Also for a resent COMMIT: its OK makes the same promise.
            node.drained_if_removed().await;
        }
        conn.write_frame(&reply).await?;
        if unsent.is_some() {
            // `write_frame` only buffers, and the buffer dies with the process.
            conn.flush().await?;
        }
    }
}

#[cfg(test)]
mod tests;
