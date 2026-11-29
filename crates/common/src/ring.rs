//! The consistent-hash ring.
//!
//! A key's position is the 64-bit xxh3 hash of its raw bytes with seed 0.
//! Each storage node owns `vnodes` positions (virtual nodes). A key belongs to
//! the node that owns the first position at or after the key's own position,
//! wrapping around past the top of the ring.
//!
//! The ring is a pure function of `(vnodes, set of node addresses)`: two
//! processes that agree on those agree on the owner of every key. So between
//! processes you only ever need to send the node list (with your epoch), never
//! the positions themselves.

use std::collections::{BTreeMap, BTreeSet};

use micro_redis::Frame;
use xxhash_rust::xxh3::xxh3_64_with_seed;

/// Where `key` sits on the ring: xxh3-64 of its raw bytes, seed 0.
pub fn key_position(key: &[u8]) -> u64 {
    xxh3_64_with_seed(key, 0)
}

/// Where virtual node `i` of `node` sits on the ring.
///
/// Any deterministic scheme works. This one hashes `"<addr>#<i>"`.
pub fn vnode_position(node: &str, i: usize) -> u64 {
    xxh3_64_with_seed(format!("{node}#{i}").as_bytes(), 0)
}

/// A hash ring of storage nodes, each with the same number of virtual nodes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ring {
    vnodes: usize,
    nodes: BTreeSet<String>,
    /// Ring position -> the node that owns it.
    points: BTreeMap<u64, String>,
}

impl Ring {
    /// An empty ring in which every node will get `vnodes` positions (at least one).
    pub fn new(vnodes: usize) -> Ring {
        Ring {
            vnodes: vnodes.max(1),
            nodes: BTreeSet::new(),
            points: BTreeMap::new(),
        }
    }

    /// A ring holding `nodes`.
    pub fn with_nodes<I, S>(vnodes: usize, nodes: I) -> Ring
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut ring = Ring::new(vnodes);
        ring.nodes.extend(nodes.into_iter().map(Into::into));
        ring.rebuild();
        ring
    }

    /// Virtual nodes per storage node.
    pub fn vnodes(&self) -> usize {
        self.vnodes
    }

    /// The storage nodes, in sorted order.
    pub fn nodes(&self) -> impl Iterator<Item = &str> + '_ {
        self.nodes.iter().map(String::as_str)
    }

    /// How many storage nodes there are.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn contains(&self, node: &str) -> bool {
        self.nodes.contains(node)
    }

    /// Add a node. Returns `false` if it was already on the ring.
    pub fn add_node(&mut self, node: impl Into<String>) -> bool {
        let added = self.nodes.insert(node.into());
        if added {
            self.rebuild();
        }
        added
    }

    /// Remove a node. Returns `false` if it wasn't on the ring.
    pub fn remove_node(&mut self, node: &str) -> bool {
        let removed = self.nodes.remove(node);
        if removed {
            self.rebuild();
        }
        removed
    }

    /// The node that owns `key`, or `None` if the ring is empty.
    pub fn owner(&self, key: &[u8]) -> Option<&str> {
        self.owner_at(key_position(key))
    }

    /// The node that owns ring position `pos`, or `None` if the ring is empty.
    pub fn owner_at(&self, pos: u64) -> Option<&str> {
        self.points
            .range(pos..)
            .next()
            .or_else(|| self.points.iter().next())
            .map(|(_, node)| node.as_str())
    }

    /// The ring as the coordinator hands it out: `[epoch, vnodes, node, ...]`.
    /// That's all another process needs to rebuild it, since the ring depends
    /// only on the vnode count and the set of nodes.
    pub fn to_frame(&self, epoch: u64) -> Frame {
        let mut items = vec![
            Frame::Integer(epoch as i64),
            Frame::Integer(self.vnodes as i64),
        ];
        items.extend(self.nodes().map(|node| Frame::bulk(node.to_string())));
        Frame::Array(items)
    }

    /// The inverse of [`Ring::to_frame`]: the epoch and the ring.
    pub fn from_frame(frame: &Frame) -> Result<(u64, Ring), String> {
        let items = match frame {
            Frame::Array(items) => items,
            Frame::Error(msg) => return Err(msg.clone()),
            other => return Err(format!("expected an array, got {other:?}")),
        };
        let (epoch, vnodes) = match items.as_slice() {
            [Frame::Integer(e), Frame::Integer(v), ..] if *e >= 0 && *v >= 1 => {
                (*e as u64, *v as usize)
            }
            _ => return Err(format!("expected [epoch, vnodes, node...], got {items:?}")),
        };
        let mut nodes = Vec::with_capacity(items.len() - 2);
        for item in &items[2..] {
            match item {
                Frame::Bulk(b) => nodes.push(
                    std::str::from_utf8(b)
                        .map_err(|_| "node address is not UTF-8".to_string())?
                        .to_string(),
                ),
                other => return Err(format!("expected a node address, got {other:?}")),
            }
        }
        Ok((epoch, Ring::with_nodes(vnodes, nodes)))
    }

    fn rebuild(&mut self) {
        self.points.clear();
        // Nodes are visited in sorted order and the first claim on a position
        // wins, so an (astronomically unlikely) collision between two nodes'
        // positions is settled the same way in every process.
        for node in &self.nodes {
            for i in 0..self.vnodes {
                self.points
                    .entry(vnode_position(node, i))
                    .or_insert_with(|| node.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes(n: usize) -> Vec<String> {
        (1..=n).map(|i| format!("127.0.0.1:{}", 7000 + i)).collect()
    }

    fn keys(n: usize) -> Vec<Vec<u8>> {
        (0..n).map(|i| format!("key:{i}").into_bytes()).collect()
    }

    #[test]
    fn hash_is_xxh3_seed_0() {
        // Reference values from the xxHash project: XXH3_64bits("", 0) and
        // XXH3_64bits("a", 0).
        assert_eq!(key_position(b""), 0x2D06_8005_38D3_94C2);
        assert_eq!(key_position(b"a"), 0xE6C6_32B6_1E96_4E1F);
    }

    #[test]
    fn empty_ring_owns_nothing() {
        let ring = Ring::new(10);
        assert!(ring.is_empty());
        assert_eq!(ring.owner(b"k"), None);
    }

    #[test]
    fn a_single_node_owns_everything() {
        let ring = Ring::with_nodes(10, ["127.0.0.1:7001"]);
        for key in keys(100) {
            assert_eq!(ring.owner(&key), Some("127.0.0.1:7001"));
        }
    }

    #[test]
    fn same_nodes_give_the_same_ring_whatever_the_order() {
        let mut a = Ring::new(50);
        for n in nodes(4) {
            a.add_node(n);
        }
        let mut b = Ring::new(50);
        for n in nodes(4).into_iter().rev() {
            b.add_node(n);
        }
        assert_eq!(a, b);
    }

    #[test]
    fn wraps_around_past_the_top() {
        let ring = Ring::with_nodes(10, nodes(3));
        assert_eq!(ring.owner_at(u64::MAX), ring.owner_at(0));
    }

    #[test]
    fn adding_a_node_only_moves_keys_onto_it() {
        let before = Ring::with_nodes(100, nodes(3));
        let mut after = before.clone();
        let new = "127.0.0.1:7004";
        assert!(after.add_node(new));
        assert!(!after.add_node(new));
        let keys = keys(20_000);
        let mut moved = 0;
        for key in &keys {
            let (old, now) = (before.owner(key).unwrap(), after.owner(key).unwrap());
            if old != now {
                assert_eq!(now, new, "a key moved between two old nodes");
                moved += 1;
            }
        }
        // Ideally 1/4 of the keys move.
        let frac = moved as f64 / keys.len() as f64;
        assert!((0.15..0.35).contains(&frac), "moved {frac}");
    }

    #[test]
    fn removing_a_node_only_moves_its_keys() {
        let before = Ring::with_nodes(100, nodes(4));
        let mut after = before.clone();
        let gone = "127.0.0.1:7002";
        assert!(after.remove_node(gone));
        assert!(!after.contains(gone));
        for key in keys(20_000) {
            let (old, now) = (before.owner(&key).unwrap(), after.owner(&key).unwrap());
            if old != gone {
                assert_eq!(old, now, "a key moved that didn't have to");
            }
            assert_ne!(now, gone);
        }
    }

    #[test]
    fn frame_round_trip() {
        let ring = Ring::with_nodes(37, nodes(3));
        let (epoch, back) = Ring::from_frame(&ring.to_frame(9)).unwrap();
        assert_eq!(epoch, 9);
        assert_eq!(back, ring);

        let (_, empty) = Ring::from_frame(&Ring::new(5).to_frame(1)).unwrap();
        assert!(empty.is_empty());
        assert_eq!(empty.vnodes(), 5);

        assert!(Ring::from_frame(&Frame::error("ERR nope")).is_err());
        assert!(Ring::from_frame(&Frame::Array(vec![Frame::Integer(1)])).is_err());
        let bad_node = Frame::Array(vec![
            Frame::Integer(1),
            Frame::Integer(1),
            Frame::Integer(7),
        ]);
        assert!(Ring::from_frame(&bad_node).is_err());
    }

    #[test]
    fn more_vnodes_spread_keys_more_evenly() {
        let keys = keys(30_000);
        let fullest_over_mean = |vnodes: usize| {
            let ring = Ring::with_nodes(vnodes, nodes(4));
            let mut counts = std::collections::HashMap::new();
            for key in &keys {
                *counts.entry(ring.owner(key).unwrap()).or_insert(0usize) += 1;
            }
            let max = *counts.values().max().unwrap() as f64;
            max / (keys.len() as f64 / 4.0)
        };
        let (one, many) = (fullest_over_mean(1), fullest_over_mean(1000));
        assert!(many < one, "1 vnode: {one}, 1000 vnodes: {many}");
        assert!(many < 1.15, "1000 vnodes: {many}");
    }
}
