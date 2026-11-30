//! Code shared by every Micro-Redis Cluster process.
//!
//! - [`ring`]: the consistent-hash ring (xxh3, seed 0, virtual nodes).
//! - [`net`]: an accept loop and helpers for picking requests apart.
//! - [`proto`]: the messages that move keys, and a node's refusals.

pub mod net;
pub mod proto;
pub mod ring;

pub use ring::Ring;
