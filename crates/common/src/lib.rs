//! Code shared by every Micro-Redis Cluster process.
//!
//! - [`ring`]: the consistent-hash ring (xxh3, seed 0, virtual nodes).
//! - [`net`]: an accept loop and helpers for picking requests apart.

pub mod net;
pub mod ring;

pub use ring::Ring;
