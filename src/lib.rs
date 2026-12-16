//! Log platform: per-Pod segments, shipper, sparse time+label index,
//! retention (Phase 2). Design: `docs/log-platform.md`.
//!
//! This crate is the sans-IO core: the record format ([`record`]), the
//! per-stream segment ring with rotation/retention/follow cursors
//! ([`ring`]), and the sparse segment index ([`index`]). Files, sockets
//! and clocks live in the shells (agent, aggregator, API) that drive it.

pub mod index;
pub mod record;
pub mod ring;

pub use index::{IndexEntry, Query, SparseIndex};
pub use record::{decode, encode, Record, Stream};
pub use ring::{Batch, Caps, Cursor, ReadError, Ring, SegmentSummary};
