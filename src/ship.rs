//! Shipper/aggregator protocol core: the sans-IO state machines for
//! both ends of log shipping (`docs/log-platform.md`, "Shipper
//! protocol"). No sockets, disk, or clock: the caller persists
//! `acked_seq`, moves [`ShipMessage`]s and [`Response`]s over its
//! transport, and drives retries.
//!
//! The shipper sends batches of whole framed records verbatim starting
//! at `acked_seq + 1`, bounded by [`MAX_BATCH_RECORDS`] and
//! [`MAX_BATCH_BYTES`], and advances `acked_seq` only on the
//! aggregator's ack. The aggregator appends idempotently into a
//! per-stream [`Ring`]: frames at or below its high-water mark are
//! duplicates, a batch starting above `high_water + 1` is answered
//! with the expected base, and a range the node's retention already
//! dropped is recorded as a permanent gap so later batches proceed
//! and reads see the missing sequence numbers. Corrupt frames inside
//! a batch are skipped and reported, never stored, and the ack
//! advances past them (recorded as a permanent gap) so shipping
//! cannot stall on one bad record. Disconnect at any point resumes
//! from the persisted `acked_seq`; duplicates are harmless.

use crate::record::{self, Skipped};
use crate::ring::{Batch, Caps, Cursor, ReadError, Ring};

/// Most framed records in one shipped batch.
pub const MAX_BATCH_RECORDS: usize = 256;
/// Most framed bytes in one shipped batch. A single record larger
/// than this still ships alone (see [`Ring::framed_range`]), so the
/// cap bounds batch size without ever stalling on one large record.
pub const MAX_BATCH_BYTES: usize = 256 * 1024;

/// One batch of whole framed records for one stream, occupying
/// sequences `base_seq..base_seq + count`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShipBatch {
    pub pod: String,
    pub container: String,
    pub base_seq: u64,
    pub count: usize,
    /// Framed records verbatim, in sequence order.
    pub bytes: Vec<u8>,
}

/// A sequence range the node's retention dropped before it was acked.
/// The aggregator records it as a permanent gap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedRange {
    pub pod: String,
    pub container: String,
    /// First dropped sequence (inclusive).
    pub from_seq: u64,
    /// Last dropped sequence (inclusive).
    pub to_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShipMessage {
    Batch(ShipBatch),
    Dropped(DroppedRange),
}

/// What the aggregator answered. The shipper feeds it back through
/// [`Shipper::on_response`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    /// Accepted (possibly as all-duplicates). `high_water` is the
    /// highest sequence the aggregator has accounted for — stored,
    /// duplicate, corrupt-skipped, or permanent gap — or `None` if
    /// it has accounted for nothing yet.
    Ack {
        high_water: Option<u64>,
        stored: usize,
        duplicates: usize,
        /// Corrupt or mismatched frames skipped, by position in the
        /// batch bytes. Their payloads were never stored.
        skipped: Vec<Skipped>,
        /// Unframeable bytes at the end of the batch. The ack does
        /// not advance past them; the shipper resends from
        /// `high_water + 1`.
        tail_bytes: usize,
    },
    /// The message started above the expected base; nothing was
    /// stored. Resend (or report dropped) from `expected_base`.
    Gap { expected_base: u64 },
    /// The message named a different (Pod, container) than this
    /// aggregator end serves; nothing was stored. A caller routing
    /// bug, not a retryable state.
    WrongStream,
}

/// Node-side shipper state for one stream.
#[derive(Debug, Clone)]
pub struct Shipper {
    pod: String,
    container: String,
    acked_seq: Option<u64>,
}

impl Shipper {
    pub fn new(pod: &str, container: &str) -> Shipper {
        Shipper::with_acked(pod, container, None)
    }

    /// Restore from the persisted `acked_seq` (`None` = nothing acked
    /// yet) after a restart or disconnect.
    pub fn with_acked(pod: &str, container: &str, acked_seq: Option<u64>) -> Shipper {
        Shipper {
            pod: pod.to_owned(),
            container: container.to_owned(),
            acked_seq,
        }
    }

    /// Highest sequence the aggregator has acknowledged; the caller
    /// persists this with the segment directory.
    pub fn acked_seq(&self) -> Option<u64> {
        self.acked_seq
    }

    fn next_seq(&self) -> u64 {
        self.acked_seq.map_or(0, |acked| acked + 1)
    }

    /// The next message to send for this stream, given the node ring,
    /// or `None` when everything written is already acked. When
    /// retention dropped un-acked records, the message is the dropped
    /// range to report instead of a batch.
    pub fn next_message(&self, ring: &Ring) -> Option<ShipMessage> {
        debug_assert_eq!(ring.pod(), self.pod);
        debug_assert_eq!(ring.container(), self.container);
        let from = self.next_seq();
        if from >= ring.next_seq() {
            return None;
        }
        match ring.first_seq_at_or_after(from) {
            Some(first) if first > from => Some(ShipMessage::Dropped(DroppedRange {
                pod: self.pod.clone(),
                container: self.container.clone(),
                from_seq: from,
                to_seq: first - 1,
            })),
            Some(_) => {
                let range = ring
                    .framed_range(from, MAX_BATCH_RECORDS, MAX_BATCH_BYTES)
                    .expect("from is within retention");
                debug_assert!(range.count > 0);
                Some(ShipMessage::Batch(ShipBatch {
                    pod: self.pod.clone(),
                    container: self.container.clone(),
                    base_seq: range.base_seq,
                    count: range.count,
                    bytes: range.bytes,
                }))
            }
            // next_seq says records exist but no frame is held: they
            // are gone, report the whole un-acked range as dropped.
            None => Some(ShipMessage::Dropped(DroppedRange {
                pod: self.pod.clone(),
                container: self.container.clone(),
                from_seq: from,
                to_seq: ring.next_seq() - 1,
            })),
        }
    }

    /// Apply the aggregator's answer. An ack advances `acked_seq` to
    /// its high-water mark (never backwards). A gap answer re-anchors
    /// `acked_seq` just below the expected base — rewinding when the
    /// aggregator lost state, so the next message resends from there
    /// (or reports the range retention dropped); duplicates make the
    /// resend harmless. `WrongStream` changes nothing.
    pub fn on_response(&mut self, response: &Response) {
        match response {
            Response::Ack { high_water, .. } => {
                if let Some(high_water) = high_water {
                    self.acked_seq = Some(
                        self.acked_seq
                            .map_or(*high_water, |acked| acked.max(*high_water)),
                    );
                }
            }
            Response::Gap { expected_base } => {
                self.acked_seq = expected_base.checked_sub(1);
            }
            Response::WrongStream => {}
        }
    }
}

/// Why [`Aggregator::restore`] refused the persisted state. No
/// aggregator is produced; the shell must repair or discard the
/// persisted state rather than resume from a contradiction (resuming
/// would ack sequences as duplicates that were never stored, or
/// re-store sequences already accounted for).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreError {
    /// A gap range with `from > to`, or ending at `u64::MAX` (no
    /// sequence could ever follow it).
    InvalidRange { from: u64, to: u64 },
    /// Gaps must be in ascending order and must not overlap each
    /// other; `gap` starts at or before the previous gap's end.
    GapsNotOrdered {
        previous: (u64, u64),
        gap: (u64, u64),
    },
    /// A gap claims a sequence the ring holds a frame for. The first
    /// such sequence is named.
    StoredInGap { seq: u64 },
    /// A sequence at or below the derived high-water mark is neither
    /// stored nor inside a permanent gap: a segment file or a gap
    /// range was lost, and resuming would ack that sequence as a
    /// duplicate although it was never stored. The first such
    /// sequence is named. Holes below the oldest stored segment
    /// (or before the first gap, when nothing is stored) are
    /// retention, not this error.
    Unaccounted { seq: u64 },
}

/// Magic prefix of the persisted permanent-gap encoding
/// ([`encode_permanent_gaps`]).
const GAP_MAGIC: &[u8; 4] = b"FLGP";
const GAP_VERSION: u8 = 1;
/// magic(4) + version(1) + count(4)
const GAP_HEADER: usize = 9;
/// One inclusive `(from, to)` range: two u64 LE values.
const GAP_RANGE_BYTES: usize = 16;
const GAP_CRC_BYTES: usize = 4;

/// Why [`encode_permanent_gaps`] refused the ranges. Only the
/// canonical form [`Aggregator::permanent_gaps`] reports is
/// encodable, so a persisted file can never carry a shape
/// [`Aggregator::restore`] would have to merge or refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GapEncodeError {
    /// A range with `from > to`, or ending at `u64::MAX` (no
    /// sequence could ever follow it).
    InvalidRange { from: u64, to: u64 },
    /// Ranges must be ascending, non-overlapping and non-adjacent
    /// (adjacent ranges are one range in canonical form); `gap`
    /// starts at or before `previous`'s end plus one.
    NotCanonical {
        previous: (u64, u64),
        gap: (u64, u64),
    },
    /// More ranges than the u32 count field holds.
    TooManyRanges { count: usize },
}

/// Why [`decode_permanent_gaps`] refused the persisted bytes. No
/// ranges are returned; the shell must repair or discard the file
/// rather than restore from a torn or corrupt gap set (a wrong gap
/// set would ack sequences as duplicates that were never stored).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GapDecodeError {
    /// Shorter than the fixed header plus CRC: a torn write.
    TooShort { len: usize },
    /// The magic prefix does not match.
    BadMagic,
    /// A format version this reader does not understand.
    UnsupportedVersion { version: u8 },
    /// The count field claims more ranges than the bytes hold
    /// (torn write, or a corrupt/oversized count). `expected` is
    /// the total length the count implies.
    Truncated { expected: u64, actual: usize },
    /// Bytes past the end the count implies.
    TrailingBytes { extra: usize },
    /// The CRC over the payload does not match the stored CRC.
    CrcMismatch { stored: u32, computed: u32 },
    /// A range with `from > to`, or ending at `u64::MAX`.
    InvalidRange { from: u64, to: u64 },
    /// Ranges are not ascending, non-overlapping and non-adjacent;
    /// `gap` starts at or before `previous`'s end plus one.
    NotCanonical {
        previous: (u64, u64),
        gap: (u64, u64),
    },
}

/// The canonical-form check shared by encode and decode, before
/// each side maps it to its own error type.
enum NotCanonical {
    InvalidRange {
        from: u64,
        to: u64,
    },
    NotCanonical {
        previous: (u64, u64),
        gap: (u64, u64),
    },
}

fn check_canonical(gaps: &[(u64, u64)]) -> Result<(), NotCanonical> {
    let mut previous: Option<(u64, u64)> = None;
    for &(from, to) in gaps {
        if from > to || to == u64::MAX {
            return Err(NotCanonical::InvalidRange { from, to });
        }
        if let Some(previous) = previous {
            // `previous.1 != u64::MAX` was checked when it was read,
            // so `previous.1 + 1` cannot overflow. Adjacent ranges
            // (`from == previous.1 + 1`) are refused along with
            // overlapping and out-of-order ones.
            if from <= previous.1 + 1 {
                return Err(NotCanonical::NotCanonical {
                    previous,
                    gap: (from, to),
                });
            }
        }
        previous = Some((from, to));
    }
    Ok(())
}

/// Encode permanent-gap ranges for persistence alongside the ring
/// segments, in the checked form [`Aggregator::restore`] requires
/// the shell to keep: `[magic "FLGP"][version: u8][count: u32 LE]`
/// then `count` inclusive `(from, to)` u64 LE pairs, then a CRC-32
/// (the record framing's [`record::crc32`]) over everything before
/// it. Only canonical ranges encode — ascending, non-overlapping,
/// non-adjacent, `from <= to`, `to != u64::MAX` — which is exactly
/// the form [`Aggregator::permanent_gaps`] reports.
pub fn encode_permanent_gaps(gaps: &[(u64, u64)]) -> Result<Vec<u8>, GapEncodeError> {
    check_canonical(gaps).map_err(|err| match err {
        NotCanonical::InvalidRange { from, to } => GapEncodeError::InvalidRange { from, to },
        NotCanonical::NotCanonical { previous, gap } => {
            GapEncodeError::NotCanonical { previous, gap }
        }
    })?;
    let count = u32::try_from(gaps.len())
        .map_err(|_| GapEncodeError::TooManyRanges { count: gaps.len() })?;
    let mut out = Vec::with_capacity(GAP_HEADER + gaps.len() * GAP_RANGE_BYTES + GAP_CRC_BYTES);
    out.extend_from_slice(GAP_MAGIC);
    out.push(GAP_VERSION);
    out.extend_from_slice(&count.to_le_bytes());
    for &(from, to) in gaps {
        out.extend_from_slice(&from.to_le_bytes());
        out.extend_from_slice(&to.to_le_bytes());
    }
    let crc = record::crc32(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Decode bytes written by [`encode_permanent_gaps`] back into the
/// gap ranges to pass to [`Aggregator::restore`]. Torn, corrupt,
/// oversized-count and non-canonical input is refused with a typed
/// error and no partial result; the count is checked against the
/// actual byte length before anything is allocated from it, so a
/// corrupt count cannot size an allocation.
pub fn decode_permanent_gaps(bytes: &[u8]) -> Result<Vec<(u64, u64)>, GapDecodeError> {
    if bytes.len() < GAP_HEADER + GAP_CRC_BYTES {
        return Err(GapDecodeError::TooShort { len: bytes.len() });
    }
    if &bytes[..4] != GAP_MAGIC {
        return Err(GapDecodeError::BadMagic);
    }
    let version = bytes[4];
    if version != GAP_VERSION {
        return Err(GapDecodeError::UnsupportedVersion { version });
    }
    let count = u32::from_le_bytes(bytes[5..9].try_into().unwrap());
    // Length the count implies, in u64 so a maximal count cannot
    // overflow the check itself.
    let expected = (GAP_HEADER + GAP_CRC_BYTES) as u64 + count as u64 * GAP_RANGE_BYTES as u64;
    if (bytes.len() as u64) < expected {
        return Err(GapDecodeError::Truncated {
            expected,
            actual: bytes.len(),
        });
    }
    if (bytes.len() as u64) > expected {
        return Err(GapDecodeError::TrailingBytes {
            extra: bytes.len() - expected as usize,
        });
    }
    let (payload, crc_bytes) = bytes.split_at(bytes.len() - GAP_CRC_BYTES);
    let stored = u32::from_le_bytes(crc_bytes.try_into().unwrap());
    let computed = record::crc32(payload);
    if stored != computed {
        return Err(GapDecodeError::CrcMismatch { stored, computed });
    }
    // The count now provably matches the byte length, so sizing
    // the Vec from it allocates in proportion to input already in
    // memory, never from an unchecked claim.
    let mut gaps = Vec::with_capacity(count as usize);
    for index in 0..count as usize {
        let at = GAP_HEADER + index * GAP_RANGE_BYTES;
        let from = u64::from_le_bytes(payload[at..at + 8].try_into().unwrap());
        let to = u64::from_le_bytes(payload[at + 8..at + GAP_RANGE_BYTES].try_into().unwrap());
        gaps.push((from, to));
    }
    check_canonical(&gaps).map_err(|err| match err {
        NotCanonical::InvalidRange { from, to } => GapDecodeError::InvalidRange { from, to },
        NotCanonical::NotCanonical { previous, gap } => {
            GapDecodeError::NotCanonical { previous, gap }
        }
    })?;
    Ok(gaps)
}

/// Aggregator-side state for one stream: the stored ring, the
/// high-water mark, and the permanent gaps (dropped ranges and
/// corrupt records) inside it.
#[derive(Debug)]
pub struct Aggregator {
    ring: Ring,
    high_water: Option<u64>,
    permanent_gaps: Vec<(u64, u64)>,
}

impl Aggregator {
    pub fn new(pod: &str, container: &str, caps: Caps) -> Aggregator {
        Aggregator {
            ring: Ring::new(pod, container, caps),
            high_water: None,
            permanent_gaps: Vec::new(),
        }
    }

    /// Restore after a restart from the persisted per-stream ring
    /// (segments loaded back with [`Ring::load_segment_bytes`]) and
    /// the persisted permanent-gap ranges ([`Aggregator::permanent_gaps`]
    /// as last reported, persisted with [`encode_permanent_gaps`] and
    /// read back with [`decode_permanent_gaps`]; the shell must
    /// persist those ranges alongside the segments, since the ring
    /// alone cannot distinguish a permanent gap from a sequence
    /// that has not arrived yet).
    ///
    /// The high-water mark is derived, not persisted: the newest
    /// stored sequence or the last gap end, whichever is higher, so
    /// re-shipped batches ack as duplicates and the next new batch is
    /// accepted without a spurious [`Response::Gap`]. Sequences below
    /// the oldest stored segment that no gap claims are retention
    /// holes (segments this tier already dropped), not a
    /// contradiction; but from the oldest stored segment (or the
    /// first gap, when nothing is stored) up to the high-water
    /// mark, every sequence must be stored or inside a permanent
    /// gap — an unaccounted hole there means a segment file or a
    /// gap range was lost and is refused as
    /// [`RestoreError::Unaccounted`], since a live aggregator
    /// records every missing sequence at or below its high-water
    /// mark and retention only drops a prefix. Adjacent gap ranges
    /// are merged into the canonical form
    /// [`Aggregator::permanent_gaps`] reports.
    ///
    /// A frame position the ring holds counts as stored even if the
    /// frame no longer decodes (disk corruption after ingest): a gap
    /// claiming that sequence is [`RestoreError::StoredInGap`], and
    /// the shell decides whether to truncate the segment or drop the
    /// gap claim.
    pub fn restore(ring: Ring, gaps: Vec<(u64, u64)>) -> Result<Aggregator, RestoreError> {
        // Stored sequence ranges, ascending and non-overlapping by
        // the ring's segment invariant.
        let stored: Vec<(u64, u64)> = ring
            .segment_summaries()
            .iter()
            .filter(|s| s.count > 0)
            .map(|s| (s.base_seq, s.base_seq + s.count - 1))
            .collect();
        let mut permanent_gaps: Vec<(u64, u64)> = Vec::with_capacity(gaps.len());
        let mut previous: Option<(u64, u64)> = None;
        let mut stored_idx = 0;
        for gap in gaps {
            if gap.0 > gap.1 || gap.1 == u64::MAX {
                return Err(RestoreError::InvalidRange {
                    from: gap.0,
                    to: gap.1,
                });
            }
            if let Some(previous) = previous {
                if gap.0 <= previous.1 {
                    return Err(RestoreError::GapsNotOrdered { previous, gap });
                }
            }
            while stored_idx < stored.len() && stored[stored_idx].1 < gap.0 {
                stored_idx += 1;
            }
            if let Some(&(from, _)) = stored.get(stored_idx) {
                if from <= gap.1 {
                    return Err(RestoreError::StoredInGap {
                        seq: from.max(gap.0),
                    });
                }
            }
            previous = Some(gap);
            match permanent_gaps.last_mut() {
                Some(last) if gap.0 == last.1 + 1 => last.1 = gap.1,
                _ => permanent_gaps.push(gap),
            }
        }
        let high_water = stored
            .last()
            .map(|&(_, newest)| newest)
            .into_iter()
            .chain(permanent_gaps.last().map(|&(_, end)| end))
            .max();
        // Every sequence from the oldest stored segment (or the
        // first gap, when nothing is stored) up to the high-water
        // mark must be accounted for as stored or a permanent gap.
        // Stored ranges and gaps are each ascending and were just
        // validated not to overlap each other, so one merged walk
        // finds the first hole, if any.
        if let (Some(start), Some(high_water)) = (
            stored
                .first()
                .map(|&(base, _)| base)
                .or_else(|| permanent_gaps.first().map(|&(from, _)| from)),
            high_water,
        ) {
            let mut accounted: Vec<(u64, u64)> = stored
                .iter()
                .chain(permanent_gaps.iter())
                .copied()
                .collect();
            accounted.sort_unstable();
            let mut next = start;
            let mut covered = false;
            for (from, to) in accounted {
                if to < next {
                    continue;
                }
                if from > next {
                    return Err(RestoreError::Unaccounted { seq: next });
                }
                if to >= high_water {
                    covered = true;
                    break;
                }
                next = next.max(to + 1);
            }
            if !covered && next <= high_water {
                return Err(RestoreError::Unaccounted { seq: next });
            }
        }
        Ok(Aggregator {
            ring,
            high_water,
            permanent_gaps,
        })
    }

    pub fn high_water(&self) -> Option<u64> {
        self.high_water
    }

    /// Permanent gaps as inclusive `(from, to)` ranges in order:
    /// sequences that will never arrive (retention-dropped or
    /// corrupt), visible in reads as missing sequence numbers.
    pub fn permanent_gaps(&self) -> &[(u64, u64)] {
        &self.permanent_gaps
    }

    pub fn read_from(&self, cursor: Cursor) -> Result<Batch, ReadError> {
        self.ring.read_from(cursor)
    }

    fn expected_base(&self) -> u64 {
        self.high_water.map_or(0, |high_water| high_water + 1)
    }

    fn note_gap(&mut self, from: u64, to: u64) {
        if from > to {
            return;
        }
        if let Some(last) = self.permanent_gaps.last_mut() {
            if from <= last.1 + 1 {
                last.1 = last.1.max(to);
                return;
            }
        }
        self.permanent_gaps.push((from, to));
    }

    fn ack(
        &self,
        stored: usize,
        duplicates: usize,
        skipped: Vec<Skipped>,
        tail: usize,
    ) -> Response {
        Response::Ack {
            high_water: self.high_water,
            stored,
            duplicates,
            skipped,
            tail_bytes: tail,
        }
    }

    /// Receive one shipped batch. Idempotent: re-delivering a batch
    /// stores nothing twice and acks the same high-water mark.
    pub fn receive_batch(&mut self, batch: &ShipBatch) -> Response {
        if batch.pod != self.ring.pod() || batch.container != self.ring.container() {
            return Response::WrongStream;
        }
        if batch.base_seq > self.expected_base() {
            return Response::Gap {
                expected_base: self.expected_base(),
            };
        }
        let frames = record::frames(&batch.bytes);
        let mut stored = 0;
        let mut duplicates = 0;
        let mut skipped = Vec::new();
        for (index, span) in frames.spans.iter().enumerate() {
            let seq = batch.base_seq + index as u64;
            if seq < self.expected_base() {
                duplicates += 1;
                continue;
            }
            let frame = &batch.bytes[span.pos..span.pos + span.len];
            let decoded = record::decode(frame);
            let record = decoded.records.first();
            let usable = matches!(record, Some(r)
                if r.seq == seq && r.pod == batch.pod && r.container == batch.container);
            if usable {
                self.ring
                    .append_framed(frame)
                    .expect("validated frame ingests");
                stored += 1;
            } else {
                // Corrupt, or a valid record that is not the one its
                // position names: skip and report, never store, and
                // record the sequence as a permanent gap.
                skipped.push(Skipped {
                    pos: span.pos,
                    reason: decoded
                        .skipped
                        .first()
                        .map_or(record::SkipReason::MalformedBody, |s| s.reason),
                });
                self.note_gap(seq, seq);
            }
            self.high_water = Some(seq);
        }
        self.ack(stored, duplicates, skipped, frames.tail_bytes)
    }

    /// Record a range the node's retention dropped before it was
    /// acked, so later batches proceed past it. Only the part above
    /// the high-water mark becomes a gap; a range starting above the
    /// expected base is answered with that base, like a batch gap.
    pub fn report_dropped(&mut self, dropped: &DroppedRange) -> Response {
        if dropped.pod != self.ring.pod() || dropped.container != self.ring.container() {
            return Response::WrongStream;
        }
        if dropped.from_seq > self.expected_base() {
            return Response::Gap {
                expected_base: self.expected_base(),
            };
        }
        if dropped.to_seq >= self.expected_base() {
            self.note_gap(self.expected_base(), dropped.to_seq);
            self.high_water = Some(dropped.to_seq);
        }
        self.ack(0, 0, Vec::new(), 0)
    }

    /// Dispatch either message kind; the transport shell's entry point.
    pub fn receive(&mut self, message: &ShipMessage) -> Response {
        match message {
            ShipMessage::Batch(batch) => self.receive_batch(batch),
            ShipMessage::Dropped(dropped) => self.report_dropped(dropped),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::Stream;

    const BIG: Caps = Caps {
        segment_bytes: 1 << 20,
        total_bytes: 1 << 24,
    };

    fn node_ring(records: u64) -> Ring {
        let mut ring = Ring::new("web-0", "app", BIG);
        for seq in 0..records {
            ring.append(
                1000 + seq,
                Stream::Stdout,
                format!("line {seq}\n").as_bytes(),
            )
            .unwrap();
        }
        ring
    }

    fn seqs(aggregator: &Aggregator) -> Vec<u64> {
        aggregator
            .read_from(Cursor(0))
            .unwrap()
            .records
            .iter()
            .map(|r| r.seq)
            .collect()
    }

    /// Drive shipper->aggregator until the shipper has nothing to send.
    fn pump(shipper: &mut Shipper, ring: &Ring, aggregator: &mut Aggregator) {
        while let Some(message) = shipper.next_message(ring) {
            let response = aggregator.receive(&message);
            shipper.on_response(&response);
        }
    }

    #[test]
    fn duplicate_batch_redelivery_stores_nothing_twice() {
        let ring = node_ring(5);
        let mut shipper = Shipper::new("web-0", "app");
        let mut aggregator = Aggregator::new("web-0", "app", BIG);
        let Some(ShipMessage::Batch(batch)) = shipper.next_message(&ring) else {
            panic!("expected a batch");
        };
        assert_eq!((batch.base_seq, batch.count), (0, 5));
        let first = aggregator.receive_batch(&batch);
        assert!(matches!(
            first,
            Response::Ack {
                high_water: Some(4),
                stored: 5,
                duplicates: 0,
                ..
            }
        ));
        // The ack was lost; the shipper resends the identical batch.
        let second = aggregator.receive_batch(&batch);
        assert!(matches!(
            second,
            Response::Ack {
                high_water: Some(4),
                stored: 0,
                duplicates: 5,
                ..
            }
        ));
        assert_eq!(seqs(&aggregator), vec![0, 1, 2, 3, 4]);
        shipper.on_response(&second);
        assert_eq!(shipper.acked_seq(), Some(4));
        assert!(shipper.next_message(&ring).is_none());
    }

    #[test]
    fn gap_batch_is_refused_with_expected_base_and_stores_nothing() {
        let ring = node_ring(6);
        let mut aggregator = Aggregator::new("web-0", "app", BIG);
        // A batch starting at 3 while the aggregator expects 0.
        let range = ring
            .framed_range(3, MAX_BATCH_RECORDS, MAX_BATCH_BYTES)
            .unwrap();
        let batch = ShipBatch {
            pod: "web-0".into(),
            container: "app".into(),
            base_seq: range.base_seq,
            count: range.count,
            bytes: range.bytes,
        };
        assert_eq!(
            aggregator.receive_batch(&batch),
            Response::Gap { expected_base: 0 }
        );
        assert_eq!(aggregator.high_water(), None);
        assert!(seqs(&aggregator).is_empty());
        // The shipper re-anchors on the gap answer and resends from 0.
        let mut shipper = Shipper::with_acked("web-0", "app", Some(2));
        shipper.on_response(&Response::Gap { expected_base: 0 });
        assert_eq!(shipper.acked_seq(), None);
        pump(&mut shipper, &ring, &mut aggregator);
        assert_eq!(seqs(&aggregator), vec![0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn dropped_range_lets_next_batch_land_with_gap_visible() {
        // Small node ring: retention drops un-acked records while the
        // aggregator is unreachable.
        let mut ring = Ring::new(
            "web-0",
            "app",
            Caps {
                segment_bytes: 128,
                total_bytes: 256,
            },
        );
        for seq in 0..20u64 {
            ring.append(
                1000 + seq,
                Stream::Stdout,
                format!("line {seq}\n").as_bytes(),
            )
            .unwrap();
        }
        let oldest = ring.oldest_available().unwrap();
        assert!(oldest > 0);
        let mut shipper = Shipper::new("web-0", "app");
        let mut aggregator = Aggregator::new("web-0", "app", BIG);
        let Some(ShipMessage::Dropped(dropped)) = shipper.next_message(&ring) else {
            panic!("expected a dropped-range report");
        };
        assert_eq!((dropped.from_seq, dropped.to_seq), (0, oldest - 1));
        let response = aggregator.report_dropped(&dropped);
        assert!(matches!(
            response,
            Response::Ack { high_water: Some(hw), .. } if hw == oldest - 1
        ));
        shipper.on_response(&response);
        pump(&mut shipper, &ring, &mut aggregator);
        assert_eq!(aggregator.permanent_gaps(), &[(0, oldest - 1)]);
        // Reading from inside the permanent gap is an explicit expiry
        // naming the oldest stored sequence, never a silent jump.
        assert_eq!(
            aggregator.read_from(Cursor(0)),
            Err(ReadError::CursorExpired {
                oldest_available: oldest
            })
        );
        let stored: Vec<u64> = aggregator
            .read_from(Cursor(oldest))
            .unwrap()
            .records
            .iter()
            .map(|r| r.seq)
            .collect();
        assert_eq!(stored, (oldest..20).collect::<Vec<_>>());
        assert_eq!(shipper.acked_seq(), Some(19));
    }

    #[test]
    fn resume_from_persisted_acked_seq_resends_only_unacked() {
        let ring = node_ring(10);
        let mut aggregator = Aggregator::new("web-0", "app", BIG);
        let mut shipper = Shipper::new("web-0", "app");
        // Ship and ack the first 4, then "disconnect" mid-stream.
        let range = ring.framed_range(0, 4, MAX_BATCH_BYTES).unwrap();
        let batch = ShipBatch {
            pod: "web-0".into(),
            container: "app".into(),
            base_seq: 0,
            count: range.count,
            bytes: range.bytes,
        };
        shipper.on_response(&aggregator.receive_batch(&batch));
        assert_eq!(shipper.acked_seq(), Some(3));
        // A fresh shipper restored from the persisted acked_seq sends
        // only 4..=9.
        let mut resumed = Shipper::with_acked("web-0", "app", shipper.acked_seq());
        let Some(ShipMessage::Batch(next)) = resumed.next_message(&ring) else {
            panic!("expected a batch");
        };
        assert_eq!((next.base_seq, next.count), (4, 6));
        pump(&mut resumed, &ring, &mut aggregator);
        assert_eq!(seqs(&aggregator), (0..10).collect::<Vec<_>>());
    }

    #[test]
    fn corrupt_record_in_batch_is_skipped_reported_and_never_stored() {
        let ring = node_ring(5);
        let mut shipper = Shipper::new("web-0", "app");
        let Some(ShipMessage::Batch(mut batch)) = shipper.next_message(&ring) else {
            panic!("expected a batch");
        };
        // Flip a payload byte inside the middle frame.
        let spans = record::frames(&batch.bytes).spans;
        batch.bytes[spans[2].pos + spans[2].len - 1] ^= 0x40;
        let mut aggregator = Aggregator::new("web-0", "app", BIG);
        let response = aggregator.receive_batch(&batch);
        let Response::Ack {
            high_water,
            stored,
            skipped,
            ..
        } = &response
        else {
            panic!("expected ack, got {response:?}");
        };
        assert_eq!(*high_water, Some(4), "ack advances past the corrupt record");
        assert_eq!(*stored, 4);
        assert_eq!(skipped.len(), 1);
        assert_eq!(skipped[0].pos, spans[2].pos);
        assert_eq!(seqs(&aggregator), vec![0, 1, 3, 4], "seq 2 visibly missing");
        assert_eq!(aggregator.permanent_gaps(), &[(2, 2)]);
        // A follow reader resuming at/after the gap tail still sees
        // the stored records past the gap (regression: post-gap
        // records in the pre-gap segment made its `base_seq + count`
        // end before seq 4, hiding it from Cursor(4)).
        let seqs_at = |cursor: u64| {
            aggregator
                .read_from(Cursor(cursor))
                .unwrap()
                .records
                .iter()
                .map(|r| r.seq)
                .collect::<Vec<_>>()
        };
        assert_eq!(seqs_at(3), vec![3, 4]);
        assert_eq!(seqs_at(4), vec![4]);
        assert_eq!(aggregator.read_from(Cursor(4)).unwrap().next, Cursor(5));
        assert_eq!(aggregator.ring.first_seq_at_or_after(4), Some(4));
        let tail = aggregator.ring.framed_range(4, 10, 1 << 20).unwrap();
        assert_eq!((tail.base_seq, tail.count), (4, 1));
        shipper.on_response(&response);
        assert!(
            shipper.next_message(&ring).is_none(),
            "no stall resending seq 2"
        );
    }

    #[test]
    fn batch_caps_bound_records_and_bytes() {
        let ring = node_ring(600);
        let shipper = Shipper::new("web-0", "app");
        let Some(ShipMessage::Batch(batch)) = shipper.next_message(&ring) else {
            panic!("expected a batch");
        };
        assert_eq!(batch.count, MAX_BATCH_RECORDS);
        assert!(batch.bytes.len() <= MAX_BATCH_BYTES);
        // Byte cap: 100 KiB payloads fit two to a 256 KiB batch.
        let mut big = Ring::new("web-0", "app", BIG);
        for seq in 0..4u64 {
            big.append(1000 + seq, Stream::Stdout, &vec![b'x'; 100 * 1024])
                .unwrap();
        }
        let Some(ShipMessage::Batch(batch)) = shipper.next_message(&big) else {
            panic!("expected a batch");
        };
        assert_eq!(batch.count, 2);
        assert!(batch.bytes.len() <= MAX_BATCH_BYTES);
        // A single record over the byte cap still ships, alone.
        let mut huge = Ring::new("web-0", "app", BIG);
        huge.append(1000, Stream::Stdout, &vec![b'x'; MAX_BATCH_BYTES + 1])
            .unwrap();
        huge.append(1001, Stream::Stdout, b"after").unwrap();
        let Some(ShipMessage::Batch(batch)) = shipper.next_message(&huge) else {
            panic!("expected a batch");
        };
        assert_eq!(batch.count, 1);
        assert!(batch.bytes.len() > MAX_BATCH_BYTES);
    }

    /// A ring as the shell would reload it from persisted segments:
    /// contiguous stored runs loaded verbatim, gaps between them.
    fn persisted_ring(node: &Ring, runs: &[(u64, usize)]) -> Ring {
        let mut ring = Ring::new("web-0", "app", BIG);
        for &(base, count) in runs {
            let range = node.framed_range(base, count, MAX_BATCH_BYTES).unwrap();
            assert_eq!(range.count, count);
            ring.load_segment_bytes(base, &range.bytes).unwrap();
        }
        ring
    }

    fn batch_from(node: &Ring, base: u64, count: usize) -> ShipBatch {
        let range = node.framed_range(base, count, MAX_BATCH_BYTES).unwrap();
        ShipBatch {
            pod: "web-0".into(),
            container: "app".into(),
            base_seq: range.base_seq,
            count: range.count,
            bytes: range.bytes,
        }
    }

    #[test]
    fn restore_resumes_high_water_and_gaps_so_redelivery_dedupes() {
        // Persisted state: stored {2,3,5,6}, permanent gaps
        // (0,1) dropped, (4,4) corrupt, (7,7) dropped at the tail.
        // The trailing gap end (7) is above the newest stored seq
        // (6), so a high-water derived from stored records alone
        // would answer the next batch with a spurious Gap.
        let node = node_ring(10);
        let ring = persisted_ring(&node, &[(2, 2), (5, 2)]);
        let mut aggregator = Aggregator::restore(ring, vec![(0, 1), (4, 4), (7, 7)]).unwrap();
        assert_eq!(aggregator.high_water(), Some(7));
        assert_eq!(aggregator.permanent_gaps(), &[(0, 1), (4, 4), (7, 7)]);
        // Re-delivering an already-stored batch acks as duplicates.
        let redelivered = aggregator.receive_batch(&batch_from(&node, 2, 5));
        assert!(matches!(
            redelivered,
            Response::Ack {
                high_water: Some(7),
                stored: 0,
                duplicates: 5,
                ..
            }
        ));
        // Re-reporting a restored dropped range changes nothing.
        let dropped = DroppedRange {
            pod: "web-0".into(),
            container: "app".into(),
            from_seq: 0,
            to_seq: 1,
        };
        assert!(matches!(
            aggregator.report_dropped(&dropped),
            Response::Ack {
                high_water: Some(7),
                ..
            }
        ));
        assert_eq!(aggregator.permanent_gaps(), &[(0, 1), (4, 4), (7, 7)]);
        // The next new batch lands without a Gap response, and a
        // batch skipping past it is still refused with the base.
        assert_eq!(
            aggregator.receive_batch(&batch_from(&node, 9, 1)),
            Response::Gap { expected_base: 8 }
        );
        let next = aggregator.receive_batch(&batch_from(&node, 8, 2));
        assert!(matches!(
            next,
            Response::Ack {
                high_water: Some(9),
                stored: 2,
                duplicates: 0,
                ..
            }
        ));
        let stored: Vec<u64> = aggregator
            .read_from(Cursor(2))
            .unwrap()
            .records
            .iter()
            .map(|r| r.seq)
            .collect();
        assert_eq!(stored, vec![2, 3, 5, 6, 8, 9]);
    }

    #[test]
    fn restore_rejects_gaps_contradicting_stored_records() {
        let node = node_ring(10);
        // Stored {2,3}; every gap set below contradicts it or itself.
        let cases: Vec<(Vec<(u64, u64)>, RestoreError)> = vec![
            // Gap extending past a stored seq it claims.
            (vec![(3, 5)], RestoreError::StoredInGap { seq: 3 }),
            (vec![(0, 2)], RestoreError::StoredInGap { seq: 2 }),
            (vec![(1, 9)], RestoreError::StoredInGap { seq: 2 }),
            // Overlapping and out-of-order gaps.
            (
                vec![(5, 7), (7, 9)],
                RestoreError::GapsNotOrdered {
                    previous: (5, 7),
                    gap: (7, 9),
                },
            ),
            (
                vec![(5, 5), (4, 4)],
                RestoreError::GapsNotOrdered {
                    previous: (5, 5),
                    gap: (4, 4),
                },
            ),
            // Malformed ranges.
            (vec![(5, 4)], RestoreError::InvalidRange { from: 5, to: 4 }),
            (
                vec![(5, u64::MAX)],
                RestoreError::InvalidRange {
                    from: 5,
                    to: u64::MAX,
                },
            ),
        ];
        for (gaps, expected) in cases {
            let ring = persisted_ring(&node, &[(2, 2)]);
            assert_eq!(
                Aggregator::restore(ring, gaps).unwrap_err(),
                expected,
                "gaps must be refused"
            );
        }
        // Adjacent gaps merge into the canonical reported form, and
        // a retention hole below the oldest stored seq (seq 4 here,
        // claimed by no gap) is not a contradiction.
        let ring = persisted_ring(&node, &[(5, 2)]);
        let aggregator = Aggregator::restore(ring, vec![(0, 1), (2, 2)]).unwrap();
        assert_eq!(aggregator.permanent_gaps(), &[(0, 2)]);
        assert_eq!(aggregator.high_water(), Some(6));
        // Empty ring and no gaps restore to a fresh aggregator;
        // gaps alone restore to their last end.
        let fresh = Aggregator::restore(Ring::new("web-0", "app", BIG), Vec::new()).unwrap();
        assert_eq!(fresh.high_water(), None);
        let dropped_only =
            Aggregator::restore(Ring::new("web-0", "app", BIG), vec![(0, 3)]).unwrap();
        assert_eq!(dropped_only.high_water(), Some(3));
    }

    #[test]
    fn restore_rejects_unaccounted_holes_below_high_water() {
        let node = node_ring(10);
        // Interior hole: stored {2,3,5,6}, gaps [(0,1)] — seq 4 is
        // neither stored nor a permanent gap, yet high-water would
        // be 6 and re-delivering seq 4 would ack as a duplicate.
        let ring = persisted_ring(&node, &[(2, 2), (5, 2)]);
        assert_eq!(
            Aggregator::restore(ring, vec![(0, 1)]).unwrap_err(),
            RestoreError::Unaccounted { seq: 4 }
        );
        // Trailing hole: stored {2,3}, gaps [(5,5)] — seq 4 is
        // unaccounted below the gap-derived high-water of 5.
        let ring = persisted_ring(&node, &[(2, 2)]);
        assert_eq!(
            Aggregator::restore(ring, vec![(5, 5)]).unwrap_err(),
            RestoreError::Unaccounted { seq: 4 }
        );
        // Gaps alone with a hole between them are likewise refused;
        // sequences before the first gap stay retention holes.
        assert_eq!(
            Aggregator::restore(Ring::new("web-0", "app", BIG), vec![(2, 3), (5, 5)]).unwrap_err(),
            RestoreError::Unaccounted { seq: 4 }
        );
        // The same shapes with the hole recorded as a gap restore.
        let ring = persisted_ring(&node, &[(2, 2), (5, 2)]);
        assert!(Aggregator::restore(ring, vec![(0, 1), (4, 4)]).is_ok());
        let ring = persisted_ring(&node, &[(2, 2)]);
        assert!(Aggregator::restore(ring, vec![(4, 5)]).is_ok());
    }

    /// Hand-build gap bytes with a correct CRC but without the
    /// canonical check, to prove decode refuses non-canonical
    /// payloads on their merits and not only via the CRC.
    fn raw_gap_bytes(gaps: &[(u64, u64)]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(GAP_MAGIC);
        out.push(GAP_VERSION);
        out.extend_from_slice(&(gaps.len() as u32).to_le_bytes());
        for &(from, to) in gaps {
            out.extend_from_slice(&from.to_le_bytes());
            out.extend_from_slice(&to.to_le_bytes());
        }
        let crc = record::crc32(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    #[test]
    fn permanent_gap_codec_round_trips_empty_and_multi_range() {
        for gaps in [
            Vec::new(),
            vec![(0, 0)],
            vec![(0, 1), (4, 4), (7, 9), (u64::MAX - 1, u64::MAX - 1)],
        ] {
            let bytes = encode_permanent_gaps(&gaps).unwrap();
            assert_eq!(
                bytes.len(),
                GAP_HEADER + gaps.len() * GAP_RANGE_BYTES + GAP_CRC_BYTES
            );
            assert_eq!(decode_permanent_gaps(&bytes).unwrap(), gaps);
        }
        // One stored sequence between ranges is the tightest
        // canonical spacing; it must not be read as adjacency.
        let tight = vec![(0, 1), (3, 3)];
        assert_eq!(
            decode_permanent_gaps(&encode_permanent_gaps(&tight).unwrap()).unwrap(),
            tight
        );
    }

    #[test]
    fn permanent_gap_codec_rejects_non_canonical_on_both_sides() {
        type Case = (Vec<(u64, u64)>, GapEncodeError, GapDecodeError);
        let cases: Vec<Case> = vec![
            // Overlapping.
            (
                vec![(0, 5), (5, 9)],
                GapEncodeError::NotCanonical {
                    previous: (0, 5),
                    gap: (5, 9),
                },
                GapDecodeError::NotCanonical {
                    previous: (0, 5),
                    gap: (5, 9),
                },
            ),
            // Adjacent: one range in canonical form, never two.
            (
                vec![(0, 1), (2, 2)],
                GapEncodeError::NotCanonical {
                    previous: (0, 1),
                    gap: (2, 2),
                },
                GapDecodeError::NotCanonical {
                    previous: (0, 1),
                    gap: (2, 2),
                },
            ),
            // Out of order.
            (
                vec![(5, 5), (4, 4)],
                GapEncodeError::NotCanonical {
                    previous: (5, 5),
                    gap: (4, 4),
                },
                GapDecodeError::NotCanonical {
                    previous: (5, 5),
                    gap: (4, 4),
                },
            ),
            // Reversed range.
            (
                vec![(5, 4)],
                GapEncodeError::InvalidRange { from: 5, to: 4 },
                GapDecodeError::InvalidRange { from: 5, to: 4 },
            ),
            // Ending at u64::MAX leaves no sequence after it.
            (
                vec![(5, u64::MAX)],
                GapEncodeError::InvalidRange {
                    from: 5,
                    to: u64::MAX,
                },
                GapDecodeError::InvalidRange {
                    from: 5,
                    to: u64::MAX,
                },
            ),
        ];
        for (gaps, encode_err, decode_err) in cases {
            assert_eq!(encode_permanent_gaps(&gaps), Err(encode_err));
            assert_eq!(
                decode_permanent_gaps(&raw_gap_bytes(&gaps)),
                Err(decode_err)
            );
        }
    }

    #[test]
    fn permanent_gap_decode_rejects_torn_corrupt_and_oversized_input() {
        let gaps = vec![(0, 1), (4, 4)];
        let bytes = encode_permanent_gaps(&gaps).unwrap();
        // Every proper prefix is a torn write and is refused.
        for len in 0..bytes.len() {
            assert!(
                decode_permanent_gaps(&bytes[..len]).is_err(),
                "prefix of {len} bytes must be refused"
            );
        }
        assert_eq!(
            decode_permanent_gaps(&bytes[..GAP_HEADER]),
            Err(GapDecodeError::TooShort { len: GAP_HEADER })
        );
        // One trailing byte past the count's implied end.
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(
            decode_permanent_gaps(&trailing),
            Err(GapDecodeError::TrailingBytes { extra: 1 })
        );
        // A bit flip inside a range fails the CRC; so does a flip
        // in the stored CRC itself.
        let mut flipped = bytes.clone();
        flipped[GAP_HEADER] ^= 0x01;
        assert!(matches!(
            decode_permanent_gaps(&flipped),
            Err(GapDecodeError::CrcMismatch { .. })
        ));
        let mut flipped_crc = bytes.clone();
        *flipped_crc.last_mut().unwrap() ^= 0x01;
        assert!(matches!(
            decode_permanent_gaps(&flipped_crc),
            Err(GapDecodeError::CrcMismatch { .. })
        ));
        // No single-byte corruption anywhere — magic, version,
        // count, ranges or CRC — decodes to some other gap set.
        for pos in 0..bytes.len() {
            for mask in [0x01u8, 0x80] {
                let mut corrupt = bytes.clone();
                corrupt[pos] ^= mask;
                assert!(
                    decode_permanent_gaps(&corrupt).is_err(),
                    "flip at byte {pos} with mask {mask:#04x} must be refused"
                );
            }
        }
        // Bad magic, and an unknown version even with a repaired
        // CRC (the version gate is not the CRC in disguise).
        let mut bad_magic = bytes.clone();
        bad_magic[0] = b'X';
        assert_eq!(
            decode_permanent_gaps(&bad_magic),
            Err(GapDecodeError::BadMagic)
        );
        let mut future = bytes.clone();
        future[4] = GAP_VERSION + 1;
        let crc = record::crc32(&future[..future.len() - GAP_CRC_BYTES]);
        let crc_at = future.len() - GAP_CRC_BYTES;
        future[crc_at..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_permanent_gaps(&future),
            Err(GapDecodeError::UnsupportedVersion {
                version: GAP_VERSION + 1
            })
        );
        // An oversized count is refused from the length check,
        // before any allocation is sized by it.
        let mut oversized = encode_permanent_gaps(&[]).unwrap();
        oversized[5..9].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            decode_permanent_gaps(&oversized),
            Err(GapDecodeError::Truncated {
                expected: (GAP_HEADER + GAP_CRC_BYTES) as u64
                    + u32::MAX as u64 * GAP_RANGE_BYTES as u64,
                actual: GAP_HEADER + GAP_CRC_BYTES,
            })
        );
        // A count smaller than the payload is trailing bytes, not
        // a silently shortened gap set.
        let mut undercounted = bytes.clone();
        undercounted[5..9].copy_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            decode_permanent_gaps(&undercounted),
            Err(GapDecodeError::TrailingBytes {
                extra: GAP_RANGE_BYTES
            })
        );
    }

    #[test]
    fn decoded_gaps_restore_aggregator_and_reshipped_batch_dedupes() {
        // Persisted state as in the restore test: stored {2,3,5,6},
        // gaps (0,1), (4,4), (7,7) — but the gaps arrive through
        // the codec, as the shell would read them back.
        let node = node_ring(10);
        let gaps = vec![(0, 1), (4, 4), (7, 7)];
        let decoded = decode_permanent_gaps(&encode_permanent_gaps(&gaps).unwrap()).unwrap();
        assert_eq!(decoded, gaps);
        let ring = persisted_ring(&node, &[(2, 2), (5, 2)]);
        let mut aggregator = Aggregator::restore(ring, decoded).unwrap();
        assert_eq!(aggregator.high_water(), Some(7));
        assert_eq!(aggregator.permanent_gaps(), gaps.as_slice());
        // Re-shipping an already-accounted batch acks every
        // sequence as a duplicate, gap sequences included.
        let reshipped = aggregator.receive_batch(&batch_from(&node, 2, 5));
        assert!(matches!(
            reshipped,
            Response::Ack {
                high_water: Some(7),
                stored: 0,
                duplicates: 5,
                ..
            }
        ));
        // And the gaps re-encode to the identical bytes, so a
        // restart cycle is a fixed point.
        assert_eq!(
            encode_permanent_gaps(aggregator.permanent_gaps()).unwrap(),
            encode_permanent_gaps(&gaps).unwrap()
        );
    }

    #[test]
    fn wrong_stream_message_stores_nothing() {
        let ring = node_ring(3);
        let shipper = Shipper::new("web-0", "app");
        let message = shipper.next_message(&ring).unwrap();
        let mut other = Aggregator::new("db-0", "app", BIG);
        assert_eq!(other.receive(&message), Response::WrongStream);
        assert_eq!(other.high_water(), None);
    }
}
