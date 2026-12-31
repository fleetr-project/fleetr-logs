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
