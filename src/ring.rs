//! In-memory ring of segments for one (Pod, container) stream: the
//! sans-IO core of the node-side segment store and of the aggregator's
//! per-stream store. The I/O shell owns files and sockets; this type
//! owns rotation, retention, and follow-cursor semantics.
//!
//! Segments hold encoded records ([`crate::record`]). The writer assigns
//! sequence numbers. Rotation seals the active segment when the next
//! record would exceed `segment_bytes`; retention drops the oldest
//! sealed segments while the ring exceeds `total_bytes`, and
//! [`Ring::prune_older_than`] drops the oldest sealed segments while
//! they are entirely older than an age bound (prefix-only: it stops at
//! the first segment that is not old enough, so a segment with old
//! timestamps behind a newer one — non-monotonic capture times, e.g.
//! a clock step — survives until the segments before it go). The
//! active segment is never dropped, so a ring always
//! accepts writes even when one segment alone exceeds the caps.
//!
//! A follow cursor is just the next sequence number a reader wants.
//! Reading from a cursor whose records retention already dropped is an
//! explicit [`ReadError::CursorExpired`] naming the oldest available
//! sequence, never a silent jump forward.

use crate::record::{self, EncodeError, Record, Skipped, Stream};

#[derive(Debug, Clone, Copy)]
pub struct Caps {
    pub segment_bytes: usize,
    pub total_bytes: usize,
}

#[derive(Debug)]
struct Segment {
    base_seq: u64,
    /// Timestamp of the newest record in the segment (for age pruning).
    newest_ts_ms: u64,
    bytes: Vec<u8>,
    count: u64,
}

/// A follow cursor: the next sequence number to read. The string form
/// (`v1:<seq>`) is what `ctl logs -f` carries across reconnects; the
/// stream identity travels with the request, not the cursor.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Cursor(pub u64);

impl Cursor {
    pub fn encode(&self) -> String {
        format!("v1:{}", self.0)
    }
    pub fn parse(s: &str) -> Option<Cursor> {
        s.strip_prefix("v1:")?.parse().ok().map(Cursor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadError {
    /// Retention already dropped the records at this cursor.
    CursorExpired { oldest_available: u64 },
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Batch {
    pub records: Vec<Record>,
    /// Corrupt records skipped inside the read range, by segment-local
    /// position. Their sequence numbers are missing from `records`.
    pub skipped: Vec<Skipped>,
    /// Cursor for the next read: one past the newest record returned
    /// (or the input cursor when nothing was returned).
    pub next: Cursor,
}

/// Why a framed ingest ([`Ring::append_framed`] /
/// [`Ring::load_segment_bytes`]) was refused. Nothing is stored when
/// one of these is returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestError {
    /// The bytes are not exactly one whole frame (count found).
    NotOneRecord(usize),
    /// Bytes after the last whole frame (torn or untrusted length).
    TailBytes(usize),
    /// The single frame failed its CRC or body parse.
    Corrupt { reason: crate::record::SkipReason },
    /// A valid record naming a different (Pod, container) stream.
    WrongStream { pod: String, container: String },
    /// Sequence already ingested (repeat or out of order).
    Duplicate { seq: u64, next_seq: u64 },
    /// A loaded segment record whose sequence is not the one its
    /// position in the segment implies.
    SeqMismatch { expected: u64, found: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadReport {
    pub records: usize,
    /// Corrupt frames kept in the segment, reported again by reads.
    pub skipped: usize,
    /// Torn-tail bytes truncated instead of stored.
    pub tail_bytes: usize,
}

/// Whole framed records exported verbatim from a ring
/// ([`Ring::framed_range`]): `count` frames occupying sequences
/// `base_seq..base_seq + count`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FramedRange {
    pub base_seq: u64,
    pub bytes: Vec<u8>,
    pub count: usize,
}

#[derive(Debug)]
pub struct Ring {
    pod: String,
    container: String,
    caps: Caps,
    segments: Vec<Segment>,
    next_seq: u64,
}

impl Ring {
    pub fn new(pod: &str, container: &str, caps: Caps) -> Ring {
        Ring {
            pod: pod.to_owned(),
            container: container.to_owned(),
            caps,
            segments: Vec::new(),
            next_seq: 0,
        }
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Oldest sequence still readable, if anything was ever written.
    pub fn oldest_available(&self) -> Option<u64> {
        self.segments.first().map(|s| s.base_seq)
    }

    /// First sequence at or after `from_seq` that this ring holds a
    /// frame for, if any. Above `from_seq` means the sequences in
    /// between are gone (retention or a permanent gap).
    pub fn first_seq_at_or_after(&self, from_seq: u64) -> Option<u64> {
        for segment in &self.segments {
            if segment.base_seq + segment.count > from_seq {
                return Some(segment.base_seq.max(from_seq));
            }
        }
        None
    }

    pub fn total_bytes(&self) -> usize {
        self.segments.iter().map(|s| s.bytes.len()).sum()
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Append one payload; returns its sequence number.
    pub fn append(
        &mut self,
        ts_ms: u64,
        stream: Stream,
        payload: &[u8],
    ) -> Result<u64, EncodeError> {
        let record = Record {
            seq: self.next_seq,
            ts_ms,
            stream,
            pod: self.pod.clone(),
            container: self.container.clone(),
            payload: payload.to_vec(),
        };
        let framed = record::encode(&record)?;
        self.push_framed(record.seq, ts_ms, &framed);
        Ok(record.seq)
    }

    /// Place one whole framed record into the active segment (rotating
    /// first if it would overflow a non-empty segment), advance
    /// `next_seq` past `seq`, and enforce size retention. Callers have
    /// already validated the frame; `seq` may jump ahead of the old
    /// `next_seq`, leaving a visible gap (permanent-gap ingest). A
    /// jump starts a new segment, so every segment stays internally
    /// contiguous and `base_seq + count` is always one past its last
    /// held sequence — the invariant `read_from`, `framed_range`, and
    /// `first_seq_at_or_after` rely on to skip whole segments.
    fn push_framed(&mut self, seq: u64, ts_ms: u64, framed: &[u8]) {
        let rotate = match self.segments.last() {
            Some(active) => {
                !active.bytes.is_empty()
                    && (active.bytes.len() + framed.len() > self.caps.segment_bytes
                        || seq != active.base_seq + active.count)
            }
            None => false,
        };
        if rotate || self.segments.is_empty() {
            self.segments.push(Segment {
                base_seq: seq,
                newest_ts_ms: ts_ms,
                bytes: Vec::new(),
                count: 0,
            });
        }
        let active = self.segments.last_mut().unwrap();
        if active.bytes.is_empty() {
            active.base_seq = seq;
        }
        active.bytes.extend_from_slice(framed);
        active.count += 1;
        active.newest_ts_ms = active.newest_ts_ms.max(ts_ms);
        self.next_seq = seq + 1;
        self.enforce_total();
    }

    pub fn pod(&self) -> &str {
        &self.pod
    }

    pub fn container(&self) -> &str {
        &self.container
    }

    /// Ingest one whole framed record verbatim (aggregator append of a
    /// shipped record: no re-encoding, so the CRC survives the trip).
    /// The record must decode cleanly, belong to this stream, and carry
    /// `seq >= next_seq`; a jump ahead leaves a visible gap, a repeat
    /// or out-of-order `seq` is rejected rather than stored twice.
    /// Returns the ingested sequence number.
    pub fn append_framed(&mut self, framed: &[u8]) -> Result<u64, IngestError> {
        let decoded = record::decode(framed);
        if decoded.tail_bytes > 0 {
            return Err(IngestError::TailBytes(decoded.tail_bytes));
        }
        if let Some(skipped) = decoded.skipped.first() {
            return Err(IngestError::Corrupt {
                reason: skipped.reason,
            });
        }
        let [record] = decoded.records.as_slice() else {
            return Err(IngestError::NotOneRecord(decoded.records.len()));
        };
        if record.pod != self.pod || record.container != self.container {
            return Err(IngestError::WrongStream {
                pod: record.pod.clone(),
                container: record.container.clone(),
            });
        }
        if record.seq < self.next_seq {
            return Err(IngestError::Duplicate {
                seq: record.seq,
                next_seq: self.next_seq,
            });
        }
        let (seq, ts_ms) = (record.seq, record.ts_ms);
        self.push_framed(seq, ts_ms, framed);
        Ok(seq)
    }

    /// Load one segment's bytes verbatim (the shell reading a segment
    /// file back, or an aggregator segment). Unlike
    /// [`Ring::append_framed`], corrupt frames inside the segment are
    /// kept, so [`Ring::read_from`] reports them in `Batch.skipped`
    /// exactly as it would for corruption found on disk; a torn tail
    /// is truncated and reported, never stored. Valid records must
    /// belong to this stream and carry the sequence their position
    /// implies (`base_seq` + frame index); a mismatch rejects the
    /// whole segment and stores nothing. `base_seq` must not rewind
    /// past already-ingested records. Size retention applies after
    /// the load, as after any append.
    pub fn load_segment_bytes(
        &mut self,
        base_seq: u64,
        bytes: &[u8],
    ) -> Result<LoadReport, IngestError> {
        if base_seq < self.next_seq {
            return Err(IngestError::Duplicate {
                seq: base_seq,
                next_seq: self.next_seq,
            });
        }
        let frames = record::frames(bytes);
        let stored_len = bytes.len() - frames.tail_bytes;
        let mut newest_ts_ms = 0;
        let mut records = 0;
        let mut skipped = 0;
        for (index, span) in frames.spans.iter().enumerate() {
            let decoded = record::decode(&bytes[span.pos..span.pos + span.len]);
            match decoded.records.as_slice() {
                [record] => {
                    if record.pod != self.pod || record.container != self.container {
                        return Err(IngestError::WrongStream {
                            pod: record.pod.clone(),
                            container: record.container.clone(),
                        });
                    }
                    let expected = base_seq + index as u64;
                    if record.seq != expected {
                        return Err(IngestError::SeqMismatch {
                            expected,
                            found: record.seq,
                        });
                    }
                    newest_ts_ms = newest_ts_ms.max(record.ts_ms);
                    records += 1;
                }
                _ => skipped += 1,
            }
        }
        let count = frames.spans.len() as u64;
        if count > 0 {
            self.segments.push(Segment {
                base_seq,
                newest_ts_ms,
                bytes: bytes[..stored_len].to_vec(),
                count,
            });
            self.next_seq = base_seq + count;
            self.enforce_total();
        }
        Ok(LoadReport {
            records,
            skipped,
            tail_bytes: frames.tail_bytes,
        })
    }

    /// Export whole framed records verbatim starting at `from_seq`, in
    /// sequence order, stopping before either cap would be exceeded —
    /// except that the first frame is always included, even if it
    /// alone exceeds `max_bytes`, so a single large record can never
    /// stall a shipper. Corrupt frames are exported as-is (the
    /// receiver skips and reports them; their sequence is the position
    /// they occupy). `from_seq` below retention is
    /// [`ReadError::CursorExpired`], naming the oldest available
    /// sequence so the caller can report the dropped range.
    pub fn framed_range(
        &self,
        from_seq: u64,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<FramedRange, ReadError> {
        if let Some(oldest) = self.oldest_available() {
            if from_seq < oldest {
                return Err(ReadError::CursorExpired {
                    oldest_available: oldest,
                });
            }
        }
        let mut out = FramedRange {
            base_seq: from_seq,
            bytes: Vec::new(),
            count: 0,
        };
        for segment in &self.segments {
            if segment.base_seq + segment.count <= from_seq {
                continue;
            }
            for (index, span) in record::frames(&segment.bytes).spans.iter().enumerate() {
                if segment.base_seq + index as u64 != from_seq + out.count as u64 {
                    continue;
                }
                if out.count >= max_records {
                    return Ok(out);
                }
                if out.count > 0 && out.bytes.len() + span.len > max_bytes {
                    return Ok(out);
                }
                out.bytes
                    .extend_from_slice(&segment.bytes[span.pos..span.pos + span.len]);
                out.count += 1;
            }
        }
        Ok(out)
    }

    fn enforce_total(&mut self) {
        // Never drop the active (last) segment.
        while self.segments.len() > 1 && self.total_bytes() > self.caps.total_bytes {
            self.segments.remove(0);
        }
    }

    /// Drop sealed segments whose newest record is older than
    /// `cutoff_ms` (age retention), oldest first. Prefix-only: pruning
    /// stops at the first sealed segment that is not old enough, even
    /// if a later segment is older (non-monotonic capture timestamps),
    /// because dropping a middle segment would hole the sequence space
    /// and break cursor semantics. Returns how many were dropped.
    pub fn prune_older_than(&mut self, cutoff_ms: u64) -> usize {
        let mut dropped = 0;
        while self.segments.len() > 1 && self.segments[0].newest_ts_ms < cutoff_ms {
            self.segments.remove(0);
            dropped += 1;
        }
        dropped
    }

    /// Read every record at or after `cursor`.
    pub fn read_from(&self, cursor: Cursor) -> Result<Batch, ReadError> {
        if let Some(oldest) = self.oldest_available() {
            if cursor.0 < oldest {
                return Err(ReadError::CursorExpired {
                    oldest_available: oldest,
                });
            }
        }
        let mut batch = Batch {
            next: cursor,
            ..Batch::default()
        };
        for segment in &self.segments {
            if segment.base_seq + segment.count <= cursor.0 {
                continue;
            }
            let decoded = record::decode(&segment.bytes);
            batch.skipped.extend(decoded.skipped);
            for record in decoded.records {
                if record.seq >= cursor.0 {
                    batch.next = Cursor(record.seq + 1);
                    batch.records.push(record);
                }
            }
        }
        Ok(batch)
    }

    /// Segment summaries for the sparse index: one entry per segment,
    /// never per record.
    pub fn segment_summaries(&self) -> Vec<SegmentSummary> {
        self.segments
            .iter()
            .map(|s| {
                let decoded = record::decode(&s.bytes);
                let min_ts_ms = decoded.records.iter().map(|r| r.ts_ms).min().unwrap_or(0);
                SegmentSummary {
                    base_seq: s.base_seq,
                    count: s.count,
                    bytes: s.bytes.len(),
                    min_ts_ms,
                    max_ts_ms: s.newest_ts_ms,
                }
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentSummary {
    pub base_seq: u64,
    pub count: u64,
    pub bytes: usize,
    pub min_ts_ms: u64,
    pub max_ts_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    const BIG: Caps = Caps {
        segment_bytes: 1 << 20,
        total_bytes: 1 << 24,
    };

    fn payload(i: u64) -> Vec<u8> {
        format!("line {i}\n").into_bytes()
    }

    #[test]
    fn rotation_at_size_limit_keeps_every_record_readable() {
        // Each framed record is ~45 bytes; 128-byte segments hold 2.
        let mut ring = Ring::new(
            "web-0",
            "app",
            Caps {
                segment_bytes: 128,
                total_bytes: 1 << 20,
            },
        );
        for i in 0..7 {
            assert_eq!(
                ring.append(1000 + i, Stream::Stdout, &payload(i)).unwrap(),
                i
            );
        }
        assert!(ring.segment_count() >= 3, "{}", ring.segment_count());
        let batch = ring.read_from(Cursor(0)).unwrap();
        let seqs: Vec<u64> = batch.records.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, (0..7).collect::<Vec<_>>());
        assert_eq!(batch.next, Cursor(7));
    }

    #[test]
    fn retention_drops_oldest_and_expires_old_cursors() {
        let mut ring = Ring::new(
            "web-0",
            "app",
            Caps {
                segment_bytes: 128,
                total_bytes: 256,
            },
        );
        for i in 0..20 {
            ring.append(1000 + i, Stream::Stdout, &payload(i)).unwrap();
            assert!(
                ring.total_bytes() <= 256 || ring.segment_count() == 1,
                "total {} after {i}",
                ring.total_bytes()
            );
        }
        let oldest = ring.oldest_available().unwrap();
        assert!(oldest > 0, "retention must have dropped something");
        assert_eq!(
            ring.read_from(Cursor(0)),
            Err(ReadError::CursorExpired {
                oldest_available: oldest
            })
        );
        let batch = ring.read_from(Cursor(oldest)).unwrap();
        assert_eq!(batch.records.first().unwrap().seq, oldest);
        assert_eq!(batch.records.last().unwrap().seq, 19);
    }

    #[test]
    fn follow_cursor_resumes_without_gaps_or_duplicates() {
        let mut ring = Ring::new("web-0", "app", BIG);
        let mut cursor = Cursor(0);
        let mut seen = Vec::new();
        // Interleave writes and reads, like a reconnecting follower.
        for round in 0..5 {
            for i in 0..3 {
                let seq = round * 3 + i;
                ring.append(1000 + seq, Stream::Stderr, &payload(seq))
                    .unwrap();
            }
            let batch = ring.read_from(cursor).unwrap();
            seen.extend(batch.records.iter().map(|r| r.seq));
            cursor = batch.next;
            // A re-read at the same cursor returns nothing new.
            assert!(ring.read_from(cursor).unwrap().records.is_empty());
        }
        assert_eq!(seen, (0..15).collect::<Vec<_>>());
        assert_eq!(Cursor::parse(&cursor.encode()), Some(cursor));
        assert_eq!(Cursor::parse("v2:1"), None);
        assert_eq!(Cursor::parse("junk"), None);
    }

    #[test]
    fn age_pruning_drops_only_sealed_old_segments() {
        let mut ring = Ring::new(
            "web-0",
            "app",
            Caps {
                segment_bytes: 128,
                total_bytes: 1 << 20,
            },
        );
        for i in 0..6 {
            ring.append(1000 + i * 1000, Stream::Stdout, &payload(i))
                .unwrap();
        }
        let before = ring.segment_count();
        assert!(before >= 2);
        let dropped = ring.prune_older_than(3500);
        assert!(dropped >= 1 && dropped < before);
        // The active segment survives even if it is also old.
        let dropped = ring.prune_older_than(u64::MAX);
        assert_eq!(ring.segment_count(), 1);
        assert!(dropped >= 1);
        assert!(ring
            .read_from(Cursor(ring.oldest_available().unwrap()))
            .is_ok());
    }

    #[test]
    fn age_pruning_is_prefix_only_under_non_monotonic_timestamps() {
        let mut ring = Ring::new(
            "web-0",
            "app",
            Caps {
                segment_bytes: 128,
                total_bytes: 1 << 20,
            },
        );
        // Clock step backwards mid-stream: old segments sit behind a
        // newer front segment.
        for (seq, ts) in [9000, 9000, 9000, 9000, 1000, 1000, 1000, 1000, 9000, 9000]
            .into_iter()
            .enumerate()
        {
            ring.append(ts, Stream::Stdout, &payload(seq as u64))
                .unwrap();
        }
        assert!(ring.segment_count() >= 3);
        // Prefix-only: the front segment is not old enough, so nothing
        // is dropped even though later sealed segments are.
        assert_eq!(ring.prune_older_than(5000), 0);
        let batch = ring.read_from(Cursor(0)).unwrap();
        let seqs: Vec<u64> = batch.records.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, (0..10).collect::<Vec<_>>());
    }
    #[test]
    fn append_framed_ingests_verbatim_and_rejects_duplicates() {
        let mut source = Ring::new("web-0", "app", BIG);
        for i in 0..3 {
            source
                .append(1000 + i, Stream::Stdout, &payload(i))
                .unwrap();
        }
        let range = source.framed_range(0, 10, 1 << 20).unwrap();
        assert_eq!((range.base_seq, range.count), (0, 3));
        let mut dest = Ring::new("web-0", "app", BIG);
        for span in record::frames(&range.bytes).spans {
            dest.append_framed(&range.bytes[span.pos..span.pos + span.len])
                .unwrap();
        }
        let batch = dest.read_from(Cursor(0)).unwrap();
        assert_eq!(
            batch.records.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        // Re-ingesting an old frame is a duplicate, never stored twice.
        let first = &range.bytes[..record::frames(&range.bytes).spans[0].len];
        assert_eq!(
            dest.append_framed(first),
            Err(IngestError::Duplicate {
                seq: 0,
                next_seq: 3
            })
        );
        // A corrupt frame is refused, not stored.
        let mut corrupt = first.to_vec();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0x40;
        let mut fresh = Ring::new("web-0", "app", BIG);
        assert!(matches!(
            fresh.append_framed(&corrupt),
            Err(IngestError::Corrupt { .. })
        ));
        assert_eq!(fresh.next_seq(), 0);
    }

    #[test]
    fn append_framed_gap_starts_new_segment_so_tail_stays_readable() {
        // Ingest 0, 1, then jump over 2 (permanent gap) to 3, 4. The
        // post-gap records must stay readable from a cursor at the
        // tail: if they shared the first segment, its `base_seq +
        // count` would claim to end at 4 and `read_from(Cursor(4))`
        // would skip the segment holding seq 4.
        let mut source = Ring::new("web-0", "app", BIG);
        for i in 0..5 {
            source
                .append(1000 + i, Stream::Stdout, &payload(i))
                .unwrap();
        }
        let range = source.framed_range(0, 10, 1 << 20).unwrap();
        let spans = record::frames(&range.bytes).spans;
        let mut dest = Ring::new("web-0", "app", BIG);
        for index in [0, 1, 3, 4] {
            let span = spans[index];
            dest.append_framed(&range.bytes[span.pos..span.pos + span.len])
                .unwrap();
        }
        let seqs_at = |cursor: u64| {
            dest.read_from(Cursor(cursor))
                .unwrap()
                .records
                .iter()
                .map(|r| r.seq)
                .collect::<Vec<_>>()
        };
        assert_eq!(seqs_at(0), vec![0, 1, 3, 4]);
        assert_eq!(seqs_at(3), vec![3, 4]);
        assert_eq!(seqs_at(4), vec![4]);
        assert_eq!(dest.read_from(Cursor(4)).unwrap().next, Cursor(5));
        assert_eq!(seqs_at(5), Vec::<u64>::new());
        assert_eq!(dest.first_seq_at_or_after(2), Some(3));
        assert_eq!(dest.first_seq_at_or_after(4), Some(4));
        assert_eq!(dest.first_seq_at_or_after(5), None);
        let tail = dest.framed_range(4, 10, 1 << 20).unwrap();
        assert_eq!((tail.base_seq, tail.count), (4, 1));
        let after_gap = dest.framed_range(3, 10, 1 << 20).unwrap();
        assert_eq!((after_gap.base_seq, after_gap.count), (3, 2));
    }

    #[test]
    fn load_segment_bytes_makes_skipped_reachable_and_truncates_tail() {
        let mut source = Ring::new("web-0", "app", BIG);
        for i in 0..3 {
            source
                .append(1000 + i, Stream::Stdout, &payload(i))
                .unwrap();
        }
        let mut bytes = source.framed_range(0, 10, 1 << 20).unwrap().bytes;
        // Corrupt the middle record on "disk", then a torn tail.
        let spans = record::frames(&bytes).spans;
        bytes[spans[1].pos + spans[1].len - 1] ^= 0x40;
        bytes.extend_from_slice(b"torn");
        let mut ring = Ring::new("web-0", "app", BIG);
        let report = ring.load_segment_bytes(0, &bytes).unwrap();
        assert_eq!(
            report,
            LoadReport {
                records: 2,
                skipped: 1,
                tail_bytes: 4
            }
        );
        let batch = ring.read_from(Cursor(0)).unwrap();
        assert_eq!(
            batch.records.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![0, 2],
            "corrupt seq 1 is missing, not renumbered"
        );
        assert_eq!(batch.skipped.len(), 1);
        assert_eq!(ring.next_seq(), 3);
        // A segment whose records do not match its base is refused whole.
        let mut other = Ring::new("web-0", "app", BIG);
        assert_eq!(
            other.load_segment_bytes(5, &source.framed_range(0, 10, 1 << 20).unwrap().bytes),
            Err(IngestError::SeqMismatch {
                expected: 5,
                found: 0
            })
        );
        assert_eq!(other.next_seq(), 0);
    }
}
