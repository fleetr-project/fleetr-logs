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
        let rotate = match self.segments.last() {
            Some(active) => {
                !active.bytes.is_empty()
                    && active.bytes.len() + framed.len() > self.caps.segment_bytes
            }
            None => false,
        };
        if rotate || self.segments.is_empty() {
            self.segments.push(Segment {
                base_seq: self.next_seq,
                newest_ts_ms: ts_ms,
                bytes: Vec::new(),
                count: 0,
            });
        }
        let active = self.segments.last_mut().unwrap();
        active.bytes.extend_from_slice(&framed);
        active.count += 1;
        active.newest_ts_ms = active.newest_ts_ms.max(ts_ms);
        self.next_seq += 1;
        self.enforce_total();
        Ok(record.seq)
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
}
