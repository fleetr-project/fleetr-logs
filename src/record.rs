//! Segment record format: the shared on-disk / on-wire unit of the log
//! platform (see `docs/log-platform.md`).
//!
//! Framing deliberately matches the agent's existing segment files
//! (`fleetr-agent` `logseg`): `[body_len: u32 LE][crc32: u32 LE][body]`,
//! with the standard IEEE CRC-32 over the body. What is new is the body:
//! the agent stores the raw payload, this format stores a versioned
//! header (stream, sequence, timestamp, Pod/container identity) before
//! the payload, so a shipped segment is self-describing.
//!
//! Decoding never panics and never returns bytes that failed their CRC.
//! A record with a bad CRC (or a malformed body) but a plausible length
//! is skipped and reported, and decoding resumes at the next record. A
//! length that cannot be trusted (over [`MAX_BODY_BYTES`], or running
//! past the end of the buffer) stops decoding: everything from there is
//! reported as a torn/corrupt tail, because resynchronising after an
//! untrusted length would risk inventing records.

/// Largest accepted record body. A length above this is treated as
/// corruption, never as an allocation size.
pub const MAX_BODY_BYTES: usize = 1 << 20;

const VERSION: u8 = 1;
/// version(1) + stream(1) + seq(8) + ts_ms(8) + pod_len(2) + container_len(2)
const BODY_FIXED: usize = 22;
const FRAME_HEADER: usize = 8;

/// Which output stream a record was captured from.
///
/// Wire bytes: `0` stdout, `1` stderr, `2` merged. `Merged` is for
/// capture paths that cannot tell stdout from stderr apart (the
/// runtime drain merges them); it records that honestly instead of
/// misattributing the output to stdout. A reader built before
/// `Merged` existed rejects byte `2` in `from_byte`, so `parse_body`
/// fails and [`decode`] skips the record as
/// [`SkipReason::MalformedBody`] and resumes at the next record:
/// mixed-version readers skip merged records rather than
/// misattributing them, and the missing sequence numbers keep the
/// gap visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stream {
    Stdout,
    Stderr,
    Merged,
}

impl Stream {
    fn to_byte(self) -> u8 {
        match self {
            Stream::Stdout => 0,
            Stream::Stderr => 1,
            Stream::Merged => 2,
        }
    }
    fn from_byte(b: u8) -> Option<Stream> {
        match b {
            0 => Some(Stream::Stdout),
            1 => Some(Stream::Stderr),
            2 => Some(Stream::Merged),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Sequence number within the (Pod, container) stream, assigned by
    /// the writer, starting at 0 and increasing by 1 per record. Gaps in
    /// a read mean records were skipped as corrupt or dropped by
    /// retention; they are never silently renumbered.
    pub seq: u64,
    /// Capture time, milliseconds since the Unix epoch, supplied by the
    /// caller (sans-IO: this crate never reads a clock).
    pub ts_ms: u64,
    pub stream: Stream,
    pub pod: String,
    pub container: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EncodeError {
    /// Body would exceed [`MAX_BODY_BYTES`].
    TooLarge { body_bytes: usize },
    /// Pod or container name longer than the u16 length prefix allows.
    NameTooLong,
}

/// Encode one record into its framed form.
pub fn encode(record: &Record) -> Result<Vec<u8>, EncodeError> {
    let pod = record.pod.as_bytes();
    let container = record.container.as_bytes();
    if pod.len() > u16::MAX as usize || container.len() > u16::MAX as usize {
        return Err(EncodeError::NameTooLong);
    }
    let body_len = BODY_FIXED + pod.len() + container.len() + record.payload.len();
    if body_len > MAX_BODY_BYTES {
        return Err(EncodeError::TooLarge {
            body_bytes: body_len,
        });
    }
    let mut out = Vec::with_capacity(FRAME_HEADER + body_len);
    out.extend_from_slice(&(body_len as u32).to_le_bytes());
    out.extend_from_slice(&[0; 4]); // CRC placeholder, filled below.
    out.push(VERSION);
    out.push(record.stream.to_byte());
    out.extend_from_slice(&record.seq.to_le_bytes());
    out.extend_from_slice(&record.ts_ms.to_le_bytes());
    out.extend_from_slice(&(pod.len() as u16).to_le_bytes());
    out.extend_from_slice(pod);
    out.extend_from_slice(&(container.len() as u16).to_le_bytes());
    out.extend_from_slice(container);
    out.extend_from_slice(&record.payload);
    let crc = crc32(&out[FRAME_HEADER..]);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Why a record was skipped during decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    CrcMismatch,
    MalformedBody,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    /// Byte offset of the skipped record within the decoded buffer.
    pub pos: usize,
    pub reason: SkipReason,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decoded {
    pub records: Vec<Record>,
    /// Records skipped because their CRC or body was bad. Their payload
    /// bytes are never returned.
    pub skipped: Vec<Skipped>,
    /// Bytes at the end that could not be decoded at all (torn write, or
    /// an untrusted length). Decoding stops at the first such record.
    pub tail_bytes: usize,
}

/// Decode a run of framed records (one segment's bytes).
pub fn decode(bytes: &[u8]) -> Decoded {
    let mut out = Decoded::default();
    let mut pos = 0;
    while pos < bytes.len() {
        let rest = &bytes[pos..];
        if rest.len() < FRAME_HEADER {
            out.tail_bytes = rest.len();
            break;
        }
        let body_len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
        if body_len > MAX_BODY_BYTES || rest.len() - FRAME_HEADER < body_len {
            out.tail_bytes = rest.len();
            break;
        }
        let body = &rest[FRAME_HEADER..FRAME_HEADER + body_len];
        let want_crc = u32::from_le_bytes(rest[4..8].try_into().unwrap());
        if crc32(body) != want_crc {
            out.skipped.push(Skipped {
                pos,
                reason: SkipReason::CrcMismatch,
            });
        } else {
            match parse_body(body) {
                Some(record) => out.records.push(record),
                None => out.skipped.push(Skipped {
                    pos,
                    reason: SkipReason::MalformedBody,
                }),
            }
        }
        pos += FRAME_HEADER + body_len;
    }
    out
}

/// Byte span of one whole frame inside a buffer of framed records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSpan {
    pub pos: usize,
    pub len: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Frames {
    pub spans: Vec<FrameSpan>,
    /// Bytes after the last whole frame that cannot be framed at all
    /// (torn write, or an untrusted length). Same trust rule as
    /// [`decode`]: framing stops there and never allocates from a
    /// claimed length.
    pub tail_bytes: usize,
}

/// Split a buffer of framed records into whole-frame spans without
/// decoding bodies. A frame with a bad CRC or malformed body still
/// gets a span (its length was plausible); [`decode`] on the span
/// reports it as skipped.
pub fn frames(bytes: &[u8]) -> Frames {
    let mut out = Frames::default();
    let mut pos = 0;
    while pos < bytes.len() {
        let rest = &bytes[pos..];
        if rest.len() < FRAME_HEADER {
            out.tail_bytes = rest.len();
            break;
        }
        let body_len = u32::from_le_bytes(rest[0..4].try_into().unwrap()) as usize;
        if body_len > MAX_BODY_BYTES || rest.len() - FRAME_HEADER < body_len {
            out.tail_bytes = rest.len();
            break;
        }
        let len = FRAME_HEADER + body_len;
        out.spans.push(FrameSpan { pos, len });
        pos += len;
    }
    out
}

fn parse_body(body: &[u8]) -> Option<Record> {
    if body.len() < BODY_FIXED || body[0] != VERSION {
        return None;
    }
    let stream = Stream::from_byte(body[1])?;
    let seq = u64::from_le_bytes(body[2..10].try_into().unwrap());
    let ts_ms = u64::from_le_bytes(body[10..18].try_into().unwrap());
    let pod_len = u16::from_le_bytes(body[18..20].try_into().unwrap()) as usize;
    let pod_end = 20usize.checked_add(pod_len)?;
    let pod = std::str::from_utf8(body.get(20..pod_end)?).ok()?.to_owned();
    let clen_at = pod_end;
    let container_len =
        u16::from_le_bytes(body.get(clen_at..clen_at + 2)?.try_into().unwrap()) as usize;
    let container_end = clen_at.checked_add(2)?.checked_add(container_len)?;
    let container = std::str::from_utf8(body.get(clen_at + 2..container_end)?)
        .ok()?
        .to_owned();
    let payload = body.get(container_end..)?.to_vec();
    Some(Record {
        seq,
        ts_ms,
        stream,
        pod,
        container,
        payload,
    })
}

/// Standard IEEE CRC-32 (same polynomial and check value as the agent's
/// segment writer, so framing stays compatible).
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(seq: u64, payload: &[u8]) -> Record {
        Record {
            seq,
            ts_ms: 1_700_000_000_000 + seq,
            stream: if seq.is_multiple_of(2) {
                Stream::Stdout
            } else {
                Stream::Stderr
            },
            pod: "web-0".into(),
            container: "app".into(),
            payload: payload.to_vec(),
        }
    }

    #[test]
    fn crc32_matches_the_standard_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn round_trip_including_empty_and_binary_payloads() {
        let records = vec![rec(0, b"hello\n"), rec(1, b""), rec(2, &[0, 255, 10, 0])];
        let mut bytes = Vec::new();
        for r in &records {
            bytes.extend_from_slice(&encode(r).unwrap());
        }
        let decoded = decode(&bytes);
        assert_eq!(decoded.records, records);
        assert!(decoded.skipped.is_empty());
        assert_eq!(decoded.tail_bytes, 0);
    }

    /// Rewrite the stream byte of an encoded frame and repair its CRC,
    /// as a writer with a different `Stream` vocabulary would emit it.
    fn with_stream_byte(mut frame: Vec<u8>, stream_byte: u8) -> Vec<u8> {
        frame[FRAME_HEADER + 1] = stream_byte;
        let crc = crc32(&frame[FRAME_HEADER..]);
        frame[4..8].copy_from_slice(&crc.to_le_bytes());
        frame
    }

    #[test]
    fn every_stream_variant_round_trips_with_its_wire_byte() {
        // Pin the wire bytes: renumbering any variant would silently
        // reinterpret every stored segment.
        for (stream, wire_byte) in [
            (Stream::Stdout, 0u8),
            (Stream::Stderr, 1),
            (Stream::Merged, 2),
        ] {
            let mut record = rec(0, b"line\n");
            record.stream = stream;
            let frame = encode(&record).unwrap();
            assert_eq!(frame[FRAME_HEADER + 1], wire_byte, "{stream:?}");
            let decoded = decode(&frame);
            assert_eq!(decoded.records, vec![record]);
            assert!(decoded.skipped.is_empty());
            assert_eq!(decoded.tail_bytes, 0);
        }
    }

    #[test]
    fn pre_existing_stream_bytes_still_decode_as_before() {
        // Frames as written before `Merged` existed: stream byte 0 is
        // stdout and 1 is stderr, unchanged by the new variant.
        for (wire_byte, stream) in [(0u8, Stream::Stdout), (1, Stream::Stderr)] {
            let frame = with_stream_byte(encode(&rec(0, b"old\n")).unwrap(), wire_byte);
            let decoded = decode(&frame);
            assert_eq!(decoded.records.len(), 1);
            assert_eq!(decoded.records[0].stream, stream);
            assert!(decoded.skipped.is_empty());
        }
    }

    #[test]
    fn unknown_stream_byte_is_skipped_as_malformed_not_misattributed() {
        // This is also what a pre-`Merged` reader does with byte 2:
        // `from_byte` rejects it, so the record is skipped as
        // malformed and decoding resumes at the next record instead
        // of guessing stdout.
        let mut bytes = with_stream_byte(encode(&rec(0, b"future\n")).unwrap(), 3);
        let first_len = bytes.len();
        bytes.extend_from_slice(&encode(&rec(1, b"after")).unwrap());
        let decoded = decode(&bytes);
        assert_eq!(decoded.records.len(), 1);
        assert_eq!(decoded.records[0].seq, 1);
        assert_eq!(
            decoded.skipped,
            vec![Skipped {
                pos: 0,
                reason: SkipReason::MalformedBody
            }]
        );
        assert_eq!(decoded.tail_bytes, 0);
        assert!(first_len > 0);
    }

    #[test]
    fn corrupt_record_is_skipped_and_reported_never_returned() {
        let mut bytes = Vec::new();
        for i in 0..3 {
            bytes.extend_from_slice(&encode(&rec(i, b"payload")).unwrap());
        }
        // Flip a payload byte inside the middle record.
        let first_len = encode(&rec(0, b"payload")).unwrap().len();
        bytes[first_len + FRAME_HEADER + BODY_FIXED + 5] ^= 0x40;
        let decoded = decode(&bytes);
        let seqs: Vec<u64> = decoded.records.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, vec![0, 2], "corrupt record must not be returned");
        assert_eq!(
            decoded.skipped,
            vec![Skipped {
                pos: first_len,
                reason: SkipReason::CrcMismatch
            }]
        );
        assert_eq!(decoded.tail_bytes, 0);
    }

    #[test]
    fn untrusted_length_stops_decoding_without_panicking() {
        let mut bytes = encode(&rec(0, b"ok")).unwrap();
        // A header claiming a huge body, then garbage.
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(b"garbage");
        let decoded = decode(&bytes);
        assert_eq!(decoded.records.len(), 1);
        assert_eq!(decoded.tail_bytes, 8 + 7);
        // Truncated final record is a torn tail, not a record.
        let mut torn = encode(&rec(0, b"hello world")).unwrap();
        torn.truncate(torn.len() - 3);
        let decoded = decode(&torn);
        assert!(decoded.records.is_empty());
        assert_eq!(decoded.tail_bytes, torn.len());
    }

    #[test]
    fn oversize_record_is_rejected_at_encode() {
        let big = rec(0, &vec![b'x'; MAX_BODY_BYTES]);
        assert!(matches!(encode(&big), Err(EncodeError::TooLarge { .. })));
    }

    #[test]
    fn malformed_body_with_valid_crc_is_skipped() {
        // Hand-build a frame whose CRC is right but whose version is not.
        let mut body = vec![99u8];
        body.extend_from_slice(&[0; BODY_FIXED]);
        let mut frame = Vec::new();
        frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32(&body).to_le_bytes());
        frame.extend_from_slice(&body);
        frame.extend_from_slice(&encode(&rec(7, b"after")).unwrap());
        let decoded = decode(&frame);
        assert_eq!(decoded.records.len(), 1);
        assert_eq!(decoded.records[0].seq, 7);
        assert_eq!(decoded.skipped[0].reason, SkipReason::MalformedBody);
    }
}
