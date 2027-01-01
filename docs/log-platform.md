# Log platform design

Phase 2 (PLAN.md): the agent appends container stdout/stderr to per-Pod
ring segment files (length-prefixed records + CRC); `ctl logs -f`
streams through the API; a shipper forwards node segments to cluster
aggregation; a sparse index by time + labels (no full-text index);
retention by size and age with automatic rotation. Verification bar:
log rotation and stream reconnect work.

This document is the design from fleetr-logs#1. The first slice is
implemented in this crate (`src/record.rs`, `src/ring.rs`,
`src/index.rs`), as is the shipper/aggregator protocol core
(`src/ship.rs`, fleetr-logs#3: batch/ack/gap state machines for both
ends, duplicate and dropped-range handling, and the `Ring` ingest API
— `append_framed` / `load_segment_bytes` / `framed_range`); the rest
is sequenced under "Child issues" below.

## Current state

`fleetr-agent` already captures container output into per-container
segment directories (`logseg`): files named by base offset, records
framed `[len: u32 LE][crc32: u32 LE][payload]`, offset = sequence
number, rotation at a segment byte cap, retention deleting the oldest
segments over a total byte cap, torn-tail truncation on open. What it
does not have: timestamps, stdout/stderr distinction, Pod/container
identity inside the record, shipping, aggregation, an index, or follow
cursors. Its payload is the raw output chunk.

## Segment record format

Framing is unchanged from the agent's, so segment files stay one
format family: `[body_len: u32 LE][crc32: u32 LE][body]`, CRC is the
standard IEEE CRC-32 over the body (check value `0xCBF43926` for
`"123456789"`, same as the agent's writer). The body gains a versioned
header before the payload:

| Field | Size | Notes |
|---|---|---|
| version | u8 | `1`. Unknown versions are malformed, never guessed. |
| stream | u8 | `0` stdout, `1` stderr, `2` merged (capture could not tell them apart). A reader predating `2` rejects it as a malformed body, so mixed-version readers skip merged records (gap visible as missing seqs) rather than misattributing them to stdout. |
| seq | u64 LE | Per-(Pod, container) sequence, from 0, +1 per record. |
| ts_ms | u64 LE | Capture time, ms since Unix epoch, supplied by the writer's shell. |
| pod | u16 LE len + UTF-8 | Pod name. |
| container | u16 LE len + UTF-8 | Container name. |
| payload | rest of body | Raw output chunk, may be empty or binary. |

Identity is repeated per record (not only in a segment header) so a
shipped segment is self-describing and records from many streams can
share one aggregator segment later without a side table. The cost is
tens of bytes per record; hypothesis: acceptable at fleetr's scale,
verify by measuring segment bytes vs payload bytes on a real workload
before adding a header-only variant.

Body length is capped at 1 MiB (`MAX_BODY_BYTES`). A length above the
cap, or running past the buffer, is untrusted: decoding stops there
and reports a torn/corrupt tail rather than resynchronising on
attacker- or corruption-controlled bytes, and never allocates from the
claimed length. A record with a plausible length but a bad CRC or
malformed body is skipped and reported (`Skipped { pos, reason }`);
decoding resumes at the next record. Corrupt payload bytes are never
returned, and the missing sequence numbers make the gap visible to
readers instead of silently renumbering.

Migration: agent segments written before this format have raw-payload
bodies. A v1 reader must never be fed pre-v1 segments: the framing and
CRC are identical (the pre-v1 CRC over the raw payload equals the v1
CRC over the body), so a pre-v1 payload whose bytes happen to form a
valid v1 header (version 1, stream 0/1/2, in-bounds lengths, UTF-8
names) parses as a v1 record with garbage identity instead of being
skipped as malformed. Text output makes that unlikely, not
impossible, so malformed-skip is not a migration guard. The guard is
segregation at the writer switch: the agent child issue below, when it
switches the writer to v1, must segregate or delete the pre-v1 segment
directories (e.g. start v1 segments in a fresh directory) so no v1
reader ever opens them. Pre-existing node segments are short-lived
ring data and are dropped by retention, not converted. That is a
deliberate decision, recorded here so nobody builds a converter by
accident.

## Node ring: rotation and retention

One ring per (Pod, container) stream (`src/ring.rs` is the in-memory
sans-IO core; the agent shell maps segments to files as today).
Rotation seals the active segment when the next record would exceed
`segment_bytes` (a single record larger than the cap still lands in a
fresh segment; writes never fail for size alone below the 1 MiB body
cap). Retention, both tiers:

- Size: while total bytes exceed `total_bytes`, drop the oldest
  sealed segment. The active segment is never dropped.
- Age: drop the oldest sealed segments while their newest record is
  older than `now - max_age` — oldest-first and prefix-only: pruning
  stops at the first sealed segment that is not old enough, so with
  non-monotonic capture timestamps (a clock step) an old segment
  behind a newer one survives until the segments before it go.
  Dropping a middle segment would hole the sequence space and break
  cursor semantics, so per-segment age eviction is deliberately not
  offered; the aggregator tier must not assume it either. Also never
  the active segment, so a quiet Pod's last segment survives until it
  rotates or the Pod is deleted.

Defaults are a shell/config decision (agent child issue), not baked
into the core. When the aggregator is unreachable, node retention is
the backpressure: see shipper.

## Shipper protocol

Push, agent-initiated, over the existing mTLS control channel family
(identity from the certificate; the Pod/container in each record must
match streams that node is assigned, checked by the aggregator).

- The agent tracks, per stream, the highest sequence the aggregator
  has acknowledged (`acked_seq`, persisted with the segment directory).
- It sends batches of whole records starting at `acked_seq + 1`, in
  sequence order, each batch naming (pod, container, base_seq) and
  carrying the framed records verbatim — no re-encoding, so CRCs and
  sequence gaps survive the trip.
- The aggregator appends idempotently: records with `seq <=` its
  stored high-water mark for the stream are duplicates and dropped;
  a batch starting above `high_water + 1` is a gap, answered with the
  expected base so the agent resends from there (or reports the range
  retention already dropped, which the aggregator records as a
  permanent gap, visible in reads as missing sequence numbers).
- The aggregator replies with the new high-water mark; only then does
  the agent advance `acked_seq`. Disconnect at any point resumes from
  `acked_seq + 1`; duplicates are harmless by the rule above.
- Aggregator restart recovery: the shell persists, per stream, the
  segment files and the permanent-gap ranges
  (`Aggregator::permanent_gaps`, in the checked versioned encoding
  `encode_permanent_gaps` / `decode_permanent_gaps`: magic, version,
  count, ranges, CRC; torn, corrupt or non-canonical bytes are a
  typed error, never a partial gap set). The ring alone cannot
  distinguish a permanent gap from a sequence that has not arrived
  yet, so the gap ranges are not derivable from the segments and
  must be stored alongside them (and updated whenever an ack first reports a new
  gap, before that ack is sent). On restart the shell reloads the
  segments into a `Ring` and calls `Aggregator::restore`, which
  derives the high-water mark (newest stored sequence or last gap
  end, whichever is higher) and refuses contradictory state — a gap
  claiming a stored sequence, overlapping/out-of-order gaps, or a
  sequence at or below the high-water mark that is neither stored
  nor inside a permanent gap (a lost segment file or gap range;
  holes below the oldest stored segment are retention and stay
  allowed) — as a typed error instead of resuming from it.
- Backpressure: if the aggregator is down, the agent keeps writing
  its node ring and shipping falls behind. When node retention drops
  un-acked records, those logs are lost — drop-oldest, stated
  explicitly — and the gap is reported on reconnect as above. The
  agent never blocks container output on shipping. Hypothesis: node
  ring sizing (child issue) makes loss rare in practice; verify with
  a partition test measuring time-to-loss at a stated write rate.

## Aggregation and sparse index

The aggregator stores per-stream rings (same `Ring` core, larger caps)
and one sparse index entry per segment (`src/index.rs`): pod,
container, the Pod's labels at segment seal time, base_seq, record
count, bytes, and min/max record timestamps. No per-record index, no
full-text index.

A query is: optional exact Pod, a label subset (entry must carry every
pair), and an inclusive time window. It returns segments whose time
range overlaps the window; the caller scans those segments and filters
records exactly (timestamp, stream, substring if the client asked).
What a query cannot ask: anything about payload content without
scanning, and anything finer than segment granularity without scanning.
That is the PLAN.md trade, kept.

Labels are snapshotted per segment, so relabelling a Pod does not
rewrite history: old segments answer to old labels. Recorded here as
intended semantics, to be confirmed in the aggregator child issue.

Retention at this tier mirrors the node tier (size + age over sealed
segments), and dropping a segment drops its index entry with it.

## `logs -f` follow semantics

A cursor is the next sequence number to read for one stream, carried
as `v1:<seq>` (`Cursor` in `src/ring.rs`). The API route streams
records from the cursor and emits the advanced cursor with each batch.

- Reconnect with the last cursor resumes exactly after the last
  record the client received: no gaps, no duplicates, as long as the
  cursor is within retention.
- If retention dropped the cursor's records, the read fails with
  `CursorExpired { oldest_available }`. The client surfaces "logs
  before seq N are gone" and may restart from `oldest_available` —
  an explicit jump the user sees, never a silent one.
- A cursor ahead of the newest record returns an empty batch and the
  same cursor (the follower waits); it is not an error.
- Corrupt records inside the range are skipped, reported in the
  batch, and visible as missing sequence numbers.

## Out of scope

Full-text search/indexing; log-based alerting; multi-cluster
federation; converting pre-v1 agent segments.

## Child issues

Proposed, in order. Cross-repo children are for the planner to file in
their repos; each needs its own Goal/Prompt/Depends on/Acceptance
criteria/Out of scope when filed.

1. **fleetr-agent**: write v1 records (timestamp, stream, identity)
   via `fleetr-logs` encoding; keep rotation/retention/torn-tail
   behaviour; persist `acked_seq` per stream; segregate or delete the
   pre-v1 segment directories at the writer switch (fresh v1
   directory) so no v1 reader ever opens pre-v1 segments (see
   Migration above). Depends on: this issue.
2. ~~**fleetr-logs**: shipper/aggregator protocol core~~ — done
   (fleetr-logs#3, `src/ship.rs` plus the `Ring` ingest API).
3. **fleetr** (integration): aggregator process wiring — mTLS
   listener, per-stream rings on disk, index maintenance, size+age
   retention config. Depends on: 2. **Next step** for the shipping
   path: wire the `src/ship.rs` state machines to transport here.
4. **fleetr-api**: log query/follow route over the aggregator
   (label+time query, cursor streaming, `CursorExpired` mapping).
   Depends on: 3.
5. **fleetr-ctl**: `ctl logs` / `ctl logs -f` client with cursor
   persistence across reconnects and the expired-cursor message.
   Depends on: 4.
6. **fleetr** (integration): end-to-end verification — rotation under
   load, shipper reconnect after partition (gap reported, no
   duplicates), follow reconnect without gaps/duplicates. Depends
   on: 1, 5.
