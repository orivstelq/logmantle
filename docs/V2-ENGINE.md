# Version 2 engine contract

This document describes the v2.0.0 storage and wire contracts. Keep the three original
voters together on a single version. Rolling the engine across the format
boundary is unsupported. The public v1 append, fetch and checkpoint method
names and field numbers remain stable.

## Operation and limits

Fresh voters initialize as LMM5. With no packed setting, startup follows
the verified nonextended v2 manifest. Explicit mode conflicts, v1 startup
and implicit extended startup fail. Opening an existing group never
converts it to another mode. Omitted tick intervals select 60 ms.
Set `tick_ms = 100` on every voter to retain the earlier cadence.
The heartbeat and election settings remain one and ten ticks. Allow
for randomized elections and scheduling or persistence delays. A
600 ms minimum election interval is not an upper bound on recovery.
One owner drives synchronous RawNode with quorum checking, pre-vote and
safe ReadIndex. Each Ready MUST persist entries, vote, term, commit and any
incoming image before sending dependent messages. Application follows the
durable commit, in order. Only then may eligible tickets complete. The owner
advances a successfully processed Ready exactly once. A failed durability
step fences that voter. Reopen the existing store after addressing the error.

Use the existing strict TOML runtime settings. These optional settings
illustrate an explicit batch limit, an earlier snapshot and a privileged
certificate principal. Change the principal to match your own credentials.

```toml
[runtime]
append_batch_size = 8
snapshot_entries = 2048
operator_principal = "maintenance"
```

| Setting | Default | Meaning |
| --- | --- | --- |
| append_batch_size | 8 | Integer 1 through 64. Only requests already queued on the owner turn qualify. A read or checkpoint drains preceding appends. Encoded command budgets split groups at 256 KiB. |
| snapshot_entries | 0 | Zero selects 4,096. Explicit thresholds from 1 through 16,384 count applied entries since the last snapshot. The owner can also trigger at 8 MiB of WAL or 384 files. |
| operator_principal | empty | Empty disables online export and policy changes. Configure one exact stream certificate principal identically on all voters. |

Every append has its own deadline, log entry, request ID and outcome.
When multiple appends are queued, one local Raft proposal carries the
accepted prefix as distinct entries. When two or more live requests
overlap an uncommitted proposal, the leader may defer a partial inbox
until the next quorum response, a full queue or a deadline. The same
term and last index never renew the deadline. Its budget is one sixteenth
of a tick capped at 4 ms, or 3.75 ms at the default tick. This budget
limits intentional waiting. It cannot limit OS scheduling, a synchronous
write, compaction or the separate extended-window lag guard. The first
request, a lone producer and serial mode have no grouping wait. Ticks,
transport, shutdown and cancellation continue during the interval.
No extra request buffer is allocated. On admission the owner snapshots
the available prefix once and checks each original context.
It drains Ready before crossing a control or byte boundary. A cancellation
cannot withdraw a replicated entry. The owner may consume a term-local
request number on a rejected proposal. This prevents reuse and does not
reserve a pending slot. Storage reserves, the 128-operation ceiling,
independent producer and checkpoint limits of 1,024 each, and message size
checks still apply.

## Receipt reconciliation

Keep the same certificate principal, producer, sequence and original binary
payload after an ambiguous outcome. Use the normal stream connection flags
with `logmantle receipt <producer> <sequence> <file|->`, or call
`Client.LookupReceipt(ctx, producer, sequence, payload)`. This read cannot
append an event. A leader needs a durable current-term commitment and a
fresh ReadIndex barrier. The lookup uses the state at application through
that barrier. A full mutation log can still serve it.

| SDK result | Interpretation |
| --- | --- |
| Receipt | The latest committed sequence matches. Offset is the original event offset. |
| RetryConflict | The latest sequence matches but the payload length or SHA-256 differs. Equality is digest-based, with finite collision risk. |
| ReceiptUnknown | No matching committed sequence was observed. The initial request could still commit. Keep its identity. |
| ReceiptExpired | A higher sequence already committed. Only the latest receipt is retained. |
| NotLeader, QuorumUnavailable, Unavailable, ResourceExhausted | No reliable reconciliation. Retry the lookup with a deadline against a current leader. |

The producer table never recycles identities. Sequence one begins an unused
identity. Thereafter accept only the next sequence or an identical retry of
the latest one. Payload removal leaves its receipt intact. A duplicate
Append can still be rejected at capacity. No SDK operation automatically
retries a mutation. Dedupe does not make external consumer effects atomic.

## Retention

No expiration is enabled by default. To authorize deletion use the privileged
stream credentials and `logmantle set-retention 10000 16777216`, or
`Client.SetRetention(ctx, 10000, 16777216)`. This replaces both limits in
a committed command. A zero disables that dimension. The maximum count
is 32,768 and the maximum payload sum is 33,554,432 bytes. With expiration
disabled the stream stops accepting additional events at either hard
ceiling. Set both dimensions for continuous service with variable and
empty payloads. Checkpoints and policy changes consume WAL capacity.

On a policy change or accepted append, discard oldest events until both
enabled limits hold. No wall clock participates. An oversized individual
event can expire immediately while still allocating an offset and receipt.
Increasing limits cannot recover expired events. An ambiguous policy
change may have applied. Coordinate a single operator before resubmission.

HighWater is the highest assigned offset, initially zero. FirstReadableOffset
is one plus the number expired. The empty interval starts at HighWater+1.
Fetch accepts the tail, rejects greater offsets, and reports OffsetExpired
with both boundaries for an expired cursor. A page returns NextOffset as
the first offset after that page. Checkpoint c means processed through c.
Lag is HighWater minus c. If c+1 precedes the readable interval, the
missing count is FirstReadableOffset minus c minus one. Operators must
choose recovery or a deliberate skip. The service never advances c on
expiration. Old clients can treat an expiration as an out-of-range failure
but lack the new typed detail.

## Storage and crash boundaries

All multi-byte integers use big endian. LMM2 version 2 retains the v1
120-byte manifest prefix layout except for magic and version. At bytes
120, 128 and 136 it adds the compacted index, anchor term and snapshot
generation as uint64 values, followed by the 32-byte file SHA-256 at 144.
Zeroed fields mean no snapshot. Starting at 176 are the existing ordered
32-byte segment references. The final CRC32C covers all preceding bytes.
Segments reuse versioned LMR1 frame headers. The first frame starts at
byte zero. The manifest supplies the file identity and exact published
extent. A v2 suffix is limited to 32 MiB, 512 segments and 32,768 entries,
independently of the lifetime index. The lifetime Raft index ceiling is
2^62 minus one. The default v2 segment cap is 1 MiB. There is no preallocation.
The in-memory position index is rebuilt from verified frames on open.

| Transition | Before publication | Recovery |
| --- | --- | --- |
| Active append | Check extent, append complete bounded CRC frames and sync the file. | Ignore and truncate any active excess, including complete unpublished records. Reject missing or short extents, corrupt published records or sealed excess. |
| Rotate or replace suffix | Preserve committed records. Copy a partial overlapping segment into a fresh generation. Sync new files and their names. | Previous references remain intact until publication. Never truncate a conflicting published suffix in place. |
| HardState or reference change | Sync manifest.tmp, rename onto manifest.lm, sync the voter directory. | Select the visible valid manifest. Stabilize that directory before collection. Never infer commit from WAL bytes or bypass a commit-only sync. |
| Create or install snapshot | Write a new image and any reconstructed suffix, sync each, sync directory, publish one manifest including HardState. | Old or complete new state. A stale image cannot override local commitment. Invalid checksums or missing selected images stop recovery. |
| Collect | After durable publication, remove obsolete names under exclusive storage ownership and sync directory. | Interrupted deletion leaves bounded unreferenced debris. Readers hold the store lock or immutable memory. |
| Export or restore | Write to fresh staging paths, sync and verify each output. Publish without replacement and sync the parent. | A failed final sync leaves visibility and durability uncertain. Inspect the destination before retrying. Staging directories are never live voters. |

LMS2 images start with four ASCII magic bytes. Every count, length and
number that follows uses uint64. A string consists of length and raw bytes.
The fields are cluster string, applied index and term, voters 1, 2, 3, high
water, first readable offset, count limit and byte limit. The interval
determines the event count. Each event stores Raft index and payload string.
Then come a producer count and entries containing principal and ID strings,
sequence, offset, size and 32 digest bytes. A checkpoint count precedes
principal, group and offset tuples. Both tables sort by principal then ID.
A trailing SHA-256 covers all preceding bytes. Decoding bounds the input at
34 MiB and checks identifiers, counters, ordering of events, retained
receipts and application limits. The manifest also hashes the entire image.

Snapshot creation runs synchronously at a fully applied durable commit.
Only the bounded live set is copied. A full image can delay the owner.
The disk budget must accommodate two image generations and two WAL
generations during replacement, up to 132 MiB of file data plus manifests,
filesystem allocation and separate backups. The image replaces the prefix
through its anchor. MemoryStorage retains the anchor term and all later
entries. Recovery applies only the committed suffix. No extra committed
tail is kept. There are no independently authoritative event segments.
Expired bytes can remain until compaction, in backups and in freed blocks.

## Transfer and operator signals

A lagging voter keeps its original durable identity. If the leader cannot
supply the missing prefix it sends a snapshot over peer mTLS. The first
chunk binds cluster, sender, destination, leader term, index, anchor term,
total length and digest. Subsequent chunks carry exact increasing offsets.
Frames contain at most 128 KiB of data. A receiver stages one image in
memory with a bounded deadline. A sender uses a separate worker per peer
and a 15-second timeout. A broken stream discards partial memory. Failure
during publication stops the voter. Success follows owner processing and
durable commitment. ReportSnapshot resumes probing for the matching term
and pending index. Raft append responses establish replicated progress.

| Endpoint | Meaning |
| --- | --- |
| /healthz | Process serving and owner not stopped. |
| /ownerz | Owner published within three seconds. Long I/O can make this probe fail. |
| /read-readyz | Leader completed a fresh quorum read and applied its barrier. |
| /readyz | Existing read probe plus conservative capacity for a maximum mutation. No capacity guarantee for a particular identity. |
| /status | Atomic leader, follower progress, mutation capacity, retained boundaries and bytes, WAL counters, snapshot index and installation state. |
| /metrics | Storage pressure, sync latency, event boundaries, admission, peer queues and Raft gauges. |

Startup validates and replays storage before serving. A recovering voter
has no live operator listener until startup completes. Installation while
serving sets Installing. A probe is an instantaneous observation.

## Storage formats

All formats require the three voters to use the same build and matching
storage settings. For a change of format, restore into new
directories. A packed group keeps the same 32 MiB WAL limit per voter,
32,768 entry ceiling, 64 KiB payload ceiling and quorum durability rules.

| Runtime settings | Manifest on fresh data | Portable application image | Retained payload ceiling |
| --- | --- | --- | --- |
| `packed_snapshots = false` | LMM2 | LMS2 | 32 MiB |
| Omitted or `packed_snapshots = true` | LMM5 | LMS2 | 32 MiB |
| Both `packed_snapshots = true` and `extended_window = true` | LMM6 | LMS3 | 128 MiB |

LMM3 and LMM4 remain readable with their original packed and extended
settings respectively. The checksummed manifest selects a descriptor.
It authenticates the ordering and contents of immutable parts against
the recorded digest. A local index locates events by absolute offset.
Never copy individual parts into another group. Missing parts or a
digest mismatch require investigation before the voter can serve.

Retention still requires a replicated policy. At 16 KiB, 4,096 and
8,192 live events occupy 64 and 128 MiB respectively. Retaining 131,072
one KiB events is unsupported. Allow for partially written generations,
outstanding readers, transfer staging and backup separately. The 130 MiB
extended image limit includes metadata. It is not a disk space budget.
Watch follower lag, admission waits, pinned bytes and snapshot failures
during transfers. The extended leader can pause new admissions for up to
750 ms per lag episode. Processing of ticks and peer traffic continues.

Standalone extended voters use a 52 MiB Go runtime memory target per
process when no explicit GOMEMLIMIT is set. This leaves room for memory
outside the managed heap and delays in page reclamation. It can increase
collection work. Check Diagnostics.MemoryTarget in bytes and synchronized
resident memory separately. Zero means the runtime target is unlimited.
Set GOMEMLIMIT=off explicitly to retain the previous unlimited behavior.
The target does not cap RSS, shrink retention or change on-disk limits.
Regular 32 MiB voters and embedded hosts keep their existing runtime policy.

## Backup, upgrade and rollback

1. For v1, fence writers and stop all original voters at a common fully
   committed log. Keep the entire original group. Run
   `logmantle storage backup IMAGE DIR1 DIR2 DIR3`. Refuse missing voters,
   divergent logs, incomplete tails and uncommitted suffixes. An existing
   trusted LMS1 image can be used directly.
2. Record the returned SHA-256 separately. Run
   `logmantle storage migrate IMAGE --dry-run` and compare the source,
   commit, high water and digest to the intended point. Then run
   `logmantle storage migrate IMAGE NEWROOT --cluster NEWID --sha256 DIGEST`.
   Migration imports all events. No retention policy is enabled.
3. For a live v2 backup use the operator stream credentials and
   `logmantle storage online-backup IMAGE --timeout 30s` against the leader.
   The image represents a single applied point following a read barrier.
   Later writes are outside this recovery point. Stopped v2 voters can
   also export when their complete images and overlapping WALs agree.
4. Run `logmantle storage verify-backup IMAGE`. For disaster recovery use
   `logmantle storage restore IMAGE NEWROOT --cluster NEWID --sha256 DIGEST`.
   For LMS2, the default `--format auto` creates inline voters. Append
   `--format packed` to create packed voters, or `--format extended`
   to create extended voters. For LMS3 use auto or extended. No downgrade
   is provided. Set the matching runtime flags before the first start.
   Each restore requires a new ID different from the source, an unused
   destination and new trust roots. The operator MUST ensure global
   uniqueness and fence all competing groups and writers. A checksum
   cannot establish freshness or exclusive ownership.
5. Point new configurations at NEWROOT/node-1 through node-3 and provision
   fresh peer and stream credentials with the intended principal names.
   Start the voters, verify status, receipt lookups, checkpoints and the
   retained range. Before cutover, rollback means stop the new group and
   resume the preserved originals. After accepting new writes or changing
   retained state, reverting can lose data and requires reconciliation.

A missing voter disk cannot be recreated with its old ID. Restore the
whole group to a different identity from a trusted image when the original
state is permanently lost. No membership replacement or cross-group
automatic fencing protocol exists.
