# 0011. Reuse immutable ranges of the applied image

Cycle 5 update. The candidate now creates LMM5 by default. Existing
LMM2 groups keep their inline format. Explicit format conflicts still
stop startup. [Storage formats](../V2-ENGINE.md#storage-formats) governs
the candidate. The results below predate that default change.

Status experimental. The initial design and results below are historical. This option is for fresh development
groups. The default stays inline. Never enable it on an existing directory.

The 32 MiB inline run wrote 310,112,345 snapshot bytes, 90,024,425 WAL
bytes and 498,156 manifest bytes on the highest-write voter for 83,886,080
new payload bytes. At 2.5 times payload, the remaining allowance for
snapshots and any other new writes is 119,192,619 bytes. Retaining a
replication suffix alone cannot meet this budget.

The experiment uses `packed_snapshots = true` in the runtime table on
every fresh voter. LMM3 stores the digest of an LMP1 descriptor at the
published snapshot generation. The descriptor binds generation, applied
index, term, full image length and digest and ordered part references.
LMS2 still covers the cluster, membership, retention, event order,
receipts and checkpoints. New event ranges follow absolute offsets in
groups of 64. Verify each matching part before reusing its generation.
Repeated payloads at different offsets are distinct. An unsealed WAL
tail never serves as an immutable event range.

    write and sync new parts -> write and sync descriptor and suffix
    -> sync names -> sync staged manifest -> rename -> sync directory
    -> expose new generation -> remove unreachable files -> sync directory

The store lock pins the entire namespace through a read. A completed
read owns its image. The exclusive writer waits for all active reads.
On any publication error stop the voter. On restart check the selected
descriptor, exact part sizes, digests and whole image before sealing
the directory and collecting unreachable generations. The bounded
directory scan allows two generations of 515 parts and 512 WAL
segments each, plus descriptors and manifest files. Inline limits stay
unchanged. All accepted part and descriptor writes charge Snapshot.
Shared parts never count toward reclaimed bytes until unlinked.

| Input | Reader | Result |
| --- | --- | --- |
| LMM1 | v2 voter | Offline migration required |
| LMM2 | Inline voter | Existing behavior |
| LMM3 | Packed voter | Validate descriptor and ranges |
| LMM2 or LMM3 | Other storage mode | Refuse to open |
| LMS2 | Both wire paths | Existing portable image and validation |

Packed writes introduce an extra copy of newly retained bytes beyond
the WAL. Direct sealed WAL reuse could avoid that cost but needs an
index of validated record boundaries and bounds on sparse ranges.
Measure both before selecting a release format. This experiment still
materializes the portable image in memory and retains the 32 MiB limit.
It does not qualify larger windows, streaming restore or memory usage.

## First hosted comparison

[Linux job 164462364351](https://github.com/orivstelq/logmantle/actions/runs/53110255335/job/164462364351)
ran the two formats on the same VM at f801a6a. All six trials completed
5,120 appends of 16 KiB, 64 workers, cap 64. No voter installed an image.
The job failed the memory target. The numbers are diagnostic.

| MiB retained | Inline max writes | Packed max writes | Inline peak MiB | Packed peak MiB |
| --- | ---: | ---: | ---: | ---: |
| 8 | 2.179 | 2.175 | 305.71 | 303.16 |
| 16 | 3.345 | 2.280 | 431.59 | 431.89 |
| 32 | 4.806 | 2.300 | 723.90 | 708.08 |

At 32 MiB the highest-write inline voter accepted 89,234,803 WAL bytes,
313,671,145 image bytes and 263,816 manifest bytes. The highest-write
packed voter accepted 91,636,779 WAL bytes, 100,728,004 image bytes
and 542,824 manifest bytes. This comparison excludes device-level writes.

The next experiment drops published strings from the stream and keeps
an index of exact ranges. A single verified part is cached per voter.
The Raft view stores metadata. A selected outbound snapshot resolves
to owned bytes in the Ready handler after persistence. Fetch, backup
and compaction copy from the pinned current generation. A range failure
stops the voter. The portable image still allocates during capture and
transfer. These measurements predate the range cache.

## Streaming publication and transfer

At 7e5a0c4 the owner emitted the existing LMS2 bytes one range at a
time. A lagging voter installed five snapshots and compacted locally
only six times. At b382508 a follower's match index was 153 entries
behind at publication. That observation did not coincide with a send.
The previous 2 MiB suffix fit fewer than 128 entries at 16 KiB. For
packed storage with a trigger of at least 512, retain at most half a
trigger, 256 entries and 4 MiB including spare payload capacity. Never
wait for a lagging follower to release a log prefix.

[The hosted comparison at bc1dbd7](https://github.com/orivstelq/logmantle/actions/runs/53111558094/job/164466444883)
observed the following three pairs on one Linux VM. Each side ran
5,120 appends of 16 KiB at 32 MiB retention. The inline controls missed
the targets. These are pre-transfer diagnostics.

| Pair | Inline MiB | Packed MiB | Inline max writes | Packed max writes |
| --- | ---: | ---: | ---: | ---: |
| 1 | 762.55 | 221.94 | 5.174 | 2.255 |
| 2 | 756.05 | 229.67 | 5.192 | 2.266 |
| 3 | 771.63 | 223.79 | 5.190 | 2.268 |

The next change pins parts only when a transfer worker opens the exact
published index and term. A stale queue entry cannot open a new cut.
Pin at most three readers and 48 MiB of distinct parts. Each reader
owns at most one part buffer. Send 128 KiB messages under the existing
deadline. Only the final release can retire an unreferenced part. The
directory scan includes interrupted generations and pinned parts.
Missing or corrupt storage stops the affected voter.

The receiving side still reconstructs an LMS2 image in this revision.
The portable contract and 32 MiB application ceiling are unchanged.
An LMM3 offline backup uses the same verified committed application
image as LMM2. Restore writes fresh inline directories. Never switch
the packed option on an existing voter.

## Current implementation

The range index, streaming encoder and reader leases are implemented.
A replicated snapshot and an in-memory replication suffix have separate
lower bounds. Losing the optional suffix at restart requires ordinary
snapshot catch-up. A reader pins the selected generation through close.
Publication can reuse a part across cuts. Cleanup waits until the part
is unreachable from both the active descriptor and all readers. Count
unlink and allocated blocks separately from proven physical reclamation.

Fresh packed and extended manifests use canonical unsigned varints
(LMM5 and LMM6). Reopening older packed formats preserves their encoding.
The extended path uses LMS3, a bounded staging file and an authenticated
chunk stream. Raft selection and durable publication still precede
installation. Charge staging and local part writes separately even for a
single logical install. See the [format matrix](../V2-ENGINE.md#opting-into-packed-development-storage).

[Run 53114978351](https://github.com/orivstelq/logmantle/actions/runs/53114978351)
at 029a734 used three fresh voters. The 32 MiB cases each committed
5,120 events of 16 KiB. The extended runs each wrote four windows,
then forced follower rejoin, restarted and checked cold reads, backup
and restore. The last column includes rejoin and restart writes on
each voter divided by the corresponding committed payload. The earlier
columns end before the deliberate outage.

| Retention | Peak aggregate MiB | Worst voter | With rejoin |
| --- | ---: | ---: | ---: |
| 32 MiB inline | 831.84, 825.57, 826.54 | 5.171, 5.184, 5.181 | separate test |
| 32 MiB packed | 218.89, 229.60, 221.40 | 2.263, 2.257, 2.254 | separate test |
| 64 MiB extended | 229, 237 | 2.213, 2.216 | 2.375, 2.375 |
| 128 MiB extended | 235, 234 | 2.200, 2.212 | 2.405, 2.400 |

Earlier [128 MiB trials](https://github.com/orivstelq/logmantle/actions/runs/53113332816/job/164471940263)
saw 31 installs on one voter and 9.419 times the payload in writes.
A 200 ms admission pause still allowed 15 installs. Extended admission
now pauses when match lag reaches 128 entries and rearms at 64. The
four new intervals had no spontaneous installs. Each exercised a
deliberate one after the measured interval. These Linux measurements
do not certify other machines, file systems or a final release.
