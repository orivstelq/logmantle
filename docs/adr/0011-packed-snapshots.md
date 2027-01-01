# 0011. Reuse immutable ranges of the applied image

Status pending diagnostic comparison. This option is for fresh development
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
