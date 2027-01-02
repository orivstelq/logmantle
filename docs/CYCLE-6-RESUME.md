# Resuming the hosted campaign

Read the live head and tree for release/v2.0.0 and PR 3. Review Actions
runs and attempts before resuming. Confirm public standard runner pricing,
available labels, job limits, permissions and zero-cost retention. Use
only the existing guarded workflows. Do not run the project on a personal
machine. Preserve earlier evidence before any new attempt.

On standard hosted jobs use these commands from the exact checkout.

```sh
python3 -B scripts/test_cycle6.py -v
python3 -B scripts/plan6.py
python3 -B scripts/run6.py check
```

The check shard is unscored. For a reviewed material change, use a normal
push with [check6] to exercise retrieval or [cycle6] [native] [reuse6] for
the entire matrix. The workflow supplies the expected system and shard,
the read-only replay credential and storage supervision. Never supply a
pass flag. Match the run attempt, hashes and planned IDs in both native
replay reports. Keep raw evidence and a durable external index keyed by
the tested source. Recheck real PR policies and check runs before merge.
The isolated evidence step stages only unreferenced, read-back Git
blobs. Review the BLOB6 inventory, then commit the verified parts and
index separately from the tested source. Within a shard concatenate
parts in numeric order and decompress gzip. The first JSON line gives
the environment. Each subsequent JSON header gives label, exit, SHA-256
and the exact byte count to read before the next header. Revalidate
digests and set equality with scripts/plan6.py.

The standalone reader scripts/inspect6.py accepts the index path in a
guarded native job. Supply Actions read access on that job only. For
the incomplete first set, scripts/first6.py verifies the recorded
files and preserves the six explicit gaps. Neither invocation grants
release credit. Check that the evidence commit is reachable from
evidence/cycle-6 before relying on it.

Do not advance a failed or partial set. Rebuild after a changed tree.

The evidence/cycle-6 branch checks the retained inventories on a new
standard hosted machine via scripts/evidence_readback.py. Its READBACK6
lines report run, part count, compressed bytes and trial count. This
branch and all prior commits stay outside the release tree. The protocol
and verifier hashes in each new shard belong to that shard's original
source. Run the integrity reader against the stored index, then review
the independent native replay and disposition before any promotion.
A diagnostic study triggered with [round6] is separate from a full push.

For each complete comparison cell, read the SERIES6 groups keyed by
driver, study, arm and zero-based fresh store position. Each rate or
latency statistic is [median, inclusive IQR] across the five rotated
rounds at that position (two observations for A/A). The ms, first and
last arrays report p50, p95, p99 and maximum, in that order. The separate
maximum is the slowest observed call in that group. Use the ROW6 records
and original payloads for individual trials. Do not join positions into
a longer timeline. Incomplete cells have no aggregate. This adds reporting
to the verifier without changing trial boundaries or thresholds.

## Checkpoint after the fourth inventory

The fourth source, CI, evidence commit and independent replay IDs are
in docs/benchmarks/v2/cycle-6-index.json. Run 53269228045, job
164965729849, independently retrieved the four inventories including
all incomplete records. Focused retrieval 53269426199 and PR checks
53269431778 tested 732f56b. Use the next full push's own ENV6 identity
as the candidate. Verify both native replays, evidence staging,
disposition, independent durable readback, the five PR checks and
tree equivalence. Do not carry over a pass from 732f56b or any
historical scored tree. Keep PR 3 draft on any incomplete result.
