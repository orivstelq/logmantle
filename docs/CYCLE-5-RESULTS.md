# Cycle 5 engineering results before the version freeze

Each row describes an earlier hosted diagnostic. Do not carry a pass
across builds, processors or runners. Source and tree are recorded in
the job logs. [Protocol](CYCLE-5-PROTOCOL.md) and [resume procedure](CYCLE-5-RESUME.md).

| Trial | Change and measurement | Disposition |
| --- | --- | --- |
| [4b75964](https://github.com/orivstelq/logmantle/actions/runs/53125303914/job/164509494320) | Pinned engine. The original 16 KiB pairs exhausted the budget at 261 warm + 1,659 measured and 299 warm + 1,621 measured. Only 12.39 and 2.46 seconds elapsed. | Both incomplete. Both 512-call supplements completed. |
| [4b75964 calibration](https://github.com/orivstelq/logmantle/actions/runs/53125303914/job/164509494320) | Without RPC work, timers missed 603 of 10,000 deadlines. At 400/s under load all 37 misses involved an occupied worker. At 1,000/s, 4,008 workers were busy at their slot deadline and 252 missed after wakeup. | The generator and service path both contributed. |
| [cf24716](https://github.com/orivstelq/logmantle/actions/runs/53125933862/job/164511458166) | Cooperative yielding in the final 400 microseconds at 1,000/s. Zero service missed no slots. Under load, 16 misses at 400/s and 2,248 at 1,000/s. | Cross-host comparison. Owner preference changed too. |
| [cfe8eef windows](https://github.com/orivstelq/logmantle/actions/runs/53126488057/job/164513141395) | Three 32 MiB pairs. Inline peaked at 829.22 MiB and 4.817 times payload. Omitted settings selected LMM5 and a 50 ms tick. Peaked at 227.42 MiB and 2.221 times payload. | All three packed trials had 11 publications and at least 91 removals per voter. Legacy inline controls failed. |
| [cfe8eef extended](https://github.com/orivstelq/logmantle/actions/runs/53126488057/job/164513141529) | Two full runs each at 64 and 128 MiB. Maximum foreground RSS 238.19 MiB. Worst combined ratio below 2.402. No expiry across 205 pauses. | Prior lag expiry remains unresolved. Device-level release cannot be inferred from these counts. |

At [0859ced](https://github.com/orivstelq/logmantle/actions/runs/53125589566)
the capacity fixture tried to reopen a packed group as inline. The fix
opens the actual v2 format. The receipt checks and limits are unchanged.
A [Linux startup failure](https://github.com/orivstelq/logmantle/actions/runs/53125939468/job/164511475050)
reported a stream address in use. The test now holds each voter's
listeners until launch. A release-to-bind interval remains. The
[macOS ambiguous checkpoint](https://github.com/orivstelq/logmantle/actions/runs/53125310044/job/164509513074)
preceded deliberate partition. Its root cause and the earlier restart
timeout remain open. Repetitions check recurrence only.

## Owner scheduling

[Four alternating pairs per rate](https://github.com/orivstelq/logmantle/actions/runs/53126488057/job/164513141145)
compared a regular owner select with at most one preferred peer packet
before returning to the regular select. The owner still drains each
Ready separately. Only enabled batching can prefer a packet. The group
bound, queue sizes, durable sync and response path remain unchanged.

| Slots/s | Ordinary misses | Preferred misses | Ordinary p95 ms | Preferred p95 ms |
| --- | --- | --- | --- | --- |
| 400 | 33, 56, 44, 41 | 73, 40, 47, 43 | 32.1, 33.9, 34.5, 31.9 | 25.9, 26.1, 24.6, 24.2 |
| 1,000 | 4,158, 4,143, 4,322, 4,219 | 3,222, 3,000, 3,166, 2,970 | 26.1, 25.4, 28.1, 25.6 | 23.0, 21.9, 22.8, 21.6 |

Retain the bounded preference for lower p95 in every pair and lower
misses at 1,000/s. Median misses at 400/s increased from 42.5 to 44.
The worst 400/s repetition also grew the peak queue to 15. Do not claim
zero misses. In the subsequent five-rate series, 40 of 40 missed slots at
400/s and 3,170 of 3,194 at 1,000/s were already overdue when the owner
worker became available. The other 24 missed after wakeup. The isolated
calibration missed none.

The public schema withheld all four phase-zero records containing
ambiguous RPC details. Keep those earlier records incomplete. The next
driver records only the classification, numeric status and digest of
a probe error, preserving the independent receipt and retry proof.

## Release-build investigation

On [053e7b4](https://github.com/orivstelq/logmantle/actions/runs/53127507648)
the first packed 32 MiB trial failed with 1,120 successes in 1,184 attempts.
A separate diagnostic, the first 64 MiB soft heap run, failed with 1,898
successes in 1,962 attempts and a 1,013 ms maximum tick delay. Both raw
objects were withheld by the public filter. The summary records cannot
establish the outcome of each mutation. Do not infer either loss or safety
from these two intervals.

[876ac05](https://github.com/orivstelq/logmantle/actions/runs/53128033835)
kept the identical voter digest and recorded status, per-voter receipt
lookup results and failure classifications separately from the timed
operation. The three tick settings each ran six times in rotated order
at 32 MiB. All 18 completed. All reported term two throughout the sampled
boundaries. Peak tick delay was 453.79 ms at the default 50 ms, 309.15 ms
at 60 ms and 443.17 ms at 100 ms. Eight paired memory-pressure controls
also completed. No recurrence was observed. These observations do not
identify the earlier cause or justify choosing an interval by peak alone.

The [focused scheduled trial](https://github.com/orivstelq/logmantle/actions/runs/53127507648/job/164516343621)
recorded one issued 1,000/s slot whose measured start crossed the end of
its window during preparation. Preserve it as issued in that trial.
The next driver checks again at the RPC boundary. Account for worker,
wakeup and preparation misses separately, without sending a late request
or incrementing the producer sequence for an unissued slot.

## Default interval and shared storage stalls

The [corrected driver](https://github.com/orivstelq/logmantle/actions/runs/53128684911/job/164520018644)
recorded no misses at 400/s on that host. At 1,000/s it charged 720
busy workers, 10 late wakeups and two preparation misses. No request
started beyond its slot boundary. The result is diagnostic only.

In the [128 MiB failure](https://github.com/orivstelq/logmantle/actions/runs/53128684911/job/164520018530)
the former leader reported no leader in term two after 10,615 receipts.
The two followers reported owner ages above one second. This is consistent
with a quorum check during stalled processing. The deterministic test
holds both followers back for two checks and requires all 64 pending
tickets to return unknown. It cannot identify the original stall source.
The [16 MiB case](https://github.com/orivstelq/logmantle/actions/runs/53129705498/job/164523199862)
recorded a transition to term three, 4,470 successes and 64 unknowns.
Receipt reads on the old term did not resolve them. Keep both cases open.

The [paired storage experiment](https://github.com/orivstelq/logmantle/actions/runs/53129415847/job/164522274741)
removed a redundant reread and digest pass only for exact bytes verified
under the current exclusive lock. A previously cached range cannot
qualify. Three completed optimized runs took 43.41 to 45.26 seconds
versus 57.67 to 61.62 seconds in four controls. One optimized run stopped
after 18,496 successes with a term change. Keep the full failure and
the incomplete log audit visible. These descriptive summaries do not
establish an eligible speedup. The implementation retains every sync
and generation boundary. Fresh read, changed bytes and damaged parts
are exercised in TestPackedReuseRequiresFreshRead.

These observations motivate testing an intermediate 60 ms setting.
Keep ten election ticks and one heartbeat tick. A 600 ms minimum leaves
100 ms more headroom than the 50 ms control. A long enough stall must
still cost leadership. Test all three settings across identical kill
phases. Use each permutation in turn. Do not credit a fast failover
if any receipt proof fails. Keep this setting provisional through the
complete reference, stability and regression checks.

## Early soak failure and stale receipt target

The [60 ms soak](https://github.com/orivstelq/logmantle/actions/runs/53131052572/job/164527433040)
stopped at 3.341 s after 162 warm writes, 17 measured confirmations
and one unknown (worker 0, sequence 18). The old leader had last index
185 and applied index 184. It agreed with one peer in term two while
another voter had reached term three. All three receipt lookups returned
code 9. The outcome remains unknown. The largest tick delays of 1.32 to
1.38 s were already visible before measurement. The slowest sync bucket
increased on all three voters, with no precise timing inside the bucket.

The driver previously copied the effective packed setting only after
successful convergence. Early return therefore produced a secondary
format error despite packed status on all three voters. Capture the
warm status and check every soak observation. Reject any incomplete
work before interpreting the format. During post-failure reconciliation
wait for a leader with a drained log in the highest visible term.
Keep the deadline and the quorum receipt requirement. No timed mutation
is retried and a later receipt cannot turn the run into a success.

The next candidate records the duration and completion time of the
last sync above 25 ms. Compare with the previous sample and election
timestamps to distinguish old stalls from current ones. This bounded
observation can miss intervening calls. It cannot attribute delay to
a device. Preserve the 60 ms provisional setting, the full hour and
all original comparison controls for this revision.

The [focused correction](https://github.com/orivstelq/logmantle/actions/runs/53131624722/job/164529221933)
completed every 5,120-write interval. The three packed 32 MiB intervals
peaked at 221.54 MiB and at most 2.300 writes per logical byte. All five
inline controls failed the memory threshold. Their original failure status
remains binding for interpreting those results. The preceding
[extended study](https://github.com/orivstelq/logmantle/actions/runs/53131052572/job/164527433051)
completed all four intervals with two disjoint advances apiece. These
jobs do not cover the uninterrupted hour.

The [first complete archive retrieval for the read experiment](https://github.com/orivstelq/logmantle/actions/runs/53131052572/job/164527838919)
verified all eight raw members after removing log transport markers
before decoding. The failed optimized interval remains failed. The same
audit verified 95 timing and 120 paired records on each of 053e7b4 and
4162095. Both older hour jobs were still running. Repeat the independent
retrieval after they finish. Check the build pair, run identity, ordered
start and terminal states, digest and original plan for timing evidence.

## Comparator status compatibility

The [1 KiB four-producer shard](https://github.com/orivstelq/logmantle/actions/runs/53132253878/job/164531224110)
on d6cb103 returned nonzero for all ten Cycle 4 short and paired trials
after their writes completed. Cycle 4 accepts the explicit packed
setting but its status schema predates the packed bit. Reading a missing
field as false invalidated the trial. Earlier drivers combined the
requested setting with the status bit, which is insufficient proof.
Keep all affected results invalid.

For each packed comparison, read the published manifest at both
boundaries outside the timed interval. Use the existing bounded reader
and production decoder to verify its checksum, dense nonextended format,
cluster and node identity. Require a positive generation that advances
on each voter. Do not open a second writer. Keep the actual status
checks on Cycle 5. Keep all timed work, syncs, commands, caps and the
older immutable binaries unchanged. Check the two arms directly before
the new full run. Never count the smoke check in the matrix.

The [format preflight](https://github.com/orivstelq/logmantle/actions/runs/53133697714/job/164535695130)
passed the short and paired cases on both arms at 1 KiB and four
producers. The manifest reader tests reject a changed checksum, the
wrong voter, another cluster, inline storage and extended storage.
The comparison gate also rejects missing or stagnant generations.
Validate the full rotated plan on the next frozen revision. Preserve
the failed d6cb103 comparison rows and audit its independent timing,
transport and endurance data under that revision only.
