# Revision 6 evidence register

This source tree carries a protocol, not a release assertion. Review the
evidence index and independent replay before promotion. Keep all prior
protocols and measurements under their original meanings.

The Linux grouping pilot in run 53184215033 measured about 541/s with
one per turn and 1706/s with eight at 16 producers. Mean queue wait fell
from 7.04 to 1.58 ms. Single-producer p95 changed from 4.63 to 4.65 ms.
The larger 16 and 64 limits returned about 1770 and 1800/s. The smaller
bounded group preserves more frequent scheduling points. A single phase
cannot establish recovery. There were 36 missed starts in the 400/s
minute at eight. No rate guarantee follows from this pilot.

Run 53184623248 verified the Linux storage witness over four turns.
The first history reader missed two endurance checksums printed outside
JSON. It recovered 2678 Cycle 4 commitments and 8162 Cycle 5 raw records.
Run 53185396196 exposed a stale network test expecting omitted grouping
to be serial. The corrected test asserts the serial sequence with one
explicitly and exercises both omitted and explicit eight.

The second grouping run (53185650396) verified 2680 historical commitments
and all five Cycle 5 digest sets. Its 19 Linux pilots included a 24000/24000
minute at 400/s. On a separate VM run 53186439425 lost 427 intended starts
in ten seconds. Fixed owners were unavailable for 425. One late wake and
one late preparation account for the rest. Darwin missed 2042 starts.
All seven unscored rows per platform passed independent reconstruction.
The Linux and Darwin 32 MiB windows reached 219252 and 235888 KiB.
Their worst voter ratios were 2.118 and 2.187. These are preflight results.

The first Darwin grouping job was canceled before logs became available.
Shared APFS drifted by about 90 MiB during one 24 MiB allocation. The
isolated 512 MiB APFS image passed four turns on run 53186555193 with
4096-byte blocks and zero observed background drift during calibration.
The first contract PR test lost its peer port between allocation and
process startup (53186445569). Reserve all endpoints until each voter
is ready to bind. Keep process and election deadlines unchanged.

## First scored tree

[Run 53187343837](https://github.com/orivstelq/logmantle/actions/runs/53187343837)
tested 53a197f42b082877170f3a971276641bc9d8823b, tree
4135cfd629d7670e2924483caf6ab60d2abf8f9a. All five PR checks passed.
Linux and Darwin independently produced reproducible 13-member archives,
verified the unchanged v1 workload and replayed five offline examples.
The original and shared publication models explored 22102 and 2616
distinct states within their existing bounds. Each packed mode on each
system completed 524288 + 250000 appends and 49152 + 22750 restart rounds.

The [Linux verifier](https://github.com/orivstelq/logmantle/actions/runs/53187343837/job/164718076525)
accepted 1920 rows but rejected endurance. Median throughput was 1649.03/s
and single-owner p95 was 2.719 ms. Recovery medians were 777.72 and
762.50 ms at 60 ms versus 622.15 and 603.76 at 50 ms and 1194.74 and
1323.66 at 100 ms. The 400/s trial missed 41 starts, all due to an
occupied owner. Its minute missed 413, with 410 busy owners and three
late wakes. At 1000/s, 2056 owners and 20 wakes missed the slot. The
10 and 50/s trials had no misses. At 100/s five owners missed their
slots. The zero-service control missed only one slot at 1000/s.
Closed-loop throughput cannot guarantee a scheduled start.

* Linux hour stopped after 2086.24 s, 24279 receipts and one unknown.
  The leader recorded an 873 ms sync and lost leadership. All voters
  converged on 24649 events including warmup. The successor had no
  matching receipt. Absence is inconclusive. Never credit this interval.
* Darwin extended128-000 stopped after 14424 receipts. Both followers
  showed owner ages above 800 ms during overlapping compactions. The
  leader stepped down. All 64 responses were unknown. The tail later
  advanced by 64, without receipt evidence for those identities. Preserve
  this gap. The remaining three trials cannot replace that row.
* Darwin arrival, election, compare-128-1, compare-128-4, compare-128-64
  and compare-16384-4 were canceled
  before runner assignment. These missing rows have no numerical result.
  Reduce simultaneous macOS admissions and keep the full required plan.

The [Darwin verifier](https://github.com/orivstelq/logmantle/actions/runs/53187343837/job/164752821885)
accepted 1246 complete rows. Sustained median throughput was 460.81/s
and single-owner p95 was 14.65 ms. It rejected the first 128 MiB row
and detected all six missing shards. Darwin completed the hour with
36399 receipts over 3600.077 seconds,
zero misses, 85872 KiB peak and 71 compactions and removals on each voter.
The [retained index](https://github.com/orivstelq/logmantle/blob/b1a6ff0c93d141c46359810171005de9c65c244c/docs/benchmarks/v2/records/53187343837/index.json)
lists all 38 shards. The 32 available shards occupy 44 independently
read-back Git blobs. The archive includes both failed trials. The six
unassigned jobs have no generated evidence. No interval is transferred
to the next candidate.

## Paired compaction investigation

[Run 53190976587](https://github.com/orivstelq/logmantle/actions/runs/53190976587)
compared 53a197f and 15ed5ee with identical 128 MiB inputs and 32768
writes per independent trial. These four trials per OS are unscored.
For local compaction the image checksum and descriptor checksum share
the same byte prefix. The writer now takes the image digest before
appending the trailer, then includes the trailer in the descriptor
digest. Every immutable extent still gets a fresh independent read and
verification. File sync, manifest publication, transfer verification,
installation, cold validation and removal ordering remain unchanged.

| Platform and cap | Previous seconds | Revised seconds | Previous p95 ms | Revised p95 ms |
| --- | ---: | ---: | ---: | ---: |
| Linux 64 | 50.69 | 41.08 | 330.58 | 246.00 |
| Linux default | 53.08 | 41.86 | 335.98 | 248.80 |
| Darwin 64 | 102.77 | 89.90 | 470.52 | 399.53 |
| Darwin default | 93.24 | 93.80 | 452.28 | 427.37 |

One Darwin default tick delay exceeded one second despite successful
receipts. Linux cap-64 peak rose from 225868 to 236552 KiB. No universal
speedup or stall bound is implied. Test interruption of both publication
paths. A blocked synchronous write can still cost leadership. Keep all
quorum checks and fail any interrupted campaign. Post-failure receipt
observations wait for two matching drained leader views and record each
read duration. They cannot turn a failed mutation into a successful trial.

Keep 2244 historical files, 908 ledger rows and 54 deferred identities
unavailable where original bytes are absent. Keep 42 earlier ambiguous
outcomes, two startup failures (paired-16384-4-0-c2-2 and the v1-2 arm),
three premeasurement stops, interrupted intervals, prior restart timeout,
resource incidents and failed builds open under their original records.
Preserve the earlier 17 successes and one ambiguous interrupted attempt,
withheld pressure and packed window records, invalid historical driver,
inline memory and amplification failures, 100 ms recovery failures,
capacity stops and missed slots. See the Cycle 4 and 5 indexes, protocols
and PR history. Fresh tests only establish current behavior.

## Second inventory and revised platform controls

Run 53204285680 on 70cfd813303417ebff401310dbbae590bdcfb393 is ineligible.
Linux replay 164775091478 validated 1919 of 1921 rows. Sustained medians
were 1718.98/s and 3.951 ms. Median recovery was 841.06 ms steady and
804.94 ms in turnover. At 400/s, 14 of 4000 starts missed fixed owners.
At 1000/s, 2163 owner, 27 wake and 11 preparation misses left 7799
confirmed. The longer 400/s run missed 16, including one late wake.

Linux endurance stopped after 2547.58 s with 23647 confirmed calls.
Both followers reported 842 ms syncs. The interrupted write was found at
23942 by lookup. No error allowance applies. The experimental 16 KiB
four-producer sequence comparison stopped after 932 warmup confirmations.
Producer 68 sequence 117 remains unknown. On Darwin, two 128 MiB trials
filled the complete window but lost one periodic status request each.
The Darwin hour ran for 3600.07 s, with 36264 confirmed and 71 local
compactions and removals on each voter. Preserve every unassigned job
in the evidence index, including arrival and extended64.

Run 53211727754 tested the next standard images. Ubuntu 26.04 passed the
eight preliminary rows. On macOS 26 the default window reached 262608 KiB,
464 KiB over budget. Other arms included a withheld record and a missed
observation. The replay job was canceled before assignment. No score.
Run 53217052530 independently verified eight checks on both new images
and read the pressure controls from 53214227598. A maximum of two cleared
64 KiB buffers now serve large deterministic command validation. The
decoded payload owns its storage. Exact re-encoding remains mandatory.
This saved some GC assistance but could not establish resident headroom.
A 48 MiB soft target reduced residency but raised GC cost. In one Darwin
cap-64 arm 64 calls were interrupted after 20144 confirmations. Lookup
found 36 receipts and did not resolve 28. Observed tick delay reached
765 ms. Neither timeouts nor missing receipts prove loss.

Run 53217532285 compared the unchanged voter, the new extended default
and an explicit 48 MiB override. All twelve 128 MiB controls completed
32768 calls each with rejoin, cold restart and independent restore.
The following are individual fill measurements, in KiB and milliseconds.

| OS and group | Previous peak | 52 MiB peak | 48 MiB peak | Previous p95 | 52 MiB p95 | 48 MiB p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Linux default | 230672 | 197892 | 186664 | 293.6 | 294.9 | 295.9 |
| Linux 64 | 235628 | 199228 | 184732 | 295.0 | 289.6 | 288.7 |
| Darwin default | 259856 | 217200 | 207616 | 427.7 | 455.8 | 488.0 |
| Darwin 64 | 257472 | 218464 | 210496 | 310.5 | 377.5 | 482.0 |

Use 52 MiB for standalone extended voters to leave room for residency
outside managed memory while reducing GC pressure compared with 48 MiB.
This trades higher latency in some cases for headroom. Do not infer an
RSS guarantee from the runtime setting. Leave explicit settings intact.
The primary qualification must use unwrapped release binaries and verify
the actual target, peak, receipts, timelines and costs again. No control
or old attempt contributes a row to that decision.

## Third campaign and admission study, 2027-01-02

Campaign 53219524340 at c163dcf retained 3842 rows. Linux replay validated
all 1921. Darwin validated 1920. On compare-1024-16-104-paired-c1 multiple
successive status sweeps exceeded the 350 ms deadline on all voters.
The frozen C1 arm confirmed 1099 of 1115 calls. Keep the other 16 unknown.
The records cannot establish a device cause or loss. No substitution,
inference from a later offset or adjustment of deadlines is eligible.

| Measurement | Linux | Darwin |
| --- | ---: | ---: |
| Median 16-producer rate per second | 1685.31 | 330.99 |
| Median single-producer p95 ms | 5.19 | 22.85 |
| Steady recovery median ms | 789.36 | 727.99 |
| Turnover recovery median ms | 797.57 | 760.48 |
| Peak required RSS MiB | 222.60 | 245.66 |
| Worst required voter write ratio | 2.411 | 2.389 |
| Confirmed hour writes | 43508 | 36130 |
| Disjoint hour advances | 80 | 64 |
| Misses among 4000 scheduled slots | 49 | 1825 |
| Misses among 24000 scheduled slots | 298 | 10902 |

Darwin failed RATE. A leader that begins a new durable round with a
partial queue often carries only four writes per group under concurrent
load. The unscored study in 53237225872 tested a partial queue hold
during an outstanding proposal. Linux median throughput rose from
1726.69 to 2145.96/s. Darwin rose from 304.34 to 434.68/s but one
single-producer p95 reached 34.72 ms against 20.16 ms on the control.

The revised rule bypasses that hold with fewer than two live requests.
In 53238663001, replayed by 164879381747, Linux five-run medians moved
from 1598.06 to 2125.00/s and single-producer p95 from 5.14 to 5.25 ms.
Darwin measured 404.97/s with the revision and 20.85 ms p95 against
23.33 ms on the single-producer control. Do not report a five-run Darwin
throughput baseline. Its first control finished 17807 writes but lost a
status request on voter 2 at 352.71 ms. The reader now reports every arm
and still fails the incomplete set. A Darwin single-producer trial on the
revision reached 32.7 ms. Both the offset data and slow tails matter.

In the ten-second 400/s control, missed slots moved from 14 to 12 on
Linux and from 2036 to 676 on Darwin. At 1000/s they changed from 2316
to 168 and from 6934 to 6692 respectively. These are isolated controls.
The original owner assignment and accounting remain in force. No
throughput guarantee or qualification credit follows from these pairs.
See docs/benchmarks/v2/cycle-6-index.json for historical identities.

## Fourth campaign and publication barriers, 2027-01-02

Run 53245213639 tested 33ce743. Linux replay 164909807914 accepted 1918
of 1921 records. The hour completed 37222 calls and 68 common disjoint
advances, with 73 local compactions and 73 real removals on each voter.
The five 16-producer rates were 2110.10, 2145.70, 2127.38, 2152.27 and
2132.45/s. Median single-producer p95 was 4.99 ms. Steady and turnover
60 ms recovery medians were 850.88 and 724.85 ms. The largest measured
required peak among valid rows was 231.76 MiB and the highest voter
ratio was 2.399 rounded up. The separate inline control reached 821.77
MiB and 5.137. The 400/s schedule missed 14 of 4000 slots (13 busy
owners, one late wake) and six of 24000 (four busy, two late). At
1000/s, 197 busy, 31 late and three setup misses left 9769 successes.

The first two 128 MiB runs in job 164889858893 confirmed 11411 and
9913 writes. Each left 64 unknown outcomes. In both runs the followers
lagged one compaction at interruption. Sampled turn ages exceeded
850 ms on both followers. Each voter accumulated 43 to 105 syncs in
the slowest bucket (>25 ms). The original owner returned in term 3.
Neither that return nor the eventual stream length identifies receipts.
A separate 16 KiB sequence transport control in job 164889859046 stopped
after 262 warmups. The last observed slow syncs were 916, 292 and
492 ms. Preserve all three failed rows. No measured comparison follows
from an interrupted warmup.

The receipt diagnostic used a ninth channel to the returning leader
with all eight listener slots already occupied. Run 53247570610
reproduced that failure with real TLS voters, then checked all 64
receipts over an existing idle channel on each native platform.
This change affects only read-only reconciliation after interrupted
work. It cannot resubmit, recover historical bytes or credit a row.

### Extended window controls

Each entry below covers 32768 calls in a fresh 128 MiB store. Pair
within a runner only. The serial control was e20757b. Both caps used
the same workload and normal durability. Peak is synchronized KiB.

| Run | System | Cap | Serial seconds | Trial seconds | Serial peak | Trial peak |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 53248002993 | Linux | default | 44.86 | 44.69 | 198400 | 196752 |
| 53248002993 | Linux | 64 | 43.67 | 42.50 | 198148 | 199644 |
| 53248002993 | Darwin | default | 76.21 | 83.41 | 218192 | 216272 |
| 53248002993 | Darwin | 64 | 66.08 | 71.27 | 217392 | 217600 |
| 53250698030 | Linux | default | 43.68 | 41.94 | 197772 | 195224 |
| 53250698030 | Linux | 64 | 38.03 | 38.38 | 195992 | 196496 |
| 53250698030 | Darwin | default | 104.51 | 107.90 | 216080 | 217872 |
| 53250698030 | Darwin | 64 | 95.70 | 93.09 | 216512 | 217152 |

The first study issued four exclusive writes before sequential syncs.
Darwin slowed at both caps. Restore serial write, sync and close there.
The Linux pair did not reproduce a single slowest-bucket sync. The
second study tested concurrent Linux OS file syncs within the exclusive
store lock. The owner waits for every distinct sync and close before
writing the descriptor. The default maximum tick delay changed from
431 to 328 ms. With cap 64 it rose from 287 to 352 ms. Individual
slow sync counts increased. Overlapping waits can reduce elapsed time
without reducing IO. Do not claim uniform gains or guaranteed recovery
during shared-device stalls. No group applies to WAL, manifests,
directories, transfer installs or non-extended snapshots.

Job 164911935207 replayed both extended stops and the sequence
interruption. The three final event counts were 11640, 10214 and 262,
each unanimous across voters. The new sequence leader returned code 5
for producer 70 sequence 33. Keep it unresolved. Job 164911935469 ran
20 race-enabled repetitions of the quorum and publication regressions.
After an isolated owner returns in a new term, lookup must resolve
the exact 64 offsets without additional appends in the simulated case.
In the competing-owner case a missing receipt must stay unknown until
the separate idempotent request. These results cannot fill old gaps.

Darwin replay 164963409724 validated 1920 of 1921 rows. The 16-producer
rates were 698.46, 698.95, 489.62, 504.25 and 507.00/s. Single-producer
median p95 was 16.90 ms. Steady and turnover recovery medians were
754.80 and 739.76 ms. Peak required RSS was 245.375 MiB and worst write
ratio 2.398. The hour confirmed 35857 appends, 64 shared advances and
70 local compactions and removals per voter. Inline reached 823.72 MiB
and 4.784. The short 400/s run missed 188 slots (184 busy, three late,
one setup) and the longer run missed 2329 (2257 busy, 68 late, four
setup). At 1000/s, 5324 busy, 59 late and 11 setup misses left 4606
confirmations. Neither platform established zero misses at 400/s.

In compare-16384-4-079-paired-c5 the historical server confirmed all
512 measured calls but the first periodic request in a sweep failed.
Durations were 354.81, 89.28 and 4.04 ms. The last observed syncs on
the three voters took 688, 685 and 682 ms. A common delay is plausible.
The data do not identify its source. With sequential polls, starting
the third request waited over 444 ms. Preserve the timeout and all
four incomplete rows. Run 53245213639 failed disposition. The raw
inventory contains 147907619 compressed bytes in 45 parts at ac939fb.

## Fifth campaign, 2027-01-02

Run 53270418914 tested 3ac3f28. Linux replay 164985462942 validated
1920 rows, including all four 128 MiB windows and every comparison.
Each 128 MiB run confirmed 32768 calls and two complete advances.
Darwin replay 165044675284 validated 1466 rows. The inventory at
4917e10 on evidence/cycle-6 preserves 3388 records including both
invalid rows. Keep the other 454 missing. No prior row substitutes
for a failed, canceled or incomplete run.

| Measurement | Linux | Darwin |
| --- | ---: | ---: |
| Median 16-producer rate per second | 2401.45 | 404.66 |
| Median single-producer p95 ms | 4.33 | 20.10 |
| Steady recovery median ms | 723.66 | 751.34 |
| Turnover recovery median ms | 638.42 | 647.05 |
| Largest validated required RSS MiB | 219.91 | 250.00 |
| Worst validated required voter write ratio | 2.410 | 2.394 |
| Confirmed hour writes | 31572 interrupted | 36010 |
| Common hour advances | incomplete | 65 |
| Misses among 4000 scheduled slots | 14 | 347 |
| Misses among 24000 scheduled slots | 7 | 2825 |
| Misses among 10000 scheduled slots at 1000/s | 179 | 5664 |

The Linux hour stopped after 2749.739 s. Voter 2 reported a 1326 ms
sync. No compaction occurred between the last periodic observation
and the failed call. Voter 1 began pre-vote about 892 ms after the
last heartbeat. Term 3 converged at applied index 32058 and event
32052, consistent with 480 warmups and 31572 confirmations. The new
leader returned code 5 to a lookup for sequence 31573. Preserve the
unknown result. No evidence establishes loss of a confirmed write.

Diagnostic run 53277508942 used the exact candidate sources plus a
test file. Job 164992345755 reproduced term 2, applied index 32057,
62 compactions and all 512 retained payloads, then the new term and
applied index. After cold restart, the explicit retry created offset
32053 once and returned it again as a duplicate. This cannot resolve
the original unknown. Separate one-hour tests without Logmantle
recorded two append-file syncs above 600 ms on Ubuntu 26.04 (maximum
642.66 ms) and a 539.28 ms maximum on Ubuntu 24.04. This supports an
environmental contribution without establishing the exact cause.
See docs/benchmarks/v2/records/hour-53270418914.json at 3a72896 on
evidence/cycle-6.

Darwin extended128-001-window-c6 confirmed all 32768 calls. Voter 1
missed a periodic status deadline after 352.72 ms. Voters 2 and 3
responded in 1.39 and 1.47 ms. Job 164976109417 had runner ID zero
and no steps. GitHub canceled it without executing the 16 KiB cells
at one and four producers. The missing records explain the retention
failure. The downstream disposition correctly blocked promotion.

### Status collection

Run 53285081183 compared the original handler with fresh runtime
metrics without a global allocation cache flush. The median of five
collection benchmarks fell from 22.710 microseconds for the original
allocator read alone to 0.764 for the full Linux probe. On Darwin the
figures were 41.591 and 1.057 microseconds. In 128 MiB windows the
default-cap status p95 moved from 1.70 to 1.44 ms on Linux and from
9.64 to 3.58 ms on Darwin. All paired runs completed. Darwin cap 64
elapsed time increased from 83.84 to 90.26 s. A specific timeout
cannot be attributed to allocator sampling from those controls alone.

The revised status records the longest sync over 25 ms and its
target even after later syncs. Request the second pair of Darwin
runners after the first pair exits. Preserve the same 1921 rows per
platform, placements, deadlines, guards, concurrency and thresholds.
The focused checks at c55fa28 and five PR jobs passed. The voter
binary changed, so fresh candidate measurements are required.
