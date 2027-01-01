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
