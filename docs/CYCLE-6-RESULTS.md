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
