# Hosted diagnostic evidence

[The index](hosted-index.json) covers 1,420 measured trials from 42
completed jobs through the first memory pressure sweep on 3accfe9.
Every job has a separate source revision and run identity. A failed
job can include successful measurements. Incomplete trials remain in
the index. Jobs without trial output are outside its scope.

For each final trial record concatenate the original ASCII trial ID,
one space, the lowercase SHA-256 of the raw result and a line feed.
Use the raw digest from the result field named `raw` or `evidence`.
Sort those full lines in byte order without deduplication. Hash their
concatenation with SHA-256 to reproduce `id_hash_sha256`. Check the line
count and reject duplicate IDs. The index preserves a commitment to the
identities. Independent reanalysis still requires the original observations.
Actions logs expire. No hosted measurement certifies a reference host.

## Failure register

- [a54438b](https://github.com/orivstelq/logmantle/actions/runs/53110141575)
  did not compile. The test referenced the wrong lifecycle field.
- The first inline and packed runs missed memory targets. The
  [storage record](../../adr/0011-packed-snapshots.md) includes the
  measurements and the later range, transfer and catch-up changes.
- [5e2d498](https://github.com/orivstelq/logmantle/actions/runs/53113332816)
  found a missing publication step after extended restore. New tests
  require a complete independent destination, including after donor loss.
  The same run's timing job missed the default recovery targets. The
  earliest scheduled sweeps could stop after the last response. Recheck
  all five rates with the full interval and explicit arrival slots.
- [cda4871](https://github.com/orivstelq/logmantle/actions/runs/53113604857)
  returned 924 distinct IDs. The two frozen short studies completed
  15,360 and 23,040 appends. The five-arm short comparison completed
  38,400. All 100 longer 16 KiB rows hit the 30 MiB capacity stop early.
  Even before warmup, 1,920 such records exhaust the budget. None of
  these rows can count as a complete pair.
- [e62da5e](https://github.com/orivstelq/logmantle/actions/runs/53113783139)
  had one unexplained process restart timeout. Repeated tests under
  the original deadline passed. Keep the original failure open.
- [3aabc3f](https://github.com/orivstelq/logmantle/actions/runs/53114182506)
  stopped at formatting. The [following workflow](https://github.com/orivstelq/logmantle/actions/runs/53114336320)
  was invalid. Neither failure produced a measurement.
- [345fce8](https://github.com/orivstelq/logmantle/actions/runs/53114664728)
  tested three admission delays. At 16 workers, median 1 KiB p95
  increased from 18.57 ms to 23.43 and 26.38 ms for waits of 50 and
  200 microseconds. The short streaming transport screen improved median
  throughput in this cell from 3,144 to 3,370/s. Retain unary transport
  until longer comparisons and failure cases qualify a change.
- [3accfe9](https://github.com/orivstelq/logmantle/actions/runs/53115577106/job/164478954607)
  repeated the 32 MiB window with only the voter soft heap target varied.
  Baseline p95 was 123 and 122 ms. At a 32 MiB soft limit it was 160
  ms in both rounds. Maximum observed cumulative GC assist per voter
  was 28 and 29 ms at baseline and 433 and 455 ms at 32 MiB. All 40,960 calls succeeded.
  Do not use this limit to meet a memory target.
