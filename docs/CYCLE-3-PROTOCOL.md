# Native comparison protocol, revision 2

Use the [Cycle 2 workloads and eligibility rules](CYCLE-2-PROTOCOL.md)
including every cap, warmup, client deadline and durability requirement.
This revision records extra startup and request data. It keeps the normal
eight connection slots, eight shared channels at most, no retry loop and
a 100 ms process sampling period. Diagnostic switches are ineligible.

## Freeze and schedule

Compare v1 7e02f0631735a3c1bcaae8a411c2b11cc9026fcd,
Cycle 1 469045f05a0b4ce7d3104495047e8ec7aab32177,
Cycle 2 21730fa1525181a8db214ecc36baa016de83ac5f and a single clean
Cycle 3 tree. Freeze the actual revision, tree, protocol, driver, voter
digests, toolchain and host in the run ledger before scoring. Use Go
1.27.5 with -trimpath -buildvcs=false for each comparator. Repeat the
original three arms separately with their frozen driver for continuity.
Never pool driver versions. Check authority, leader readiness and an
empty quorum-confirmed page on every new channel before the first
mutation in revision 2. A failed probe ends that trial. Keep launch,
operator readiness, channel construction and probe durations separate.

Use GOMAXPROCS=3 on quiet AC power. Confirm pressure, thermals, volume,
cache and disk forecasts before each group. Keep an active supervisor.
Use the same loopback authority pattern and production syncs in every
arm. No forced collections or heap overrides. Run identical A/A first.
Keep all zero-result trials and every repetition with a unique ID.
Do not score a dirty build, a profiler, competing builds, pressure,
missing observations or a truncated cell. Never replace errors with
successful repeats. Stop promotion on any unresolved safety failure.

1. For short and paired, rotate all four arms by round within each
   size and producer cell, five rounds per cell. Short has eight warmup
   and 128 measured operations. Paired needs at least two seconds of
   warmup and stops issuing at 30 seconds or 2,048 operations. Charge
   the drain. Keep the common 30 MiB guard for 16 KiB payloads.
2. Run the full sustained, scheduled, turnover, stable kill and soak
   protocols. Kill measurements require fresh groups, an applied read
   through a fresh client and validation of the known tail. Record
   all unsuccessful probes. Keep election, commit, verified read and
   next append times separate. These modes use v2-only instrumentation
   or retention and have no interchangeable v1 result.
3. Preserve the original large run. For the separate window series use
   5,120 identical 16 KiB payloads, 64 workers, cap 64, 512-entry
   compaction threshold and -window-mib 8, 16 or 32. Report actual
   trigger, retained range, occupancy and compaction count. A common
   80 MiB of new payload does not imply equal turnover counts. Require
   at least eight snapshots and sixteen removals per voter at 32 MiB.
   The 64 and 128 MiB trials need a separately qualified storage and
   transfer contract. Preserve the current limits.
4. Count only disjoint full-window advances. Start at full occupancy.
   At every voter require the next first readable offset above the
   previous maximum high water, a full window of new confirmed bytes,
   a newer snapshot, at least one removed segment and at least a full
   window of reclaimed bytes. Require ten in one uninterrupted hour.
   Check backup and rejoin costs separately from the healthy run.

## Boundaries and acceptance

Reconcile every issued append to one receipt, explicit rejection,
unknown or pending at cutoff. Distinguish phases and retries. The
synthetic identity comprises trial, fixed principal, worker, sequence
and payload identity. A fresh quorum lookup can resolve a caller
unknown without changing its original observation. A missing payload
cannot resolve one. Independent durable effects require the applied
watermark, retained receipts and recovered offsets. The per-trial raw
JSON survives voter cleanup. An interrupted driver without a completed
ledger invalidates that trial. Never infer lack of commitment.

Sum half-open RPC intervals divided by elapsed time for time-weighted
outstanding requests. Per-channel maxima describe issued calls, not
HTTP/2 queue internals. Use nearest rank p50, p95, p99 and maximum
within a trial. Give trial medians, inclusive quartiles and actual
counts across trials. Report successes, missed arrivals, failed attempts,
queue time, batch occupancy, syncs per success, CPU, RSS and GC separately.
Require five eligible full windows at both binding loads. Require at least
400/s median at 16 producers and at most 30 ms median trial p95 at one,
both at 1 KiB. The 1,000/s goal is a stretch. At 16 outstanding requests
the implied mean budgets are 40 and 16 ms. Require median applied-read
recovery within 900 ms in each of two sets of 20 kills. Report p95 and
worst. Require zero unexpected errors and zero safety violations.

Use the largest complete simultaneous three-voter RSS sum. Keep each PID
and sample in KiB. Report gaps, per-process peaks and missing periods
separately. Require at most 256 MiB during continuous compaction and
also qualify the maximum window. Record write counters at warmup end,
foreground completion and convergence. Subtract per voter only within
one lifetime. Count every successful byte including partial and staged
writes once. WAL contains inline events. Reused extents add zero bytes.
Report separate voter and cluster ratios over committed application
payload bytes. Require at most 2.5 per voter. Report any unobserved
work, including deferred catch-up. Hold for any missed or unmeasured
binding gate, including platform, legacy client and release checks.
