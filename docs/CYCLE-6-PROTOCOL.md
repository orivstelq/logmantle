# Logmantle v2.0.0 hosted qualification, revision 6

The owner approved the prospective changes in CYCLE-6-DECISIONS.md.
The normative matrix is cycle-6.json. The exact input set is the ordered
expansion of cycle-6-plan.json by scripts/plan6.py. Preserve all previous
attempts. Only a full push campaign on the reviewed release branch can
qualify. A check, pilot, fixture, incomplete job or old score cannot.

## Identity and validity

Use separate standard public GitHub-hosted ubuntu-26.04 amd64 and macos-26
arm64 VMs. Linux is primary. Apply the same safety and quantitative tests
on Darwin and investigate differences separately. No pooled results.
Use the pinned native toolchain, GOMAXPROCS=3, three fresh durable voters,
loopback mTLS, eight listener slots, 3 s RPC deadline and no automatic
request retry. Omit the cap, tick and storage settings on production trials.
Verify the observed cap 8, 60 ms tick, ten election ticks and packed format.
For standalone extended nodes the omitted runtime policy must report
54525952 bytes on every voter across rejoin and cold restart. No environment
override or wrapper is eligible. Measure actual RSS independently.
On the revised production path two live operations and uncommitted work
permit one bounded admission interval per term and tail index. Use the
lesser of one sixteenth of the tick and 4 ms. The cap, deadline, FIFO
order, service and drain accounting remain fixed. No catch-up, trial
substitution or exclusion of scheduling outliers. Preserve earlier
attempts with the policies implemented in their exact trees.
Explicit alternatives are identified in each command. Use the release
link flags and zero CGO for the current voter. Build comparators from
their recorded Git trees. Use the historical C2 driver only on its
compatible original and matched short cells. The sequence transport
overlay is a separate experimental C6 control. Older servers have no such
supported selector. Do not convert a historical store for comparison.

Run serially inside each VM. No timing-based exclusions, winsorization or
selecting best attempts. Stale source, wrong architecture, capacity stop,
missing raw record, observation failure, malformed counter, process change
within a lifetime, aborted interval, guard intervention or invalid schedule
makes the affected set incomplete. A supported job may be repeated after
diagnosis. Preserve the failed set. Report sampling gaps. Recompute receipt
ranges, attempt counts, syncs, digest, warmup and terminal status. Report
all latencies in ms using nearest-rank p50/p95/p99/max per interval,
then medians and inclusive quartiles between like trials. Use elapsed
monotonic time including drain. Retain slow and failed results.

## Image revision of 2027-01-01

Retain both earlier inventories (53187343837 and 53204285680) under
their original labels. Both Ubuntu 24.04 hours lost a leader during
synchronous storage stalls. macOS 15 could not place every job even
after reducing dispatch to two. The Linux storage probe found one device
across workspace and scratch. Test the next standard image pair as a separate
population before scoring. Keep two concurrent Mac jobs at most in the
measurement matrix. Do not substitute a prior shard for any missing job.
Keep the same 350 ms observation deadline, same RPC, sync, slot, storage,
comparison and recovery settings, all controls and every numerical gate.
Record per-voter observation durations and reconcile warmup failures by
read-only lookup after stopping. An error still disqualifies the trial.

## Scheduling and evidence

For macOS 26 only, execute the same 19 workloads in four ordered serial
jobs defined by mac_jobs. Start each trial with an independent cluster.
No split intervals, overlapping sets or row substitutions. Run scheduling
calibration before native-load. Evaluate each logical series separately.
Two simultaneous macOS measurement VMs, 280 minutes per job, independent
scratch admission and no cache. Linux retains one job per workload.
Reject even a permutation of the 1921 original trial IDs or inputs on
either system. Raw shard headers carry hashes of the ordered inputs and
verifier scripts. A superseded image and protocol can only be read as
historical evidence.

## Workloads

* Run 12 size and concurrency combinations. Each has two A/A trials, five
  rotated rounds of original v1/C1 and matched v1/C1/C2, then five rounds
  each of short and paired on v1 through C6 plus sequence. Start short with
  8 warm and issue 128 measured calls. For pairs use >=2 seconds warm and
  2048 calls or 30 seconds of actual work except C6-16. For C6-16 rotate
  each of four independent stores per round, warm with 1024 receipts, then
  require exactly 512. Report first and last quarters separately. There
  are 107 rows per smaller cell and 227 per large cell. Compare within the
  same VM, mode, driver, load and transport. No personal-machine speedups.
* Use 0x6a payloads with a deterministic varied-byte control. Run five
  full minutes each at 1 and 16 producers alternating order, 1024 bytes,
  4096 events, 8 MiB, snapshot trigger 1024. Run the five scheduled rates
  for ten seconds and 400/s for a minute. Preserve slot modulo 16, no
  catch-up, distinguish owner unavailable, late wake and dispatch setup.
  Calibrate separately with zero service. Do not substitute closed-loop
  capacity. Any unexpected RPC failure blocks qualification.
* For steady and turnover loss rotate all three tick settings across 20
  phases, 128 prior successes and (7 x phase) mod 83 ms. Verify tail,
  watermark, read barrier, successor append and idempotent probe recovery
  before accepting convergence. Report read, election, commit and append
  separately. An ambiguous probe must be reconciled.
* Use 64 producers, trigger 512 and 16 KiB for large and retained windows.
  Test default and explicit 64. Require the exact window and counts in
  the matrix. Use explicit extended storage above 32 MiB. Require staged
  installation, rejoin, cold restart, online/offline backup agreement and
  independent restore. Measure the 512-event, 512 KiB, threshold 512 hour
  with one producer, 1 KiB and 80 ms think time continuously. Shared turns
  require simultaneous full windows with first readable above the prior
  common high, another complete window, snapshot and removal advances.
* Use synchronized three-voter resident KiB, current PIDs and same-lifetime
  deltas of all file writes through convergence. Divide each voter's bytes
  by confirmed measured payload bytes. Include staged and restart traffic
  with the additional 1056 writes in the lifecycle denominator. Report
  cluster totals separately. Cross-check unlink allocation against the
  independent four-cycle filesystem witness. No flash erasure claim.

## Decision

The guarded executor emits only generated public-schema records and
identities. The read-only native verifier retrieves authenticated logs,
rebuilds the binaries independently and checks the ordered plan, SHA-256,
counts and metrics. Keep old evaluators for their original protocols.
Check workflow completion, independent replay, safety, compatibility,
resource and numerical gates separately. Missing required jobs block.
Review actual raw retention and integrity, PR checks, protections and
the proposed merge diff again before normal merge. Independent automated
evaluation does not imply a human review. A source change requires a new
campaign. Record evidence outside the tested source tree. After merge
verify tree identity and CI, rebuild and compare before tagging. Verify
draft assets before publication. Anonymous downloads and live Pages
are subsequent checks and must pass before reporting a verified release.

## Periodic observations, 2027-01-02

Starting with the next candidate the current driver launches all three
periodic status reads in one sweep. Each retains its original 350 ms HTTP
timeout. Record each start and elapsed time, wait for all responses and
reject any failed voter. Never overlap consecutive sweeps. Keep the
1 s cadence (5 s during endurance), polling order at operation barriers,
recovery probes, RSS samples, workloads and historical drivers unchanged.
This bounds avoidable cross-voter skew when the first request stalls.
It cannot repair a lost observation. Earlier sequential sweeps remain
separate under the original driver hashes. Check raw start and end
times independently. Report the maximum start skew and longest request
in nanoseconds. Preserve the same thresholds and failure rules.
