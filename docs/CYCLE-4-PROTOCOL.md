# Native comparison protocol, revision 4

Retain the original short, matched, paired and recovery controls in
[C2](CYCLE-2-PROTOCOL.md) and [C3](CYCLE-3-PROTOCOL.md). Do not pool
drivers or carry intervals across builds. Freeze full source and tree,
node, driver, checker, platform, pressure, toolchain, batch and timing
inputs before any scored launch. The release decision is conjunctive.
An absent, canceled, stale, failed or incomplete requirement means HOLD.

Use native Darwin arm64, Go 1.27.5, GOMAXPROCS=3, quiet AC power, fresh
three-voter loopback mTLS, default synchronous durability, eight slots,
a three-second client deadline and no automatic retries. Record every
warmup and channel barrier. The scored payload repeats 0x6a. A separate
incompressible control uses SHA-256 blocks of the big-endian unsigned
64-bit seed, worker, sequence and block number. Never pool this control.

Collect all planned rows before selecting observations. Record each PID,
process start identity, first missing sample, status parsing or HTTP
failure and timestamps. A missing observation invalidates that trial.
Keep attempts and applied effects separate. Verify identities and offsets
after recovery. Report p50, p95, p99 and maximum by nearest rank, then
median and inclusive IQR across eligible runs. Preserve all negative rows.

* Run five rotated rounds for each source, transport, 128, 1024 or 16384
  bytes, and 1, 4, 16 or 64 workers. Retain 8 warm writes for short and
  128 measured. Paired requires at least 2 seconds of warmup and 30
  seconds or 2048 measured, with the 30 MiB capacity stop ineligible.
* Sustained uses five independent full minutes per load after warmup.
  Use 1024 bytes, 4096 events, 8 MiB, 1024-entry trigger and group cap 8.
  Require 400/s median at 16 and 30 ms or less median trial p95 at one.
  Keep 1000/s separate. Charge drain. Schedule 10, 50, 100, 400 and
  1000/s for 10 seconds at 16 workers. Track missed and issued slots.
* Run 20 fresh stable and 20 turnover groups. Race one distinct probe
  after 128 successful writes with phase times 7 modulo 83 milliseconds.
  Require median verified applied read at most 900 ms separately. Validate
  the known tail, successor append and ambiguous retry in every run.
* Preserve large at 2048 and window at 5120 for 8, 16 and 32 MiB.
  Use 16 KiB, 64 producers, group cap 64, trigger 512. At 32 MiB require
  eight local publications and 16 real removals on each voter. Extended
  64 and 128 MiB use 16384 and 32768 calls respectively. Reach full
  occupancy, then prove two complete advances, cold recovery, lagged
  rejoin, backup and donor-independent restore. No change to old limits.
* Soak at 512 events, 512 KiB, threshold 512, 1024 bytes, one worker,
  80 ms think time for one uninterrupted hour. Require at least ten
  local publications, 16 real removals and ten disjoint advances on
  every voter. Also check the stricter common boundaries of revision 3.
  Require full occupancy and correct visible range at each endpoint,
  first above prior high, a full window of new bytes, newer snapshot,
  removal and a full window reclaimed. Never count installs or pins.
* Limit peak synchronized current RSS to 256 MiB during compaction.
  Report every gap. Subtract monotone, same-lifetime write counters
  between warmup and foreground, convergence and final cleanup. Count
  each physical file write once per voter including partial writes.
  Divide by committed logical payload bytes. Require at most 2.5x per
  voter. Separately report the cluster sum and unobserved device I/O.

For scheduled arrivals preserve the slot ordinal, including gaps. Verify
the owner as the remainder after division by 16. Derive intended time
in nanoseconds from the slot and rate. Require ten observed seconds
even if the final receipt arrives early. Include all later drain time.
Count missed slots separately. Report the interval between the planned
arrival and the RPC start alongside service time and intended latency.
Previously recorded schedules without these fields remain incomplete.

For each kill retain the original leader, successor samples, recovered
high water, post-election append offset and the retry offset and duplicate
flag. A probe that survived must be a duplicate on retry. A lost probe
must receive exactly the offset after the first new append. Compare
the probe receipt separately from the RPC result.

Use the same trimmed, VCS-independent Go build for each diagnostic arm
and keep the packaged release build in a separate series. The default
100 ms election tick control and the 50 ms alternative are paired by
phase. Keep failed controls visible. Neither hosted timing series gives
reference-machine credit. Report both byte counts at unlink and actual
reclamation when available. A missing physical observation stays open.

A clean exit cannot establish eligibility. The independent checker
rejects missing inputs. Its structural checks alone never clear release.
