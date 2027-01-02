# Native qualification protocol, revision 1

Freeze the qualification driver and production tree together before the first
scored run. The exact Cycle 2 commit is the HEAD recorded in the launch index
for this revision of tools/benchmark. Require a clean checkout, record the tree,
driver, Go version and executable digests. Compare git archives of v1.0.0
(7e02f0631735a3c1bcaae8a411c2b11cc9026fcd) and Cycle 1
(469045f05a0b4ce7d3104495047e8ec7aab32177). Build all three with
Go 1.27.5, -trimpath and -buildvcs=false. Verify release binaries separately.
Run sequentially on AC with GOMAXPROCS=3 and no soft memory override.
Each invocation uses three fresh processes and WAL directories on one native
volume, loopback mTLS, production syncs, fixed membership, at most eight client
connections and a three second append deadline. No automatic application
retry. Keep failures, recording missing evidence separately. Screening data
and measurements taken with profilers are ineligible.

## Workloads

Run the driver with -binary PATH -trial MODE -size BYTES -producers N
-append-batch-size 8. All payload bytes are 0x6a. Producer sequences start
at one. Every worker waits for one result before the next send. Unless
specified, warm up with eight or more serial writes for at least two
seconds, using separate producers. Exclude setup and warmup from throughput.

* Use short and paired at 128, 1024 and 16384 bytes, 1, 4, 16 and 64
  producers. Run five rounds rotating the three builds within each cell.
  Short repeats the eight write warmup and 128 measured calls. The original
  two builds account for 15,360 calls, Cycle 2 for another 7,680. Paired stops
  new sends at 30 seconds or 2,048 calls and charges draining to elapsed time.
  For 16 KiB, guard all builds at 30 MiB including warmup. A guard stop is
  descriptive only and counts as an incomplete cell. Do not reset an active log.
* For sustained run five full 60 second windows at 1 and 16 producers,
  1024 bytes on Cycle 2. Enable 4,096 event and 8 MiB retention. Scheduled
  separately offers 10, 50, 100, 400 and 1,000 sends/s for ten seconds via
  -phase with 16 workers, charging latency from intended send. Count slots
  missed by more than one spacing or never issued.
* For steady-kill and turnover-kill run 20 fresh groups each, 16 producers,
  1024 bytes. After 128 writes and convergence, race a separate mutation
  against SIGKILL, delaying (phase * 7) mod 83 ms for phases 0 through 19.
  Turnover uses 16 retained events and a 32 entry snapshot trigger. Align
  the probe near the next trigger. Record actual indexes. Poll surviving
  voters for new leadership, then a higher commit and applied watermark.
  Time until a fresh client reads the known tail with ReadIndex and checks
  bytes and high water. Also time the next durable append. Check the probe
  with receipt recovery and identical retry. Report timeouts, never treat
  a failed read as a latency sample.
* For soak use one producer, 1024 bytes, 80 ms think time, 512 events and
  512 KiB retained, one continuous hour and at least ten window advances,
  ten compactions and sixteen actual segment removals per voter. For large
  use 2,048 calls after eight warmup writes, 8 MiB retained. For window use
  5,120 calls and 32 MiB retained. Both use 64 producers, a cap of 64,
  16 KiB payloads and a 512 entry trigger. Require eight compactions and
  sixteen segment removals at 32 MiB. The separate 128 MiB retained test is
  blocked by the 32 MiB application and 34 MiB image safety limits.

## Accounting

Keep raw nanoseconds and per-trial totals. Check that acknowledged offsets
form exactly the suffix after warmup. Divide successes by wall duration.
At 16 saturated clients the mean outstanding times for 400 and 1,000/s are
40 and 16 ms. Use nearest-rank within trial, median and inclusive quartiles
across trials. Keep worst cases. Report incomplete, unexpected errors and
missing samples alongside results. CPU covers voter lifetimes. Sample RSS
in one ps call about every 100 ms while all three voters respond, retaining
only complete samples. Short spikes can be missed. Status snapshots are
sequential. Cumulative counters restart with each process. Unavailable
counter data is unknown. Count logical WAL (including inline events),
snapshot and manifest writes through all-voter convergence, including
replacement writes. Divide each voter's delta and separately their sum by
successful application bytes. Do not infer physical disk traffic or
separate rejoin costs from this boundary.

Require zero unexpected errors and safety failures, sustained median
400/s (1,000 stretch), single producer median p95 at most 30 ms,
per-voter amplification at most 2.5, median verified recovery at most
900 ms in each regime, and peak aggregate RSS at most 256 MiB. Missing
binding evidence, including native Linux, keeps the release on hold.
