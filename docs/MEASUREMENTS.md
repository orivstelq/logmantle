# Native loopback comparison

[Trial reports](benchmarks/v1/) include the environment, counts,
elapsed time, p50, p95, p99, RSS samples and failures. Use
`uv run python scripts/summarize.py` for the medians. There were
no failed or ambiguous requests in these retained runs. The
harness retains trial summaries rather than per-call timestamps.

On 2026-12-26 the Apple M2 host had 8 CPUs, 8 GiB memory and
macOS 27.3 arm64. The Go 1.27.5 harness used fresh native
temporary directories and separate authenticated voter
processes on loopback. Storage calls used the same synchronous
file and directory barriers. Test and compilation activity
overlapped some trials. The numbers are descriptive and cannot
predict performance across independent hosts or isolate every
source of latency.

## Batching before storage changes

The unchanged 01606c3 build used limits 1 and 8 in alternating
order for three trials. Each trial sent 128 events of 1 KiB.
Eight burst producers waited between rounds. Continuous
producers issued the next call immediately after each reply.

| Mode | Limit | Appends/s | p50 ms | p95 ms | p99 ms | Syncs/append |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Burst | 1 | 22.69 | 301.94 | 362.93 | 380.84 | 20.56 |
| Burst | 8 | 25.64 | 218.09 | 318.54 | 334.96 | 17.22 |
| Continuous | 1 | 25.02 | 316.45 | 397.72 | 459.16 | 19.29 |
| Continuous | 8 | 24.86 | 335.07 | 382.97 | 393.74 | 18.91 |

Burst throughput rose 13.0%, p95 fell 12.2% and syncs fell
16.3%. The historical percentages in PROGRESS.md differ.
Continuous throughput slipped. Keep the default at one.

## Paired storage comparison

The same harness measured 01606c3 and the c002987 engine with
limit 8. Order was previous first, new first, previous first.
Rows report the median of three trial summaries. At 1 KiB per
event, successful events/s are also payload KiB/s. Sync counts
span all three voters and include file and directory barriers.

| Mode / producers | Build | Appends/s | p50 ms | p95 ms | p99 ms | Syncs/append |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Burst / 8 | Previous | 25.41 | 217.52 | 323.75 | 330.70 | 17.25 |
| Burst / 8 | New | 25.63 | 212.33 | 319.74 | 325.45 | 16.83 |
| Continuous / 8 | Previous | 25.09 | 323.07 | 357.99 | 381.96 | 18.43 |
| Continuous / 8 | New | 27.15 | 317.24 | 371.99 | 388.08 | 18.54 |
| Continuous / 1 | Previous | 21.23 | 47.18 | 52.95 | 54.56 | 21.00 |
| Continuous / 1 | New | 18.83 | 48.86 | 82.04 | 91.94 | 20.65 |

The single-producer regression and higher continuous p95 are
material. There is no general speedup claim. Queue depth,
synchronous peer writes and delivery timing can dominate small
writes. The owner still drains only already queued requests.
Copying less data does not remove the publication barriers.

## Released archive comparison

Two full runs per build used order old, new, new, old. The old
server was the published Darwin v0.1.0 executable. Its config
omitted the newer batch option. Both used one append per turn.
The isolated storage test used the 01606c3 storage library for
the baseline and the new library for the candidate. It counts
successful Write bytes including the manifest, excluding
filesystem metadata. Reopen measures local replay and index
construction on warm files, 32 samples per payload and run.

| Payload bytes | Written / payload before | After | Reopen p50 ms before | After |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 81.84 | 31.26 | 1.909 | 0.103 |
| 1024 | 66.67 | 5.03 | 0.244 | 0.328 |
| 16384 | 31.60 | 2.57 | 1.398 | 1.453 |

At four producers and 1 KiB, append throughput moved from
16.96 to 23.07 KiB/s. Fetching eight events per RPC moved
from 1,575 to 3,036 pages/s. Checkpoint commit p95 moved from
315.24 to 197.63 ms. Across all sizes and both concurrency
levels, median SIGKILL to ready was 1,307 versus 1,169 ms.
Maximum sampled aggregate RSS was 141,632 versus 136,928 KiB.
Sampling may miss transient peaks. The full runs also include
duplicate retries, checkpoint reads and one-producer trials.

Earlier sealing bounds repeated prefix validation and copying.
Larger manifests and more files increase some reopen costs.
The in-memory index is extended on Save and rebuilt on reopen.
Frame encoding writes directly into the destination slice.
In-place appends could leave complete unpublished records that
the existing reader correctly rejects. An additional intent
protocol and migration would be needed to change that safely.
No new batching delay, asynchronous sync or index cache was
introduced.

## Reproduce

Use the Darwin v0.1.0 archive verified against its sidecar.
From this repository run the script with its extracted binary
and a new output directory. It builds isolated revisions from
Git and leaves its inputs and reports available for inspection.

```sh
sh scripts/compare.sh /path/to/v0.1.0/logmantle bin/trials
```

Each JSON file reports real attempts. An error causes the
script to stop with the failed report intact. Retain results
before repeating on a quiet host.
