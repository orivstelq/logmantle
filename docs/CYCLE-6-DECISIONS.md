# Prospective decisions for revision 6

| Owner section | Earlier purpose and limitation | Replacement and observation | Scope |
| --- | --- | --- | --- |
| 0.1 | The personal reference machine fixed hardware and thermal conditions. Hosted measurements could not reproduce them. | Attribute image, CPU, RAM, architecture, filesystem, toolchain, configuration and run. Report each hosted OS separately. | Binding, no cross-host equivalence |
| 0.2 | Historical record continuity required original private bytes. Some were unavailable remotely. | Preserve gaps and independently exercise all current technical obligations. | Historical gaps stay open. Any current safety gap blocks. |
| 0.3 | A paired interval sought 2048 calls within 30 MiB. At 16 KiB, 1920 total fit even before warmup. Fast runs exhaust capacity before 30 seconds. | Four fresh stores per round, 1024 warm plus 512 measured on each. The 24 MiB total leaves 384 slots of headroom. Ordinals include in-flight reservations. Sequential warmup exercises eight identities for 128 cycles each. Inspect first and last 128 service samples for drift. | Binding independent distributions. Different warmup from the two-second historical series. No concatenation or credit for old incomplete runs. |
| 0.4 | Device-internal reclamation was unobservable. Unlinks alone overstate reusable space. | Hold readers, links and descriptors, then require block return and subsequent durable allocation within a calibrated 3 MiB uncertainty. | Binding filesystem evidence only |
| 0.5 | The older evaluator never assigned hosted reference credit. | Rebuild and replay independently on both native platforms. Preserve required reviews and live policy checks. | Binding, with separate publication predicates |
| 5.1 | Inline rewrites the entire image and exceeded memory and write limits. | Keep explicit legacy and recognized stores, verify migration through backup. Require fresh packed defaults and track inline costs separately. | Legacy correctness required. Inline resource results are controls. |
| 5.2 | 100 ms missed recovery targets. A shorter tick trades stall tolerance for speed. | Retain 60 ms with ten ticks, measure 50 and 100 ms independently under the same phases. | Default binding, alternatives controls |
| 5.3 | One queued proposal per durable turn serialized bursts. | Take up to eight already waiting proposals, without a timer. Retain per-request results, deadlines, queue snapshot and read barriers. Verify explicit one. | Default binding. Larger caps are controls. |
| 6 | Fixed owners sometimes miss intended start times even below closed-loop throughput. | Keep every slot, cache fixed producer names and add a 60 second run and zero-service calibration. | Accurate accounting binding. Zero misses at 400/s diagnostic and 1000/s stretch. |

## Admission correction, 2027-01-02

The original queue snapshot rule remains the control in c163dcf.
On the standard Darwin runner many synchronous proposals carried only
four of the eight possible appends. Cycle 6 section 5.3 permits bounded
adaptive grouping with explicit cancellation and fallback. Under overlap
only, reserve at most one sixteenth of a tick, capped at 4 ms, for the
current quorum round. The timer cannot restart for the same term and
tail. Full queues and single operations bypass it. Context checks,
independent tickets, admission limits, ordering and all persistence
boundaries stay in effect. An additional 3.75 ms of queueing at the
default tick is a cost for overlapping work, including queued reads.
Do not confuse the intentional budget with a latency bound. Keep the
same frozen workloads, environments, review and numerical gates.

## Publication and observation corrections, 2027-01-02

The expensive path at 33ce743 involved a full pair of lagging followers.
Do not extend the 750 ms grace period, election window or RPC deadlines.
On native Linux extended local compaction, issue at most four independent
file syncs during one publication barrier. Wait for all calls, account
for each one, close every file and fail the generation on any error.
Keep serial namespace changes, ordered writes, the descriptor barrier,
manifest replacement, directory syncs and cleanup. Additional cost is
up to three open descriptors and four temporary sync workers per voter.
Readers cannot see a partially synchronized generation. The paired
controls were mixed, especially at explicit cap 64. Qualify both caps
again with the same limits. Use serial writes on Darwin. Test filesystems
may require sequential syncs. Test overlapping errors separately.

The first three invalid Linux records in 53245213639 included an
interrupted historical transport experiment and two interrupted candidate
windows. Check the full identity-bound matrix again. Lookup on a returning
leader must use a channel already within the original eight-slot limit.
Even a successful later lookup cannot give a failed interval credit.

A serialized Darwin sweep took 448.17 ms in the stopped C5 cell.
Periodic observation now starts one request per voter independently,
without any retry or deadline adjustment. Reject errors, missing voter
IDs or invalid intervals. Job 164967686267 saw at most 0.374 ms start
skew in the focused Linux check and 164968070137 saw at most 0.728 ms
on Darwin. Both are unscored. Keep the same binding workload, sample
coverage and threshold checks. Do not attribute resource stalls to a
specific device solely from coincident timestamps.
