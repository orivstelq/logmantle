# Operator guide

## Version 2 operations

Check the actual tick interval and storage mode in status diagnostics
on every voter. The v2 defaults are 60 ms, up to eight already waiting
appends per turn and packed storage on fresh initialization. Check
AppendLimit alongside TickMS, Packed and Extended. Pin append_batch_size
to 1 for serial turns. A rising queue peak alongside slow syncs calls
for reduced offered load and a storage latency check. A successful
retry must preserve the original offset. Stop and reconcile uncertain
results before switching groups.
Existing inline directories still open inline. For a group previously
running at 100 ms, configure that value explicitly before restart if you
need to keep it. Never mix storage modes. Review tick delay, peer RTT,
sync duration and leadership changes together. An extended admission
pause ends after 750 ms even if the voter is still behind. Inspect
`ExpiredFrom`, `ExpiredAt` and `ExpiredOverrunNS` for the last expiry.
Watch for repeated installs and check retained bytes after convergence.

Check [startup and probes](V2-ENGINE.md#transfer-and-operator-signals)
before routing requests. A failed /readyz with successful /read-readyz
permits receipt reconciliation while writes face pressure. Check retained
bytes, offsets, WAL usage, owner health and voter progress. Failing read
probes can indicate an election, lost quorum or a stalled owner. Do not
initialize replacement voters to clear a probe. Follow the [backup and
restore procedure](V2-ENGINE.md#backup-upgrade-and-rollback).

## Provision and start

Decide the cluster identifier, voter IDs, literal IP endpoints and storage paths before initialization. Use distinct peer and stream authorities. See the [configuration reference](CONFIGURATION.md) for required certificate identities. Each voter must use a directory on a local filesystem with reliable synchronization and locking.

Initialize each new voter once with `logmantle node init --file node.toml`. Start a previously initialized voter with `logmantle node run --file node.toml`. Startup fails when a required manifest or segment is missing, identity differs, or another process owns the directory. Changing addresses or certificate paths requires a restart. Membership remains fixed.

## Inspect and operate

The loopback status response samples runtime counters on demand. The
heap, stack and released memory fields overlap. Use process measurements
for RSS. In Diagnostics, LastSlowSync records the most recent observed
sync over 25 ms as Unix nanoseconds and duration in nanoseconds.
LongestSlowSync adds the target of the longest such observation since
process start. Read its three numbers as observation time, duration and
target (1 WAL, 2 manifest, 3 snapshot, 4 directory, 5 other). Zero means
no observation. A missing field on an older binary is unavailable.
For a group of Linux extended parts, timings cover each file's own
sync and are reported together after the barrier. Never sum these
overlapping durations. Correlate them with turn age, term changes and
the per-target histogram. A stall alone cannot establish the outcome
of a write. Reconcile the exact producer, sequence and payload.

Use `logmantle node status --file node.toml` to inspect lifecycle state, term, known leader, durable commit, applied index, event high-water mark and capacity. On the leader, Followers gives each follower ID, acknowledged match index and lag in Raft entries relative to the durable last index. The Prometheus gauge logmantle_raft_replication_lag_entries uses a fixed voter label. These counts include bookkeeping and uncommitted entries. A follower can be healthy while refusing leader operations. Readiness performs a bounded quorum read. Use `/metrics` on the loopback operator endpoint for operation latency and admission, peer queue and delivery, storage synchronization and capacity metrics.

Pass `--target`, `--cluster`, `--node`, `--ca`, `--cert` and `--key` to the client. Use the reported voter hint after a not-leader response. Use the original principal, producer, sequence and payload when retrying a mutation whose result is uncertain. A transport timeout may follow durable commitment. Checkpoints store acknowledged consumer progress in the log.

## Stop and recover

Send SIGTERM or SIGINT and allow the process to stop. A four-second outer deadline bounds shutdown. An admitted mutation without a receipt may have committed. Restart with the original configuration identity and directory. Use `logmantle storage inspect <directory>` on stopped storage. A missing or corrupt referenced record requires investigation. The executable does not repair corruption or bootstrap replacement voters.

The [Compose guide](COMPOSE.md) covers the disposable demonstration. Keep demonstration certificates and data separate from operational material.

## Verify release artifacts

Use the release tag for the source checkout. Match the archive to its source revision and inspect the reported version. Verify each downloaded archive against its SHA-256 sidecar before extracting it. Run the version, configuration validation and healthy simulation checks in the archive's usage guide.

The [verification workflow](../.github/workflows/verify.yml) runs native Linux amd64 and macOS arm64 verification, browser checks and the Linux Compose demonstration. From the same source revision, run `make release-audit release-build release-verify TARGET=darwin/arm64` on native Darwin arm64. Set `TARGET=linux/amd64` on native Linux amd64. Set `DIST` to a separate directory when rebuilding an archive for byte comparison.

See the [release notes](RELEASE-NOTES.md) for the supported scope and supported archive targets.

For controlled migration, read [offline backup and restore](RECOVERY.md). The [release notes](RELEASE-NOTES.md) include the rolling restart order.

## Local console

Run the console on the host with the three operator listeners.
All three config files must describe the same cluster, in voter
ID order. Supply a separate stream client identity. The CLI
reads the configured addresses. It does not use the voter keys
to inspect events. Use explicit, dialable stream addresses.

```sh
logmantle console node1.toml node2.toml node3.toml \
  --ca client/stream-ca.pem --cert client/stream.pem \
  --key client/stream-key.pem
```

Open the printed HTML file and follow the link. The launcher
is private. Reopen it after a page refresh. Ctrl+C stops the
console without stopping operational voters.

Cluster polls each local endpoint separately every five seconds.
Status indicates reachability. Ready requires the leader's
fresh quorum check and space for a maximum mutation. A leader
may step down between probes. A failed observation immediately
invalidates readiness. Samples older than ten seconds are stale.
Match and lag reflect one leader's knowledge of replication.
They cannot establish follower application or a global snapshot.

Stream uses authenticated Fetch. The next page starts at the
server's next offset. Base64 and hex preserve arbitrary bytes.
Consumers reads one named group in the client principal's
namespace. Its lag uses [bracketed reads](GO-CLIENT.md).
Failures shows only [recorded transitions](SIMULATION.md).

Plan to stop writing before any admission ceiling. Include
retries, rejected commands and checkpoints when sizing. Stop
producers, reconcile unknown outcomes and make a verified
offline backup while the group can still elect a leader.
There is no supported in-place way to free log capacity.
An I/O error stops a voter. Preserve its disk and investigate
the cause before restart. Never delete segments to make room.
