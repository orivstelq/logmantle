# Changelog

## v2.0.0

* Take up to eight queued appends per turn. A leader with two or more
  live operations can briefly defer a partial queue during replication.
  The budget is one sixteenth of a tick, capped at 4 ms. Set
  append_batch_size to 1 for the previous grouping behavior. Report
  the effective limit in diagnostics.
* Store byte positions and lengths within a verified packed image as
  32-bit values. Raft indexes and application offsets remain 64-bit.

* Initialize fresh voters with immutable packed ranges and a 32 MiB
  retention ceiling. Recognize existing nonextended v2 storage.
  Keep 128 MiB storage behind explicit matching configuration.
* Use a 60 ms tick when omitted. Configure 100 ms to keep the previous
  interval. Preserve synchronous publication and quorum reads.

* Add quorum receipt lookup and separate read and mutation readiness.
* Publish a compacted Raft prefix with retained events, producer state and
  checkpoints. Stream snapshots to lagging voters over peer mTLS.
* Add operator-controlled count and byte retention, online export and
  offline import into a fresh group. Default retention preserves events.
* Require [offline migration](docs/V2-ENGINE.md#backup-upgrade-and-rollback)
  from v1 storage. Mixed-version voter groups are unsupported.

## v1.0.0

- Added an isolated native demo, authenticated local console and recorded failure playback.
- Reduced active segment copying while retaining the version 1 durability barriers.
- Added bounded leader discovery and consumer lag observations.
- Included sample configurations, dependency notices and a CycloneDX SBOM in both archives.

- Added verified, offline three-voter backups and fresh-identity restore.
- Exposed a typed Go stream client and leader-side replication lag.
- Fixed an election catch-up failure when a large suffix becomes committed.
- Hardened local path, certificate and status response handling.

## v0.1.0

Initial experimental engineering release.

- Static three-voter Raft replication with synchronous segmented log publication and recovery.
- Authenticated peer and stream gRPC services, ordered append and fetch, producer retries and consumer checkpoints.
- Explicit initialization, directory locking, storage inspection and bounded shutdown.
- Loopback operator endpoints and Prometheus metrics.
- Deterministic fault simulation, bounded linearizability checking and a Docker Compose demonstration.
