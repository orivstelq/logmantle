# Changelog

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
