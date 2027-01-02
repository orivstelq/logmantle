# Logmantle v2.0.0

Version 2 adds retention by offset, portable snapshots, producer receipt
lookup and a disposable operator lab. New voters publish immutable packed
extents. A generation stays readable while a backup or transfer pins it.
Startup rejects an incompatible explicit format. The fixed three-voter
membership, synchronous persistence and applied read barrier remain.

| Starting point | Supported path | Return path |
| --- | --- | --- |
| v1 | Fence all writers, stop every voter, verify an offline export and import into a fresh identity. | Retain the stopped original. After cutover reconcile new writes and checkpoints before any switch. |
| v2 inline | Continue inline or restore a verified portable backup to a compatible fresh group. | Preserve the original directories. Never point an old executable at new storage. |
| Packed 32 MiB | Recognize the current manifest and use matching options on every voter. | Restore a verified backup to an isolated compatible group. |
| Extended | Enable packed and extended settings together on a fresh group. | Keep an extended-capable binary and compatible backups. |

Standalone extended voters default to a 52 MiB Go memory target per voter.
An explicit GOMEMLIMIT takes precedence. Monitor RSS and collection work
during compaction. This soft target does not limit retained bytes.

Omitted settings select a 60 ms tick and a maximum of eight already
queued appends. During an outstanding replication round with multiple
operations the leader may defer a partial queue for up to 3.75 ms at
the default tick. Explicit 100 ms and one preserve the previous scheduling
settings. There is no automatic expiration. Inline rewrites can consume
considerably more memory and disk bandwidth. Read the [engine guide](V2-ENGINE.md)
and [archive instructions](V2-USAGE.md) before cutover. Use
[hosted evidence](CYCLE-6-RESULTS.md) only for the recorded configurations.

# Logmantle v1.0.0

This revision adds offline backup and restore for a fixed three-voter group. It includes a public Go client, leader-side follower progress and a fix for elections that commit a long previous-term suffix. The segmented storage and authenticated stream protocols remain compatible with v0.1.0.

Before upgrading, check that certificate and CA files contain only PEM certificates and that the private key file contains one unencrypted key. The runtime rejects special files, symbolic links as final credential or log path components, and ambiguous data directory paths. PEM chains are bounded at 16 certificates. Resolve configuration errors before rolling another voter.

For rolling restart, stop one follower, replace the binary, restart with its original ID, disk and credentials, and check that the leader's match index catches up. Repeat with the other follower. Restart the leader last and wait for election and quorum readiness. Preserve read and write deadlines during leadership changes, and resolve unknown append results using the original request. To revert the binary before using new client tooling, restart one voter at a time with v0.1.0 under the same storage assumptions. Never restore a backup over a live or existing voter.

See [recovery](RECOVERY.md), [Go client integration](GO-CLIENT.md) and [operations](OPERATIONS.md) for worked procedures. Online compaction, dynamic membership and single-survivor recovery remain unsupported. Release status and available binaries are recorded on the project's release page.

Use `./logmantle demo --discard` for a disposable cluster, or
`./logmantle demo --once --discard` for a terminal check. Open
the generated private launcher on the same machine. To inspect
the sample retry without a cluster, run
`./logmantle sim --scenario lost-reply --seed 42`.

Segment rotation starts earlier without changing format 1.
The 32 MiB ceiling includes commands that do not add events.
The system rejects further mutations at its reserve. Offline
migration preserves log consumption. Plan a bounded workload.

Operator requests now require the configured numeric address
in the Host header. Use a direct loopback connection. Older
voters omit the cluster response header, so their rows remain
unavailable in the console during an upgrade. Remove the
optional append_batch_size setting before reverting to v0.1.0.
The four stream RPCs and mutation encodings are unchanged.
