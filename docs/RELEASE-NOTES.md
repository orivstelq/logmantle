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
