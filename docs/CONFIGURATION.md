# Configuration reference

See the [v2 settings](V2-ENGINE.md#operation-and-limits) for byte caps and
automatic compaction thresholds. Retention is a replicated operation.
Do not set a retention clock or policy in a local configuration file.

The input is strict TOML, limited to 16 KiB. Unknown keys are rejected. The identity fields are required. The runtime section is required to initialize or run a voter. Paths are interpreted relative to the process working directory unless absolute.

| Setting | Requirement or default |
| --- | --- |
| `cluster_id` | 1 to 64 lowercase ASCII letters, digits or hyphens |
| `node_id` | Stable voter ID 1, 2 or 3 |
| `runtime.data_dir` | Durable data directory with an existing parent |
| `runtime.peer_listen` | Literal IP:port for inbound peer traffic |
| `runtime.peers` | Exactly three distinct voter IDs and literal dial addresses |
| `runtime.peer_tls` | Required `ca`, `cert`, `key` file paths |
| `runtime.append_batch_size` | Default 8 in v2, range 1 to 64. Default 1 in v1, range 1 to 8. |
| `runtime.snapshot_entries` | V2 only. Omit or set zero for 4,096, otherwise 1 through 16,384 |
| `runtime.packed_snapshots` | Omit for packed initialization and automatic recognition of existing nonextended v2 formats. Explicit false initializes inline. A conflicting setting prevents startup. |
| `runtime.extended_window` | Default false. Requires explicit packed snapshots and identical mode on all voters. |
| `runtime.operator_principal` | V2 only. Exact stream identity for export and policy changes. Omit to disable |
| `runtime.tick_ms` | Default 60, range 20 to 1,000 |
| `runtime.peer_timeout_ms` | Default 500, range 50 to 3,000 |
| `runtime.peer_queue` | Default 16, range 1 to 64 packets |
| `runtime.peer_connections` | Default 8, range 2 to 16 |
| `runtime.client_listen` | Optional separate literal IP:port |
| `runtime.client_tls` | Required with client listener, `ca`, `cert`, `key` |
| `runtime.client_connections` | Default 8 when enabled, range 1 to 16 |
| `runtime.operator_listen` | Loopback IP:port, default 127.0.0.1:7900 plus the voter ID |

To pin the v2 default, add `append_batch_size = 8` under `[runtime]` on each voter. The owner takes at most that many consecutive appends already in the queue. With at least two active operations and an uncommitted proposal, the leader can defer a partial queue once per term and log position. The budget is one sixteenth of a tick, at most 4 ms. A full queue or quorum completion can end it sooner. The first write has no such wait. Reads and checkpoint writes end a batch. Each append keeps its own deadline and result. Set the value to 1 to drain after each append. The setting takes effect at startup and does not change stored data.

The peer and client authorities must use separate keys. TLS key files must be private regular files. The certificate namespace uses the lowercase hex SHA-256 of the cluster identifier split into two 32-character DNS labels followed by `.logmantle.invalid`.

| Certificate | Sole DNS SAN | Extended key usage |
| --- | --- | --- |
| Peer voter N | `node-N.peer.<namespace>` | Client authentication and server authentication |
| Stream server N | `node-N.stream.<namespace>` | Server authentication |
| Stream principal P | `client-P.stream.<namespace>` | Client authentication |

The principal consists of 1 to 48 lowercase letters, digits or hyphens and cannot end in a hyphen. The archive includes node1.toml, node2.toml and node3.toml. In the source tree these files live in examples/. SPEC.md in the source root defines the storage and protocol limits.
