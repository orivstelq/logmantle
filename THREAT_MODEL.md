# Threat and failure model

## Version 2 trust boundaries

Peer and client authorities remain separate. Every trusted voter can
participate in Raft and send a snapshot. Transport authentication binds
cluster, sender and recipient. Voters validate the declared snapshot
point, data digest and fixed membership. A compromised voter is outside
the crash fault model. A compromised operator can export retained events
and irreversibly shrink the readable window. Client principal reuse also
grants access to that principal's receipt and checkpoint namespace.

Retention changes visibility. Old data can persist in staged files, backups,
freed blocks and logs until independently reclaimed. A producer digest
can reveal guesses about a low-entropy payload. Protect images and data
directories accordingly. Neither image integrity nor distinct cluster IDs
prevent simultaneous writers to two independent groups. Operators own
source fencing, backup freshness and trust root isolation.

## Common assumptions and v1 limits

A node process owns its data directory and trusts the host, kernel and local storage implementation. Multiple processes sharing one directory are unsupported. Files and directories use owner-only permissions when created. The deployment boundary must prevent untrusted users from replacing data-directory components or access credentials.

Raft assumes crash faults and may face loss, delay, reordering and duplication of messages. Peers are trusted group participants. Peer transport authenticates the expected voter through mutual TLS. A peer holding valid cluster credentials can misbehave beyond the crash-fault model. CRC32C detects accidental corruption, with a finite collision probability, and provides no authenticity.

A process crash stops execution while kernel state can survive. Modeled power loss discards file bytes and namespace updates that have not passed their modeled barriers. The process-crash model can preserve updates visible before synchronization, including a manifest rename. Directory synchronization controls namespace durability separately from file content. The model abstracts away controller defects, filesystem bugs, torn durable sectors, hostile hosts and correlated failures that destroy a majority of durable replicas. An I/O error at a durability boundary leaves an uncertain result and requires stopping the node.

Simulation detects violations within its scheduled transitions and modeled durable views. It excludes Byzantine peers, arbitrary filesystem reordering and corruption that passes all framing and checksum checks. Porcupine verifies bounded histories against the internal sequential specification. A checker timeout or resource-bound result is inconclusive.

Peer traffic uses TLS 1.3 and a configured peer CA. The receiver verifies the claimed sender against the authenticated static voter. The dialer verifies the intended recipient. A valid peer credential gives its holder the trust of that voter. Protect both the CA and peer keys. The supported failure model continues to assume that authenticated voters follow Raft. Endpoint binding defaults in the examples are loopback. The data directory lock is advisory and only coordinates cooperating processes on the supported local filesystems.

The stream listener and peer listener use separate services, certificate identities and CA keys. Authenticated stream principals share access to the whole partition. Principal-scoped producer and checkpoint IDs isolate those namespaces only. A stolen client key permits the holder to act in that principal's namespace. An ambiguous response can follow durable commitment. Keep the client mutation identity stable across retries.

Operator HTTP is loopback-only and intentionally unauthenticated. Local processes can read status and metrics and consume their bounded probe capacity. Host access controls govern this endpoint. Neither operator responses nor structured operational logs contain event payloads, certificates or private keys. TLS key files must be regular files with owner-only permissions. Peer and client listeners cap connections and streams independently. The Go vulnerability scan checks the production executable and reports package and module advisories without filtering results.

The development Compose environment uses distinct seven-day peer and stream authorities. Their signing keys remain in memory during issuance. The stage operation transmits only the targeted voter's leaf credentials, roots and configuration. Runtime credential volumes are read-only and the private client key remains in the private host state directory. The Docker daemon and host operator can access demonstration volumes. Restrict Docker control to trusted operators.

Offline images expose all event and client state to the holder. The expected digest must come from a trusted record of the backup receipt. The image format has no filenames or decompression. Decoding is bounded by the same log and payload ceilings as storage. A verified image can be stale. Authenticity and freshness cannot be inferred from an embedded checksum. The parent directories and their namespace must remain under operator control throughout backup and restore. Do not restore under another live cluster's identity, reuse its certificates, or run two groups with overlapping writers.

Storage opens reject final symlinks and avoid blocking on pipes. Directory locks and file opens must select the same directory. TLS parsing rejects mixed credential files. The loopback status CLI validates the configured voter and basic log bounds before rendering typed JSON. Loopback remains unauthenticated, so status alone cannot prove cluster identity or correctness.

## Browser and demo boundaries

The separate console listens on a random IPv4 loopback port.
Its owner-only launcher transfers a 256-bit random capability
in a fragment. The page removes the fragment and keeps the
value in memory. Each API POST needs that bearer token and the
exact local Origin and Host. The handler rejects query strings
and unknown paths, accepts at most 64 body bytes, bounds open
connections and concurrent work and disables response caching
and framing. No cookies, uploads, remote target parameters,
mutation routes, fault controls or shell commands are exposed.
Static resources are explicitly enumerated. The public site
bundles only static recordings and display code.

Treat the file and browser profile as privileged. A local
process holding the launcher, malicious extension or compromised
host can read the whole stream and this principal's groups.
The console cannot authenticate the loopback status service.
Cluster and voter checks catch mismatches, not a malicious
local process. Stream reads still use mutually authenticated
gRPC. The operator listener checks Host and Origin separately
and never returns payloads. The demo creates new, private
temporary directories and independent peer and client roots.
Only --discard removes that invocation's state. A crash can
leave a launcher or credentials on disk. The capability expires
when the process exits. Inspect leftovers before removal.

## Disposable lab

Only the lab command creates a controller. Its HTTPS-free loopback
launcher uses a random fragment capability and exact host, origin and
bearer checks. A network fault changes six private relay policies at
most. The relay never decrypts peer traffic. Only child handles from
the current lab can be signaled. The controller does not accept paths,
commands, executable names or host process IDs. Closing the controller
removes the generated state directory. Forced controller termination
can leave orphaned resources. The real console, node and public replay
have no lab authority. Imported logs contain observations only.
