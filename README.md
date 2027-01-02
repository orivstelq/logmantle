# Logmantle

## Logmantle v2.0.0

Replicate one ordered event stream on three fixed Raft voters. The
leader confirms a durable quorum and applies a write before replying.
Use a stable producer identity, sequence and payload to reconcile an
interrupted reply. External side effects need their own deduplication.

Start with the [archive guide](docs/V2-USAGE.md) or build from a verified
source revision with Go 1.27.5.

```sh
go install -mod=readonly ./cmd/logmantle
logmantle version
logmantle lab
```

Use the private launcher printed by the lab. The disposable group can
exercise elections and retention. Stop it with Ctrl+C. The [console](docs/LAB.md)
for a live group is read-only. Check [published versions](https://github.com/orivstelq/logmantle/releases)
before choosing a binary. A source version alone does not establish publication.

New voters use packed storage, a 60 ms tick and up to eight already queued
appends per turn. While another proposal awaits quorum, a busy leader can
defer admission by up to 3.75 ms at the default tick. Retention requires
an explicit policy. The normal ceiling
is 32 MiB of payload. An extended group requires explicit settings and fresh
directories on all voters. Existing inline stores remain inline. Follow the
[engine contract](docs/V2-ENGINE.md) for an offline v1 import, ownership
rules and rollback. Keep the original group fenced.

[Operations](docs/OPERATIONS.md) · [Go client](docs/GO-CLIENT.md) ·
[Qualification protocol](docs/CYCLE-6-PROTOCOL.md) · [Evidence register](docs/CYCLE-6-RESULTS.md)

## Released v1.0.0

Logmantle stores one ordered event stream on three fixed Raft
voters. Append binary events, fetch committed pages and record
how far a consumer has processed. The log is bounded at 32 MiB
per voter. There is no automatic retention or compaction.

[Replay a recorded failure](https://orivstelq.github.io/logmantle/demo/) ·
[Download v1.0.0](https://github.com/orivstelq/logmantle/releases/tag/v1.0.0) ·
[Release notes](docs/RELEASE-NOTES.md)

## Run a local cluster

On macOS arm64 or Linux amd64, download the matching archive
and its SHA-256 sidecar into an empty directory. Verify before
extracting. Linux users can substitute `sha256sum -c` for
`shasum -a 256 -c`.

```sh
shasum -a 256 -c logmantle-*.sha256 &&
tar -xzf logmantle-*.tar.gz &&
./logmantle-*/logmantle demo --discard
```

From a clean source checkout with Go 1.27.5 and Git, use
the following commands. Docker is optional.

```sh
git clone --branch v1.0.0 https://github.com/orivstelq/logmantle
cd logmantle
go build -o bin/logmantle ./cmd/logmantle
bin/logmantle demo --discard
```

The foreground process creates private credentials and three
new voter directories, discovers a ready leader, writes three
events and records checkpoint 2. Open the private HTML file
printed in your terminal and follow its link. Inspect offset 2
as hex. Read group `reader` to see one remaining event.

Press Ctrl+C to stop all voters. With `--discard`, only this
invocation's temporary state is removed. Start the command
again for a fresh demo. For a terminal-only check run
`logmantle demo --once --discard`.

![Three local voters and leader-reported follower progress](docs/screenshots/cluster.png)

## Operate your own group

Start with the [configuration reference](docs/CONFIGURATION.md)
and [operator guide](docs/OPERATIONS.md). Separate peer and
client authorities are required. Keep the demo keys isolated.
For a container example see [Compose](docs/COMPOSE.md).

Use the [Go client](docs/GO-CLIENT.md) for deadline-bound
leader discovery and stream operations. See [offline recovery](docs/RECOVERY.md)
for backup, verification and restoration to a new group.
Replay a lost response with
`logmantle sim --scenario lost-reply --seed 42`.
The [simulation guide](docs/SIMULATION.md) explains the trace.

## Client command examples

Pass `--target IP:port --cluster ID --node VOTER --ca FILE --cert FILE --key FILE` to each stream command. The target voter must match the server certificate. Fetch emits protobuf JSON with base64 payloads.

```text
logmantle append <producer> <sequence> <file|->
logmantle fetch <offset> --max-records 64 --max-bytes 262144
logmantle checkpoint commit <group> <offset>
logmantle checkpoint read <group>
```

## Architecture

The single-owner RawNode loop separates bounded client and peer admission from synchronous durable publication and committed application. Operator snapshots and metrics remain on loopback. [Architecture diagram](docs/architecture.mmd) · [Specification](SPEC.md)

## Correctness model

Append success requires quorum durability, commitment and local application. Fetch and checkpoint reads require a quorum-confirmed ReadIndex and application through its index. A lost response can leave a mutation outcome ambiguous. Retry the latest append with its original principal, producer, sequence and payload. The trust model assumes authenticated voters follow Raft. [Invariants and tests](INVARIANTS.md) · [Threat model](THREAT_MODEL.md)

## Verification

```sh
make verify smoke FUZZ_TIME=30s fuzz coverage simulation protocol-check integration security
make release-audit release-build release-verify
```

Release archives use pinned Go, trimmed paths and normalized archive metadata. [Loopback measurements](docs/MEASUREMENTS.md) · [Verification evidence](PROGRESS.md) · [Release notes](docs/RELEASE-NOTES.md)

## Limitations

Per-node storage is limited to 32 MiB live, 32,768 Raft entries, 512 segments and 1 MiB per segment. Log framing, Raft bookkeeping, rejected commands, duplicate retries and checkpoints consume space. Mutation admission reserves 128 entry indexes, 16 segments and 64 KiB for bookkeeping. Repeated elections can exhaust even that reserve.

The public event payload ceiling is 65,280 bytes. A fetch page can contain at most 128 records and 256 KiB of encoded protobuf. Producer and checkpoint tables each hold at most 1,024 identities without eviction. The owner tracks at most 128 operations. Peer connections are bounded at 16, stream connections at 16 and operator HTTP connections at eight per node.

Copy-on-write appends can rewrite up to one active segment. Suffix replacement can temporarily require up to another 32 MiB. The release excludes dynamic membership, multiple partitions, retention, compaction, online snapshots, automatic corruption repair, Kafka compatibility, distributed transactions, exactly-once delivery, Byzantine fault tolerance, Kubernetes and hosted engine infrastructure.

## License

[Apache-2.0](LICENSE)
