# Scope and design evidence

The release unit is one bounded stream on three fixed voters.
These workflow comparisons describe design choices. No Kafka
wire compatibility or cross-product performance is implied.

## Replication and writes

[Redpanda architecture](https://docs.redpanda.com/streaming/current/get-started/architecture/)
describes a Raft group per partition and majority replication.
Its [producer configuration](https://docs.redpanda.com/streaming/current/develop/produce-data/configure-producers/)
distinguishes acknowledgments and disk flush settings. Keep
one group, with no write caching mode. A successful mutation
requires durable quorum replication, local commit and apply.
An isolated former leader can retain its role temporarily.
Only a new ReadIndex round can establish read readiness.

[Kafka design](https://kafka.apache.org/44/design/design/)
explains producer batching, follower fetching, in-sync replicas
and producer sequence checks. Preserve the existing FIFO drain
of up to eight already queued appends. Never delay a lone call
to fill a batch. Keep separate outcomes per sequence. Do not
transplant Kafka ISR elections or offset commit conventions.
Logmantle replicates Raft entries including rejected commands.
Its application offsets count accepted events only.

## Capacity and recovery

[JetStream](https://docs.nats.io/concepts/jetstream) separates
stream persistence from consumer acknowledgment state.
[Message IDs](https://docs.nats.io/reference/jetstream/api/headers/)
provide a time-bounded duplicate window. Logmantle keeps the
last sequence and event per principal and producer instead.
A consumer explicitly records the last processed offset.
Neither delivery acknowledgment nor a checkpoint permits us
to delete an event. A full log must reject writes. Operators
need to see capacity before they run out.

[etcd maintenance](https://etcd.io/docs/v3.6/op-guide/maintenance/)
shows why Raft truncation requires a persisted snapshot and a
way to install it on lagging followers. Our offline recovery
image requires three stopped, agreeing logs. It preserves the
entire history. It cannot reclaim capacity or install on an
online voter. Keep prefix replay, election headroom and the
32 MiB bound. Online compaction needs crash-tested replacement
of Raft state, event storage, producer receipts and checkpoint
tables together. Even then, expiring events would require an
explicit retention policy and a first-readable-offset contract.

## Operator workflows

The [Console topic screenshot](https://docs.redpanda.com/current/console/_images/topic.png)
places message selection near topic information. The
[Console guide](https://docs.redpanda.com/streaming/current/console/)
connects inspection with consumer offsets. Keep offset search
and a nearby byte inspector. Omit topic management, arbitrary
filters, group resets and identity enumeration. Compute lag
only within a compatible authorized observation.

The [etcdctl status table](https://etcd.io/docs/v3.7/tasks/operator/how-to-check-cluster-status/)
distinguishes term, leader and applied index. Adopt a fixed
three-row table with separate readiness probes, observed times
and leader-reported match indexes. Keep recovery evidence apart
from live status. Use a native command for a disposable cluster
and separate instructions for manual TLS and Compose. Public
playback reads immutable fixture data and needs no credentials.
