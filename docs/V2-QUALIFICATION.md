# Cycle 1 verification map

The contract is in [V2-ENGINE.md](V2-ENGINE.md). The earlier
[invariant map](../INVARIANTS.md) still covers vote persistence,
Ready ordering, application, admission and authentication. These
checks extend it for the new paths.

| Rule | Implementation | Verification and failure boundary |
| --- | --- | --- |
| INV-20 | consensus.streamState and readBarrier, nodehost.streamServer, client | TestNetworkReceiptAtCapacity loses an append reply, fills the stream, distinguishes readiness and checks a follower. TestV2LostGroupReconciliation loses the leader between grouped replication and the response. TestThreeVoterClientRecovery covers the SDK. |
| INV-21 | storage.Store.Save, publish and recovery | TestV2AppendCrash injects a short frame write, frame sync error, manifest create, write, sync, rename and directory sync failures. Reopen both the process and power loss views. TestV2MissingImageAndDiskFull checks a missing selected file and ENOSPC. |
| INV-22 | storage.Store.Compact and Install, consensus.handleReady, maybeCompact | TestSnapshotFaultMatrix checks image create, short write, sync, directory sync, manifest create, short write, sync, rename, publication sync, removal and final sync. Compact and install with a suffix also fault segment create, write and sync. Accept only an intact previous or successor generation with the durable vote. |
| INV-23 | peer.Transport.Install, nodehost.Host.run and consensus.Node.ReportSnapshot | TestAuthenticatedPeerSnapshotInterruptions checks framing and rejection. TestNetworkSnapshotCatchup rejoins a voter after four compactions. TestOfflineAcrossCompactions checks the anchor term, stale install rejection, restarts and reelection. |
| INV-24 | consensus.streamState.trim, sim model and client error mapping | TestTurnoverCampaign compares payloads, offsets and receipts against an independent complete history through changing limits and repeated elections. TestV2LostGroupReconciliation checks an overlapping policy change and fetch. The retention scenario checks expired reads and old checkpoints. |
| INV-25 | recovery.Backup, Online, Verify and Restore | TestNetworkOnlineRestore backs up during writes, checks operator authorization and restores a bounded window. TestMigrateAndElect, TestInterruptedInstall, TestConcurrentRestorePublishesOnce and TestMigrationCLI cover fresh publication, interruption, races and v1 fixtures. |

The filesystem injection matrix models two visibility outcomes. It does
not establish physical power-loss behavior on any storage controller.
The checker uses the independent event history for semantic comparisons.
Snapshot generation and recovery share the production codec. A Porcupine
timeout is inconclusive and cannot count as success.

## Local checks

Run from the repository root on a native Go development machine.

```sh
make verify
make smoke simulation integration protocol-check security release-audit
make fuzz
LOGMANTLE_CAMPAIGN_SEEDS=128 go test -count=1 -run '^TestTurnoverCampaign$' ./internal/consensus
```

The local campaign used 128 seeds of 128 appends, with fresh checks of
the latest receipt and readable range after each append. It restarted
all voters every eleven operations starting at operation zero. The
deterministic suite includes 25 scenarios and explicit crash witnesses.

## Publication model

[Publication.tla](model/Publication.tla) and [Publication.cfg](model/Publication.cfg)
exercise incomplete stages, sealed generations, crash selection, applied
state, retained offsets and garbage collection. TLC 1.8.0 on Java 21 with
one worker, seed 42 and Max equal to 5 generated 51,717 states. It visited
22,102 distinct states to depth 38, emptied the queue and found no safety
violation. Each commit represents one event. This bounded abstraction
omits elections, transport, filesystem internals and real payloads. It
cannot establish implementation equivalence, progress or unbounded safety.

## Native measurement method

```sh
make smoke
go run ./tools/benchmark -binary bin/logmantle -workload matrix -append-batch-size 8
go run ./tools/benchmark -binary bin/logmantle -workload turnover -append-batch-size 8
```

Run each command five times and save each JSON result separately. Use
three fresh local voters, mTLS, native file and directory Sync, and
GOMAXPROCS=3. Each matrix cell warms up with eight calls then measures
128 attempts without retry. Payload sizes are 128, 1024 and 16384 bytes
with 1, 4, 16 and 64 producers sharing up to eight connections. The v1
comparison used the same timed loop built against v1. The v2 harness
also samples status counters outside the timing window. Turnover uses
1 KiB, 16 producers, at most 16 retained events and 32 KiB, with a
snapshot threshold of 32. It kills the disposable leader after writes,
waits for readiness and checks the acknowledged tail on the successor.

The shared Apple M2 trials used Go 1.27.5 and macOS 27.3. At 1 KiB and
16 producers the median rate was 41.37 appends/s on v1.0.0 and 51.02
on ea03a7b. The respective single-producer median trial p95 values were
75.36 and 69.00 ms. With turnover the candidate reached 30.92 appends/s,
2.16 times the payload in average voter writes and 1,459 ms median
failover. A separate 2,048-call test retaining 8 MiB with 16 KiB events
sampled 304 MiB across the voters. These short tests shared the machine
with other development activity. They miss the throughput, latency,
failover and larger-window memory objectives. Small messages can exceed
the amplification target even without compaction.

The legacy benchmark client also completed 3,840 operations on v2
across six groups. It exercised append, duplicate retry, fetch, checkpoint
commit and checkpoint read with expiration disabled. It cannot resolve
the new receipt and expiration details.

A temporary 64 MiB Go soft limit per process still yielded 261 to
271 MiB aggregate RSS in three larger-window trials. At 48 MiB two
trials completed at 64 to 70 appends/s. A third reported 42 unknown
outcomes after client deadlines. The failed trial is excluded from
the primary matrix and retained as separate evidence. No memory setting
was installed as a default.

Before release, repeat isolated measurements against the final binary,
stress full live sets and overlapping exports, and qualify additional
native platforms. Persistent streaming for ordinary Raft traffic has
only a heartbeat comparison. Keep unary delivery until reconnect,
partition and slow-peer behavior have comparable evidence.
