# Correctness invariants

The [v2 verification map](docs/V2-QUALIFICATION.md) connects INV-20
through INV-25 with code and tests. The original prefix rules apply to
the image and committed suffix together after a v2 compaction.

| ID | Requirement | Status and evidence |
| --- | --- | --- |
| INV-01 | Append success implies quorum durability, commitment and application. | Verified by TestBootstrapElectionReplicationAndRead, TestFollowerSyncFailureDoesNotReleaseReplicationAck and TestCommittedCrashBoundaries. |
| INV-02 | Committed entries cannot be overwritten. | Storage verified by TestStoreSuffixReplacement and TestCrashPublication. Raft verified by TestQuorumLossAndConflictingSuffix. |
| INV-03 | Only committed events may be returned. | Verified by TestQuorumLossAndConflictingSuffix and TestCommittedCrashBoundaries. |
| INV-04 | Logical offsets are monotonic and identify a single committed event. | Verified by TestBootstrapElectionReplicationAndRead and TestQuorumLossAndConflictingSuffix. |
| INV-05 | Recovery preserves acknowledged events within the documented failure model. | Storage verified by TestCrashPublication, TestProcessCrashAfterManifestRename and TestTailTruncationFailure. Raft verified by TestBootstrapElectionReplicationAndRead and TestCommittedCrashBoundaries. |
| INV-06 | Detected corruption cannot be accepted as committed data. | Storage verified by TestRecoveryRejectsCorruption and FuzzDecodeRecord. |
| INV-07 | A node without quorum cannot acknowledge a new write. | Verified by TestQuorumLossAndConflictingSuffix and TestFollowerSyncFailureDoesNotReleaseReplicationAck. |
| INV-08 | A linearizable read requires the quorum-confirmed read barrier and sufficient application. | Verified by TestReadBarrierCorrelationAndApplication, TestBootstrapElectionReplicationAndRead and TestQuorumLossAndConflictingSuffix. |
| INV-09 | Reject oversized inputs before unbounded allocation or queue growth. | Config covered by TestDecode/max_bytes and TestDecode/oversized. Storage covered by TestStoreBounds and TestRecoveryRejectsCorruption. Client bounds covered by TestOperationBoundsAndCancellation and TestAppendCommandBoundary. |
| INV-10 | Equivalent simulator inputs yield equivalent normalized results. | Verified by TestNormalizedReplay and TestBoundedFailureReport. |
| INV-11 | Observed operation histories admit a legal sequential ordering, with optional effects for ambiguous appends. | Verified by TestHistoryModel, TestHistoryBoundsAreInconclusive, TestRegressionScenarios and TestGeneratedSeeds. |
| INV-12 | Only the authenticated voter for the configured cluster can submit peer frames with that voter ID. | TestAuthenticatedPeerFramingAndBackpressure. |
| INV-13 | The executable acquires exclusive directory ownership and normal startup never bootstraps missing or empty storage. | TestMissingStorageAndDirectoryOwnership and TestProcessElectionAndLockRecovery. |
| INV-14 | Recoverable peer delivery failures cannot stop healthy consensus owners. | TestOutboundBackpressureIsRecoverable, TestNetworkReplicationLossAndRestoration and TestNetworkPartitions. |

`TestAppendBatchSize` checks the default of eight, the allowed range and invalid TOML values. `TestAppendBatchBoundAndSnapshot` checks the configured owner turn limit, FIFO order and individual deadlines (INV-09). `TestNetworkQueuedAppends` checks the default and enabled drain behavior, expiration, retry offsets and read and checkpoint boundaries (INV-04, INV-08, INV-15). `TestBatchSyncFailureStopsBeforeSend` injects a leader sync failure before replication and checks that every ticket has an unknown outcome (INV-01, INV-07).

The fault model excludes Byzantine consensus, malicious disk edits with recomputed checksums and undetected hardware failures. See THREAT_MODEL.md.

## Transition evidence

| IDs | Simulator check | Representative scenarios |
| --- | --- | --- |
| INV-01, INV-07 | Granted vote durability, append release ordering and a quorum of identical durable records at successful completion. | leader-before-quorum, leader-after-quorum, leader-before-response, majority-partition, follower-sync-failure, leader-sync-failure, quorum-restoration |
| INV-02, INV-05 | Previously observed durable commits cannot regress. Every newly observed committed prefix agrees with prior prefixes. | conflicting-suffix, partition-healing, repeated-crashes, torn-tail |
| INV-03, INV-04 | Applied events exactly match normal entries in the durable committed prefix and their one-based logical offsets. | healthy, minority-partition, reordered-messages, duplicate-messages, concurrent-history |
| INV-06 | Inspect fails with a corruption diagnostic and the corrupted node cannot reopen. | committed-corruption |
| INV-08 | Read receipts match a delivered heartbeat response for the request term and a sufficient applied index. | read-leadership-transition, concurrent-history |
| INV-09 | Scheduler transitions, queued packets, client slots and history limits are enforced. | TestBoundedFailureReport, TestHistoryBoundsAreInconclusive, TestOperationBoundsAndCancellation |

| Additional invariant | Verification |
| --- | --- |
| INV-15. Duplicate and rejected mutations and checkpoints do not allocate event offsets. Producer receipts and monotone checkpoints survive replay. | TestBaselineFixtureRecoveryAndCompatibleExtension, TestStreamCapacityAndPagination, TestNetworkStreamOperations and stream-mutations. |
| INV-16. Client principals are scoped by their authenticated certificate. Client credentials cannot submit peer frames. | TestNetworkClientTrustIsolation and TestNetworkStreamOperations. |
| INV-17. Mutations reserve bounded storage for Raft bookkeeping and fail explicitly before exceeding the admission ceiling. | TestLogCapacityPreservesBookkeeping and TestStoreBounds. |

The expanded Porcupine model covers producer retries, checkpoint transitions, bounded fetches and optional effects of ambiguous mutations. TestStreamHistoryRejectsImpossibleResults checks counterexamples for the added state transitions.

| Operator invariant | Verification |
| --- | --- |
| INV-18. Health, readiness and metrics use owner-safe observations. Readiness probes require a new quorum barrier. | TestProcessStreamLifecycleAndMetrics and the race suite. |
| INV-19. Process shutdown releases directory ownership and ends pending work without requiring network progress. | TestProcessStreamLifecycleAndMetrics, TestProcessElectionAndLockRecovery and TestNetworkShutdownWithSaturatedAdmission. |

The Compose acceptance command `make demo-verify` exercises INV-01 through INV-08 and INV-12 through INV-19 across authenticated inter-container replication, certificate rejection, process termination, original-volume recovery and quorum restoration. `TestProvisionedIdentitiesAndPermissions` verifies the generated voter configuration, certificate identities, usages, distinct authorities and key permissions.

## Candidate code review

| Invariants | Candidate review and evidence |
| --- | --- |
| INV-01, INV-02, INV-03, INV-04, INV-05, INV-06 | Store.Save rejects conflicting committed bytes and publishes the manifest before the Ready batch releases messages. Applied events originate from ordered durable committed entries. Storage crash, checksum, replacement and legacy recovery tests cover these transitions. |
| INV-07, INV-08, INV-11 | Append completion follows apply. ReadIndex uses term and sequence correlation and resolves only once the applied index reaches the recorded barrier. Quorum-loss process and Compose tests and Porcupine histories exercise these outcomes. |
| INV-09, INV-12, INV-14, INV-16, INV-17 | Message framing is size-bounded before decoding. Canonical frames and peer identity must pass before RawNode. Stream credentials use a separate authority. Mutation admission reserves storage and transport pressure cannot stop the owner. Peer fuzzing, credential rejection, capacity and queue tests cover these paths. |
| INV-10, INV-15 | Deterministic campaigns, replay inputs and bounded histories remain reproducible. Replicated producer retries and checkpoints are covered by stream-mutations, legacy recovery and Compose failover verification. |
| INV-13, INV-18, INV-19 | Startup locks the original directory and requires existing published state. Readiness checks quorum, while operator status uses the atomic owner snapshot. Shutdown bounds client and peer cleanup. Independent process tests cover shutdown with outstanding work and missing or duplicate ownership. |

A timeout after possible mutation admission leaves an ambiguous result. Deterministic campaigns and modeled power loss exercise the listed invariants within the declared failure model.

| Additional invariant | Boundary and executable evidence |
| --- | --- |
| A healthy node can apply a committed suffix larger than 128 batches without losing its original order. | TestElectionCommitsLongUnappliedSuffix restores 130 large prior-term entries, elects and checks all voters. TestLeaderRejectsImpossibleSuccessfulAppendResponse rejects a peer claiming an index beyond the leader log. |
| Backup cannot silently choose a lagging voter or erase unresolved entries. | TestMigrateAndElect and TestRejectUnresolvedOrDivergentVoter require simultaneous ownership, a common committed prefix, three distinct IDs and intact tails. |
| Restore exposes only a complete group and preserves receipt, checkpoint and event semantics across identities. | TestInterruptedInstall fails the second voter in the production restore path. TestConcurrentRestorePublishesOnce races two complete installations. TestMigrateAndElect elects, reads, retries and appends using the restored group. |
| Integrity and semantic validity are separate checks. | TestImageRejectMalformedFrames, FuzzDecodeImage and TestRejectInvalidCommittedCommandWithValidChecksums exercise structural damage, wrong lengths and correctly checksummed invalid commands. |
| No application-level resend follows a lost acknowledgement. | TestThreeVoterClientRecovery drops a committed response, exercises failover, and checks the original offset after an explicit identical retry. |

## Candidate evidence

TestEarlyRotationCrash checks INV-01, INV-05 and INV-06 at
segment creation, synchronization and manifest publication.
TestFrameEvidence binds simulator steps to the actual trace.
The capacity and manifest-interruption scenarios exercise
INV-17 and INV-01 with the real store. The lost-reply history
requires a duplicate receipt and one event after restart.
TestNetworkStreamOperations now waits for a current-term read
barrier and applied participant convergence before exercising
mutations. A fresh read cannot prevent subsequent quorum loss.

TestNetworkQuorumChangeAfterAdmission checks INV-07 after an
actual barrier, before the proposal can replicate. It requires
an unknown outcome on leadership loss. TestPrincipalIsolationAndUncertainCheckpoint
rejects regression after an observed ambiguous checkpoint and
cross-principal receipts. TestBundledRecordings replays all
three published traces using the native checker. TestConsoleBoundary
rejects foreign authorities and origins, unauthenticated data
requests, invalid groups, oversized inputs and mutation paths.

## Cycle 1 obligations before changing storage

The ownership and verification tables above remain binding. These additions
are acceptance criteria. A new path needs its own evidence.

| ID | Owner | Obligation and intended check |
| --- | --- | --- |
| INV-20 | consensus, nodehost, client | Only the current leader may resolve a receipt after ReadIndex and application. Bind certificate principal, producer, sequence, length and SHA-256. Test lost response, conflict, supersession, partition and capacity. |
| INV-21 | storage | A synchronized manifest MUST select exactly one complete snapshot and WAL extent. Neither complete nor torn unpublished appends count. Fault each write, sync, rename and unlink, then reopen both crash views. |
| INV-22 | storage, consensus | The snapshot term and fixed configuration anchor the first suffix index. HardState term and commit MUST NOT decrease. A vote cannot change within a term. Reopen and install must replay only committed suffix entries. |
| INV-23 | peer, nodehost | Authenticate source, destination and cluster, bound staging, verify all bytes and finish durable installation before reporting success. Test interruption, stale delivery and an offline voter. |
| INV-24 | consensus, sim | Only replicated decisions expire a prefix. High-water and checkpoints never retreat, identities never recycle, and expired payloads do not erase latest receipts. Compare to a full-history reference model. |
| INV-25 | recovery | A backup identifies one applied point. Restore MUST verify the trusted digest and publish only under a different fenced identity, preserving application state. Test interruption and refuse ambiguous source logs. |

INV-05 covers events still within the replicated retention policy. Expiration
requires explicit operator consent. Storage reclamation alone MUST NOT change
read visibility. No commit-only sync exception is permitted. Readiness MUST
distinguish a failed barrier from storage pressure. Recovery of missing voter
media MUST NOT guess a term or vote.

## Cycle 2 instrumentation

Storage owns exact segment extents, removal counters and sync timing.
INV-21 and INV-22 still require the manifest barrier before collection.
Compact reads the suffix under the exclusive lock using the same validated
segment reader as recovery. TestSnapshotFaultMatrix checks both visibility
outcomes. Metrics are process-local and carry no recovery authority.
TestLifecycleMeters checks units, restart and bounded dimensions.
INV-20 and INV-24 require the simulator to verify an expired duplicate
against its original witnessed entry and the independent history.
The receipt-after-restart and retained-leader-loss scenarios exercise this.

## Local suffix reuse and observations

The storage mutex owns a compaction from suffix verification through
manifest publication. Verify every frame and the complete published
file length. Only local compaction may retain full extents from the
previous synchronized generation. Rewrite the partial first extent.
A validation buffer never escapes to a caller. Public Entries results
own their bytes. Install takes all bytes from the incoming snapshot and
suffix. Sync the image, new files, directory and manifest before retiring
anything. Stop on a persistence error. Recovery follows the selected
manifest, checks the anchor and every referenced extent, and never
repairs a bad checksum by discarding a committed record.

TestExtentIO, TestCompactionSuffixExtent, TestSharedSuffixRecovery and
TestSharedExtentOwnership cover these rules. TestBatchSyncFailureStopsBeforeSend
and TestReadBarrierCorrelationAndApplication retain the owner boundaries.
Process counters are observations only. They restart at zero. TestLifecycleMeters
checks units and TestVoterSample rejects an incomplete group. The driver
owns a separate observation history. TestTrialRecovery checks receipt
reconciliation after retention and restart with a native test executable.

### Grouped local proposals

With two live clients and proposals awaiting quorum the owner may
defer a partial inbox once per term and last index. This MUST NOT renew
on packets, timer wakes, cancellation or spurious queue notifications.
The budget is min(tick/16, 4 ms). Serial mode, no pending work and
single-operation rounds bypass this gate. TestAdmissionRound covers the
deadline, progress, cancellation count and role changes. No admitted
write can be withdrawn because a caller canceled.

The host owner MUST split at the first intervening control, the configured
count or the encoded byte ceiling. Each admitted append retains its own
entry and ticket. A local MsgProp rejection completes every reservation
in the group with the proposal error. A failed persistence step MUST stop
the voter before dependent sends. A caller without a durable reply still
needs receipt reconciliation. TestGroupedProposalBoundary checks FIFO
application, peer fanout and a power-loss restart after failed sync.
TestNetworkQueuedAppends and TestBatchSyncFailureStopsBeforeSend cover
the host boundary.

### Packed publication and stalled owners

TestPortableSeal checks both the portable checksum and the image recovered
through the packed descriptor. Only the final producer and checkpoint
part can close the local stream. Missing or repeated finalization and
trailing parts MUST fail before publishing a new manifest.
TestPackedPublicationInterruptions covers both generation writers with
and without simulated power loss. FuzzPackedPayloadLocations compares
reconstructed bytes at high Raft indexes, across group boundaries and
for empty payloads. The bounded offsets never narrow Raft indexes.
TestCapacityWitness and the independent allocation observer distinguish
pinned files from space available after final close.

TestStalledOwnerReceiptBarrier holds back Ready processing across the
observed long sync interval. No pending write may receive success from
a stale owner. After recovery a receipt lookup requires a quorum read and
the applied barrier. Repeating the same request after a confirmed write
must return its original offset. A later high water alone proves nothing
about any individual uncertain offset.
