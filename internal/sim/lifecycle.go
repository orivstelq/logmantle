package sim

import (
	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3/raftpb"
)

func manifestInterruption(s *simulation) {
	s.elect(1)
	s.requireOffset(s.append(1, "before interruption"), 1)
	s.phase("interrupt-publication", 1, func() {
		s.disks[1].Arm(faultfs.Fault{Operation: faultfs.DirectorySync, Prefix: "node", Skip: 1})
	})
	sent := s.sent
	s.require(s.append(1, "unpublished"), unknown)
	s.expect(s.nodes[1] == nil && s.sent == sent, "INV-01", "released a message before publication")
	s.elect(2)
	s.requireOffset(s.append(2, "replacement"), 2)
	s.restart(1)
	s.heartbeat(2, 3)
	s.requireValue(s.read(2, 1), "before interruption")
	s.requireReplicated(2)
}

func lostReply(s *simulation) {
	s.elect(1)
	produce := func(id uint64) Operation {
		s.phase("send", id, func() {
			s.invokeOperation(Operation{Node: id, Actor: "demo", Kind: "produce", Producer: "sensor", Sequence: 1, Payload: "reading-01"}, 1000)
		})
		return s.lastOperation()
	}
	s.phase("lose-reply-after-apply", 1, func() {
		s.crashAt[1] = crashPoint{phase: consensus.AfterApply, commit: s.nodes[1].Status().Commit + 1}
	})
	s.require(produce(1), unknown)
	s.restart(1)
	s.elect(1)
	retry := produce(1)
	s.requireOffset(retry, 1)
	s.expect(retry.Result != nil && retry.Result.Duplicate, "INV-15", "retry lost its original receipt")
	s.requireReplicated(1)
}

// Seed identical stopped logs with no-ops to exercise the actual hard
// admission boundary without exceeding the bounded operation history.
func seedCapacity(s *simulation, end uint64) {
	// Version 1 allows a smaller per-log segment limit. With 64-byte
	// segments each bootstrap entry occupies one segment. Two no-ops
	// fit each remaining segment. The election fills the last slot.

	s.phase("seed-stopped-prefix", 0, func() {
		entries := make([]raftpb.Entry, end-3)
		for i := range entries {
			entries[i] = raftpb.Entry{Index: uint64(i + 4), Term: 1}
		}
		for id := uint64(1); id <= 3; id++ {
			s.crash(id, true)
			_, bootstrap, err := storage.InspectLog(nodePath, s.disks[id])
			if err != nil || len(bootstrap) != 3 {
				s.fail("INV-17", "bootstrap voter %d: %v", id, err)
				return
			}
			s.disks[id] = faultfs.New()
			disk, err := storage.Open(nodePath, storage.Options{FS: s.disks[id], SegmentBytes: 64, Identity: config.Config{ClusterID: clusterID, NodeID: id}})
			if err == nil {
				err = disk.Save(append(bootstrap, entries...), raftpb.HardState{Term: 1, Commit: end})
			}
			if err != nil {
				s.fail("INV-17", "seed voter %d: %v", id, err)
				return
			}
			s.disks[id].PowerLoss()
			s.open(id)
		}
	})
}
func capacity(s *simulation) {
	const end = 3 + (limits.Segments-16-3)*2 - 1
	seedCapacity(s, end)
	s.elect(1)
	op := s.append(1, "no space")
	s.require(op, rejected)
	s.expect(s.nodes[1] != nil && !s.nodes[1].Status().MutationCapacity && s.nodes[1].Status().Last == end+1, "INV-17", "reserve was consumed")
	s.require(s.read(1, 1), success)
}

func receiptCapacity(s *simulation) {
	seedCapacity(s, 3+(limits.Segments-16-3-3)*2)
	s.elect(1)
	call := func(kind, p string) Operation {
		s.phase(kind, 1, func() {
			s.invokeOperation(Operation{Node: 1, Actor: "a", Kind: kind, Producer: p, Sequence: 1, Payload: "B"}, 1000)
		})
		return s.lastOperation()
	}
	s.requireOffset(call("produce", "p"), 1)
	// Suppress the observed success in the client history.
	s.result.History[0].Outcome = unknown
	s.result.History[0].Result = nil
	s.requireOffset(call("produce", "q"), 2)
	s.require(call("produce", "p"), rejected)
	s.requireOffset(call("receipt", "p"), 1)
	s.expect(!s.nodes[1].Status().MutationCapacity, "INV-17", "expected full log")
}

func snapshotRecovery(s *simulation) {
	s.elect(1)
	s.powerOff(3)
	for i := range 14 {
		s.requireOffset(s.append(1, "record"), uint64(i+1))
	}
	s.restart(3)
	s.phase("interrupt-install", 3, func() { s.disks[3].Arm(faultfs.Fault{Operation: faultfs.Write, Prefix: "snap-", Partial: 20}) })
	s.heartbeat(1, 4)
	s.expect(s.nodes[3] == nil, "INV-23", "installation interruption did not stop follower")
	if s.nodes[3] != nil {
		return
	}
	s.restart(3)
	s.heartbeat(1, 6)
	s.expect(s.nodes[3] != nil && s.nodes[3].Status().SnapshotIndex >= 16, "INV-23", "lagging follower did not install a snapshot")
	s.requireReplicated(14)
	s.powerOff(1)
	s.elect(3)
	s.requireValue(s.read(3, 14), "record")
}
