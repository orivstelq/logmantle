package consensus

import (
	"errors"

	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// CutProgress contains only scalar observations from the Raft owner.
// Counters are per destination and process lifetime.
type CutProgress struct {
	Term, Index, First, Match, Next uint64
	Cuts, Outside, MaxLag, Sends    uint64
	SendIndex, SendMatch, SendNext  uint64
}

func (n *Node) recordCut() {
	status := n.raw.Status()
	if status.RaftState != raft.StateLeader {
		return
	}
	first, _ := n.view.FirstIndex()
	for id, p := range status.Progress {
		if id == n.options.Identity.NodeID || !voter(id) {
			continue
		}
		c := &n.publication[id-1]
		c.Cuts++
		c.Term, c.Index, c.First = status.Term, n.applied, first
		c.Match, c.Next = p.Match, p.Next
		if p.Match < n.applied {
			c.MaxLag = max(c.MaxLag, n.applied-p.Match)
		}
		if p.Match+1 < first {
			c.Outside++
		}
	}
}

type transferState struct {
	last, pending, term, index uint64
}

func (s *transferState) start(term, index uint64) (uint64, error) {
	if s.last == ^uint64(0) {
		return 0, errors.New("snapshot sequence exhausted")
	}
	s.last++
	s.pending, s.term, s.index = s.last, term, index
	return s.last, nil
}

func (s *transferState) finish(term, index, attempt uint64) bool {
	if attempt == 0 || attempt != s.pending || term != s.term || index != s.index {
		return false
	}
	s.pending = 0
	return true
}

// Open only when a worker dequeues the packet. A dropped or superseded
// queue entry owns no resources. An older generation may no longer exist.
type streamTransport interface {
	snapshotTransport
	StreamSnapshot(Packet, uint64, func() (*storage.SnapshotReader, error)) error
}

type snapshotTransport interface {
	SendSnapshot(Packet, uint64) error
}

func (n *Node) dispatch(packet Packet) error {
	m := packet.Message
	if m.Type != raftpb.MsgSnap {
		return n.options.Transport.Send(packet)
	}
	c := &n.publication[m.To-1]
	p := n.raw.Status().Progress[m.To]
	c.Sends++
	c.SendIndex, c.SendMatch, c.SendNext = m.Snapshot.Metadata.Index, p.Match, p.Next
	t, ok := n.options.Transport.(snapshotTransport)
	if !ok {
		return n.options.Transport.Send(packet)
	}
	state := &n.transfers[m.To-1]
	attempt, err := state.start(m.Term, m.Snapshot.Metadata.Index)
	if err != nil {
		return err
	}
	if stream, ok := t.(streamTransport); ok && n.options.Packed {
		meta := m.Snapshot.Metadata
		err = stream.StreamSnapshot(packet, attempt, func() (*storage.SnapshotReader, error) {
			return n.disk.PinSnapshot(meta.Index, meta.Term)
		})
	} else {
		err = t.SendSnapshot(packet, attempt)
	}
	if err != nil {
		state.finish(m.Term, m.Snapshot.Metadata.Index, attempt)
		return err
	}
	return nil
}

// FinishTransfer consumes exactly one completion, including failed sends.
func (n *Node) FinishTransfer(id, term, index, attempt uint64, ok bool) {
	if voter(id) && n.transfers[id-1].finish(term, index, attempt) {
		n.ReportSnapshot(id, term, index, ok)
	}
}
