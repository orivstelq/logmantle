package consensus

import (
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// Wall-clock markers are only for diagnostics on a common clock. They
// never control timeouts or participate in a leadership decision.
type ElectionPhases struct {
	Heartbeat, PreVote, Vote, Leader, CurrentCommit int64
	LeaderTerm                                      uint64
}

// Called after the store and view have both accepted the Ready batch.
// Times are observation bounds. Multiple phases can share a single Ready.
func (n *Node) noteElection(batch raft.Ready) {
	p := &n.phases
	for i := range batch.Messages {
		if batch.Messages[i].Type == raftpb.MsgPreVote {
			p.PreVote = time.Now().UnixNano()
			break
		}
	}
	if !raft.IsEmptyHardState(batch.HardState) && batch.HardState.Vote != 0 && batch.HardState.Term > p.LeaderTerm {
		p.Vote = time.Now().UnixNano()
	}
	if batch.SoftState != nil && batch.SoftState.RaftState == raft.StateLeader {
		p.Leader = time.Now().UnixNano()
		p.LeaderTerm = n.raw.BasicStatus().Term
		p.CurrentCommit = 0
	}
	if p.LeaderTerm > 0 && p.CurrentCommit == 0 && batch.HardState.Term == p.LeaderTerm && batch.HardState.Commit != 0 {
		if term, err := n.view.Term(batch.HardState.Commit); err == nil && term == p.LeaderTerm {
			p.CurrentCommit = time.Now().UnixNano()
		}
	}
}
