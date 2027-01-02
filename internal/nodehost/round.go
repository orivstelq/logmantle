package nodehost

import (
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
)

// One nonrenewable opportunity to collect a queued prefix while a
// previous proposal is awaiting quorum. Never wait for the first write
// or require another arrival. Peer traffic and the owner tick stay live.
type admissionRound struct {
	term, last uint64
	end        time.Time
}

func (r *admissionRound) remaining(now time.Time, interval time.Duration, state *consensus.Status, limit, depth int) time.Duration {
	if limit <= 1 || state == nil || !state.IsLeader || state.Stopped ||
		state.Pending == 0 || state.Last <= state.Commit {
		return 0
	}
	if r.term != state.Term || r.last != state.Last {
		r.term, r.last = state.Term, state.Last
		r.end = now.Add(min(interval/16, 4*time.Millisecond))
	}
	if depth >= limit {
		return 0
	}
	return max(0, r.end.Sub(now))
}
