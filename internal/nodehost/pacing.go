package nodehost

import (
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
)

// Extended windows can spend longer publishing than it takes the
// majority to consume an entire replication suffix. Give an already
// matched voter one bounded catch-up interval. Peer traffic, ticks,
// cancellation and the completion of admitted requests continue.
// Never renew from a timeout, a retry, or lag alone.
type lagPacer struct {
	term     uint64
	deadline time.Time
}

func (p *lagPacer) wait(now time.Time, s *consensus.Status) time.Duration {
	if s == nil || !s.IsLeader || s.Term != p.term {
		*p = lagPacer{}
		if s == nil || !s.IsLeader {
			return 0
		}
		p.term = s.Term
	}
	var lag uint64
	for _, peer := range s.Followers {
		if peer.Match != 0 {
			lag = max(lag, peer.Lag)
		}
	}
	if lag <= 64 {
		p.deadline = time.Time{}
	} else if lag >= 128 && p.deadline.IsZero() {
		p.deadline = now.Add(200 * time.Millisecond)
	}
	if p.deadline.IsZero() {
		return 0
	}
	return max(0, p.deadline.Sub(now))
}
