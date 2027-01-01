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
const lagGrace = 750 * time.Millisecond

type lagPacer struct {
	startLag, expiredFrom, expiredAt, expiredOverrunNS uint64

	starts, expired uint64
	timedOut        bool

	term     uint64
	deadline time.Time
}

func (p *lagPacer) wait(now time.Time, s *consensus.Status) time.Duration {
	if s == nil || !s.IsLeader || s.Term != p.term {
		*p = lagPacer{starts: p.starts, expired: p.expired, expiredFrom: p.expiredFrom, expiredAt: p.expiredAt, expiredOverrunNS: p.expiredOverrunNS}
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
		p.timedOut = false
	} else if lag >= 128 && p.deadline.IsZero() {
		p.deadline = now.Add(lagGrace)
		p.starts++
		p.startLag = lag
	}
	if p.deadline.IsZero() {
		return 0
	}
	if !now.Before(p.deadline) && !p.timedOut {
		p.expired++
		p.expiredFrom, p.expiredAt = p.startLag, lag
		p.expiredOverrunNS = uint64(now.Sub(p.deadline))
		p.timedOut = true
	}
	return max(0, p.deadline.Sub(now))
}
