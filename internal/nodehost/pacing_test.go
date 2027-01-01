package nodehost

import (
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
)

func TestLagPacerCannotPinQuorum(t *testing.T) {
	var p lagPacer
	s := &consensus.Status{Term: 2, IsLeader: true}
	now := time.Unix(100, 0)
	s.Followers[0] = consensus.FollowerProgress{ID: 2, Match: 80, Lag: 128}
	for _, elapsed := range []time.Duration{0, 10, 100, 199, 200, 400, 749, 750, 1000} {
		if got := p.wait(now.Add(elapsed*time.Millisecond), s); got != max(0, lagGrace-elapsed*time.Millisecond) {
			t.Fatal("renewed or incorrect delay", elapsed, got)
		}
	}
	if p.starts != 1 || p.expired != 1 || p.expiredFrom != 128 || p.expiredAt != 128 || p.expiredOverrunNS != 0 {
		t.Fatal("episode accounting", p)
	}
	s.Followers[0].Lag = 64
	if p.wait(now.Add(time.Second), s) != 0 {
		t.Fatal("caught up")
	}
	s.Followers[0].Lag = 129
	if p.wait(now.Add(time.Second), s) == 0 {
		t.Fatal("did not rearm")
	}
	s.IsLeader = false
	if p.wait(now.Add(time.Second), s) != 0 {
		t.Fatal("delayed follower")
	}
}
