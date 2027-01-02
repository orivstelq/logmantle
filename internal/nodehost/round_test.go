package nodehost

import (
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
)

func TestAdmissionRound(t *testing.T) {
	start := time.Now()
	s := consensus.Status{IsLeader: true, Term: 2, Last: 13, Commit: 12, Pending: 3}
	var r admissionRound
	check := func(at time.Duration, limit, depth int, want time.Duration) {
		t.Helper()
		if got := r.remaining(start.Add(at), 80*time.Millisecond, &s, limit, depth); got != want {
			t.Fatal(got, want)
		}
	}
	check(0, 1, 0, 0)
	check(0, 8, 1, 4*time.Millisecond)
	check(time.Millisecond, 8, 8, 0)
	check(2*time.Millisecond, 8, 4, 2*time.Millisecond)
	check(4*time.Millisecond, 8, 1, 0)
	check(time.Second, 8, 1, 0)
	s.Last++
	check(time.Second, 8, 2, 4*time.Millisecond)
	s.IsLeader = false
	check(time.Second, 8, 2, 0)
	s.IsLeader = true
	s.Pending = 0
	check(time.Second, 8, 1, 0)
	s.Pending = 1
	check(time.Second, 8, 1, 0)
	s.Pending = 2
	s.Commit = s.Last
	check(time.Second, 8, 0, 0)
}
