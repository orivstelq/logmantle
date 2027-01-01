package consensus

import (
	"errors"
	"testing"
)

// Withhold the leader's Ready work and all outbound traffic while
// followers tick. No local persistence or quorum ack may be inferred
// from elapsed time. Resume the owner before the election floor.
func TestHeartbeatStallBudget(t *testing.T) {
	for _, ms := range []int{50, 60, 100} {
		c := newNetwork(t)
		c.elect(t, 1)
		leader := c.nodes[1]
		term := leader.Status().Term
		for cycle := range 20 {
			ticket, err := leader.Append("stalled", 3000)
			if err != nil {
				t.Fatal(err)
			}
			for range (450 + ms - 1) / ms {
				for _, peer := range c.nodes[2:] {
					if err := peer.Tick(); err != nil {
						t.Fatal(err)
					}
					if err := peer.Drain(); err != nil {
						t.Fatal(err)
					}
				}
			}
			noReceipt(t, ticket)
			if err := leader.Drain(); err != nil {
				t.Fatal(err)
			}
			c.pump(t)
			if r := receipt(t, ticket); r.Err != nil || r.Offset != uint64(cycle+1) {
				t.Fatal(r)
			}
			for _, n := range c.nodes[1:] {
				if n.Status().Term != term {
					t.Fatal("unexpected election during bounded stall", ms, cycle)
				}
			}
		}
	}
}

// A stalled pair of followers cannot be counted as a majority.
// Reproduce a full pending group across two quorum check intervals.
func TestBothFollowersStalled(t *testing.T) {
	c := newNetwork(t)
	c.elect(t, 1)
	leader := c.nodes[1]
	term := leader.Status().Term
	c.blocked[1] = true
	var pending [64]Ticket
	for i := range pending {
		pending[i] = c.append(t, 1, "pending")
		c.pump(t)
		noReceipt(t, pending[i])
	}
	for range 2 * ElectionTicks {
		if err := leader.Tick(); err != nil {
			t.Fatal(err)
		}
		if err := leader.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
	}
	if s := leader.Status(); s.IsLeader || s.Term != term || s.Events != 0 || s.Last <= s.Commit {
		t.Fatal("expected isolated owner to lose quorum without a higher term", s)
	}
	for _, ticket := range pending {
		if r := receipt(t, ticket); !errors.Is(r.Err, ErrUnknown) || !errors.Is(r.Err, ErrNotLeader) {
			t.Fatal("missing ambiguity after quorum loss", r)
		}
	}
	c.elect(t, 2)
	next := c.append(t, 2, "confirmed")
	c.pump(t)
	if r := receipt(t, next); r.Err != nil || r.Offset != 1 {
		t.Fatal("successor offset", r)
	}
}
