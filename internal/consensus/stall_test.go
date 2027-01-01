package consensus

import "testing"

// Withhold the leader's Ready work and all outbound traffic while
// followers tick. No local persistence or quorum ack may be inferred
// from elapsed time. Resume the owner before the election floor.
func TestHeartbeatStallBudget(t *testing.T) {
	for _, ms := range []int{50, 100} {
		c := newNetwork(t)
		c.elect(t, 1)
		leader := c.nodes[1]
		term := leader.Status().Term
		for cycle := range 20 {
			ticket, err := leader.Append("stalled", 3000)
			if err != nil {
				t.Fatal(err)
			}
			for range (350 + ms - 1) / ms {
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
