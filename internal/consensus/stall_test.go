package consensus

import (
	"errors"
	"strconv"
	"testing"

	"github.com/orivstelq/logmantle/internal/storage/faultfs"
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

// Reproduce the loss of service during a long sync without sleeping or
// changing any timeout. Keep a durable but unreplicated tail on voter one.
// Replay the historical stall and the observed 915.66 ms sync rounded up.
func TestStalledOwnerReceiptBarrier(t *testing.T) {
	for _, ms := range []int{873, 916} {
		t.Run(strconv.Itoa(ms), func(t *testing.T) { stalledOwner(t, ms) })
	}
}

func stalledOwner(t *testing.T, ms int) {
	t.Helper()
	c := &testNetwork{snapshotEntries: 512, packed: true}
	for id := uint64(1); id <= 3; id++ {
		c.disks[id] = faultfs.New()
		c.restart(t, id)
	}
	c.elect(t, 1)
	c.blocked[1] = true
	payload := []byte("first")
	pending, err := c.nodes[1].Produce("client", "writer", 1, payload, 3000)
	if err != nil {
		t.Fatal(err)
	}
	for range ms / 60 {
		for _, voter := range c.nodes[2:] {
			if err := voter.ControlledTick(); err != nil {
				t.Fatal(err)
			}
		}
	}
	noReceipt(t, pending)
	if err := c.nodes[1].Drain(); err != nil {
		t.Fatal(err)
	}
	c.pump(t)
	noReceipt(t, pending)
	n := c.nodes[2]
	if err := n.Campaign(); err != nil {
		t.Fatal(err)
	}
	if err := n.Drain(); err != nil {
		t.Fatal(err)
	}
	c.pump(t)
	finish := func(ticket Ticket, err error) Result {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
		return receipt(t, ticket)
	}
	if r := finish(n.LookupReceipt("client", "writer", 1, payload, 3000)); !errors.Is(r.Err, ErrReceiptUnknown) {
		t.Fatal("unreplicated tail received credit", r)
	}
	if r := finish(n.Produce("client", "writer", 1, payload, 3000)); r.Err != nil || r.Offset != 1 || r.Duplicate {
		t.Fatal(r)
	}
	c.blocked[1] = false
	for range 3 {
		if err := n.Tick(); err != nil {
			t.Fatal(err)
		}
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
	}
	if r := receipt(t, pending); !errors.Is(r.Err, ErrUnknown) {
		t.Fatal("stale owner acknowledged", r)
	}
	if r := finish(n.Produce("client", "writer", 1, payload, 3000)); r.Err != nil || r.Offset != 1 || !r.Duplicate {
		t.Fatal(r)
	}
	for _, peer := range c.nodes[1:] {
		if peer.Status().Events != 1 {
			t.Fatal("duplicate event or divergent tail", peer.Status())
		}
	}
}

func TestReturningOwnerReceipts(t *testing.T) {
	// Both followers stop responding. Once the same owner wins a
	// *new* term, its durable suffix can commit. Only quorum-backed
	// lookups establish the offsets of the original unknown requests.
	c := &testNetwork{snapshotEntries: 512, packed: true, extended: true}
	for id := uint64(1); id <= 3; id++ {
		c.disks[id] = faultfs.New()
		c.restart(t, id)
	}
	c.elect(t, 1)
	n := c.nodes[1]
	term := n.Status().Term
	c.blocked[1] = true
	var pending [64]Ticket
	payload := make([]byte, 16<<10)
	for i := range pending {
		payload[0] = byte(i)
		ticket, err := n.Produce("client", "p"+strconv.Itoa(i), 1, payload, 3000)
		if err != nil {
			t.Fatal(err)
		}
		pending[i] = ticket
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
		noReceipt(t, ticket)
	}
	for range 2 * ElectionTicks {
		if err := n.Tick(); err != nil {
			t.Fatal(err)
		}
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
	}
	if n.Status().IsLeader || n.Status().Events != 0 {
		t.Fatal("isolated writer committed")
	}
	for _, ticket := range pending {
		if r := receipt(t, ticket); !errors.Is(r.Err, ErrUnknown) {
			t.Fatal("expected unknown", r)
		}
	}
	c.blocked[1] = false
	c.elect(t, 1)
	if n.Status().Term <= term {
		t.Fatal("old term")
	}
	for i := range pending {
		payload[0] = byte(i)
		ticket, err := n.LookupReceipt("client", "p"+strconv.Itoa(i), 1, payload, 3000)
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
		if r := receipt(t, ticket); r.Err != nil || r.Offset != uint64(i+1) || !r.Duplicate {
			t.Fatal("unreconciled request", i, r)
		}
	}
	for _, voter := range c.nodes[1:] {
		if voter.Status().Events != uint64(len(pending)) {
			t.Fatal("lookups changed the stream", voter.Status().Events)
		}
	}
}
