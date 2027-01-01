package consensus

import (
	"errors"
	"fmt"
	"testing"

	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3/raftpb"
)

// Exercise the actual multi-entry MsgProp path with the synchronous owner.
// All results are independent even when the entries share a persistence point.
func TestGroupedProposalBoundary(t *testing.T) {
	for _, fail := range []bool{false, true} {
		c := newNetwork(t)
		c.elect(t, 1)
		leader := c.nodes[1]
		before := leader.Status()
		tickets := make([]Ticket, 8)
		leader.ProposeTogether(func() {
			for i := range tickets {
				ticket, err := leader.Produce("writer", fmt.Sprintf("p%d", i), 1, []byte{byte(i)}, 1000)
				if err != nil {
					t.Fatal(err)
				}
				tickets[i] = ticket
				noReceipt(t, ticket)
			}
		})
		if len(c.queue) != 0 || leader.Status().Last != before.Last {
			t.Fatal("unpublished group escaped")
		}
		if fail {
			c.disks[1].Arm(faultfs.Fault{Operation: faultfs.FileSync, Prefix: "seg-"})
			if e := leader.Drain(); !errors.Is(e, ErrStopped) || !errors.Is(e, faultfs.ErrInjected) || len(c.queue) != 0 {
				t.Fatal(e)
			}
			for _, ticket := range tickets {
				if r := receipt(t, ticket); !errors.Is(r.Err, ErrUnknown) {
					t.Fatal(r)
				}
			}
			c.disks[1].PowerLoss()
			c.restart(t, 1)
			if c.nodes[1].Status().Events != 0 {
				t.Fatal("failed group became visible")
			}
			continue
		}
		if err := leader.Drain(); err != nil {
			t.Fatal(err)
		}
		for _, ticket := range tickets {
			noReceipt(t, ticket)
		}
		var sent [4]int
		for _, p := range c.queue {
			if p.Message.Type != raftpb.MsgApp || len(p.Message.Entries) != len(tickets) {
				t.Fatal(p.Message.Type, len(p.Message.Entries))
			}
			sent[p.Message.To]++
		}
		if sent != [4]int{0, 0, 1, 1} {
			t.Fatal(sent)
		}
		c.pump(t)
		for i, ticket := range tickets {
			r := receipt(t, ticket)
			if r.Err != nil || r.Offset != uint64(i+1) || r.Index != before.Last+uint64(i+1) || r.Applied < r.Index || r.Duplicate {
				t.Fatal(i, r)
			}
		}
		for id := uint64(1); id <= 3; id++ {
			c.disks[id].PowerLoss()
			c.restart(t, id)
			if v := c.nodes[id].Status(); v.Events != 8 || v.Commit != v.Applied {
				t.Fatal(id, v)
			}
		}
	}
}
