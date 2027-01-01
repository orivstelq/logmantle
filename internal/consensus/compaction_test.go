package consensus

import (
	"errors"
	"fmt"
	"testing"

	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3"
)

func TestOfflineAcrossCompactions(t *testing.T) {
	c := &testNetwork{snapshotEntries: 5}
	for id := uint64(1); id <= 3; id++ {
		c.disks[id] = faultfs.New()
		c.restart(t, id)
	}
	c.elect(t, 1)
	c.blocked[3] = true
	n := c.nodes[1]
	finish := func(ticket Ticket, err error) Result {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err = n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
		return receipt(t, ticket)
	}
	if r := finish(n.Produce("client", "p", 1, []byte{0, 255}, 1000)); r.Offset != 1 {
		t.Fatal(r)
	}
	if r := finish(n.CommitCheckpoint("client", "g", 1, 1000)); r.Err != nil {
		t.Fatal(r)
	}
	if r := finish(n.SetRetention("admin", 3, 20, 1000)); r.Err != nil {
		t.Fatal(r)
	}
	for i := range 35 {
		if r := finish(n.Append(fmt.Sprint(i), 1000)); r.Offset != uint64(i+2) {
			t.Fatal(r)
		}
	}
	base := n.Status().SnapshotIndex
	if base < 35 || n.Status().FirstReadableOffset != 34 {
		t.Fatal(n.Status())
	}
	if _, err := n.view.Term(base - 1); !errors.Is(err, raft.ErrCompacted) {
		t.Fatal(err)
	}
	if _, err := n.view.Term(base); err != nil {
		t.Fatal(err)
	}
	if _, err := n.view.Term(n.Status().Last + 1); !errors.Is(err, raft.ErrUnavailable) {
		t.Fatal(err)
	}
	c.blocked[3] = false
	for range 6 {
		if err := n.Tick(); err != nil {
			t.Fatal(err)
		}
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
		c.pump(t)
	}
	if c.nodes[3].Status().SnapshotIndex < base {
		t.Fatal(c.nodes[3].Status())
	}
	snap, _ := n.view.Snapshot()
	for id := uint64(1); id <= 3; id++ {
		c.nodes[id].Stop()
		c.disks[id].PowerLoss()
		c.restart(t, id)
		v := c.nodes[id]
		if v.Status().Events != 36 || v.stream.first() != 34 || v.stream.checkpoints[streamKey{"client", "g"}] != 1 {
			t.Fatal(v.Status())
		}
		if e, ok := v.AppliedEvent(36); !ok || e.Payload != "34" {
			t.Fatal(e)
		}
	}
	c.elect(t, 3)
	n = c.nodes[3]
	if r := finish(n.LookupReceipt("client", "p", 1, []byte{0, 255}, 1000)); r.Offset != 1 {
		t.Fatal(r)
	}
	if r := finish(n.Produce("client", "p", 1, []byte{0, 255}, 1000)); !r.Duplicate || r.Offset != 1 {
		t.Fatal(r)
	}
	if r := finish(n.Fetch(1, 1, 128, 1000)); r.Err == nil {
		t.Fatal(r)
	}
	if r := finish(n.SetRetention("admin", 0, 1, 1000)); r.Offset != 37 {
		t.Fatal(r)
	}
	if r := finish(n.Fetch(37, 1, 128, 1000)); r.Err != nil || len(r.Page.Events) != 0 {
		t.Fatal(r)
	}
	if err := n.disk.Install(snap, nil, n.disk.HardState()); err == nil {
		t.Fatal("accepted stale snapshot")
	}
}

func FuzzStateImage(f *testing.F) {
	f.Add((&streamState{}).encodeState("a", 3, 1).Data)
	f.Fuzz(func(t *testing.T, data []byte) {
		if im, err := decodeState(data); err == nil {
			snap := im.state.encodeState(im.cluster, im.index, im.term)
			if _, err := decodeState(snap.Data); err != nil {
				t.Fatal(err)
			}
		}
	})
}
