package consensus

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"

	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3"
)

func TestOfflineAcrossCompactions(t *testing.T) {
	offlineAcrossCompactions(t, false)
}

func TestPackedOfflineAcrossCompactions(t *testing.T) {
	offlineAcrossCompactions(t, true)
}

func offlineAcrossCompactions(t *testing.T, packed bool) {
	t.Helper()
	c := &testNetwork{snapshotEntries: 5, packed: packed}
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
	first := n.Status().ReplicationFirst
	if first != base {
		t.Fatalf("expected one entry behind published cut %d, first=%d", base, first)
	}
	if term, err := n.view.Term(first - 1); err != nil || term == 0 {
		t.Fatal(term, err)
	}
	if _, err := n.view.Term(first - 2); !errors.Is(err, raft.ErrCompacted) {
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
	snap, err := n.disk.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if packed {
		meta, err := n.view.Snapshot()
		if err != nil || len(meta.Data) != 0 || meta.Metadata.Index != snap.Metadata.Index {
			t.Fatal("retained portable image in replication view", err)
		}
		if n.stream.backing == nil || n.stream.backing.index != snap.Metadata.Index {
			t.Fatal("missing payload index")
		}
	}
	for id := uint64(1); id <= 3; id++ {
		c.nodes[id].Stop()
		c.disks[id].PowerLoss()
		c.restart(t, id)
		v := c.nodes[id]
		if v.Status().ReplicationFirst != v.Status().SnapshotIndex+1 {
			t.Fatal("restored a volatile suffix")
		}
		if v.Status().Events != 36 || v.stream.first() != 34 || v.stream.checkpoints[streamKey{"client", "g"}] != 1 {
			t.Fatal(v.Status())
		}
		if e, ok := v.AppliedEvent(36); !ok || e.Payload != "34" {
			t.Fatal(e)
		}
	}
	c.elect(t, 3)
	n = c.nodes[3]
	page := finish(n.Fetch(34, 3, 1024, 1000))
	if page.Err != nil || len(page.Page.Events) != 3 || string(page.Page.Events[0].Payload) != "32" || string(page.Page.Events[2].Payload) != "34" {
		t.Fatal("wrong retained range after restart", page.Err)
	}
	backup := finish(n.Backup(1000))
	if backup.Err != nil {
		t.Fatal(backup.Err)
	}
	cut, err := decodeState(backup.Image)
	if err != nil || len(cut.state.events) != 3 || cut.state.events[1].Payload != "33" {
		t.Fatal("backup lost retained event", err)
	}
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
		// Exercise structured fields in addition to the outer checksum.
		if len(data) > 36 && len(data) < 1<<20 {
			data = append([]byte(nil), data...)
			end := len(data) - 32
			sum := sha256.Sum256(data[:end])
			copy(data[end:], sum[:])
		}
		if im, err := decodeState(data); err == nil {
			snap := im.state.encodeState(im.cluster, im.index, im.term)
			if _, err := decodeState(snap.Data); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// Compare retained windows against a complete independent history. The
// extended run increases seed count without changing any scheduling rules.
func TestTurnoverCampaign(t *testing.T) {
	turnoverCampaign(t, false, false)
}

func TestPackedTurnoverCampaign(t *testing.T) {
	turnoverCampaign(t, true, false)
}

func TestExtendedTurnoverCampaign(t *testing.T) {
	turnoverCampaign(t, true, true)
}

func turnoverCampaign(t *testing.T, packed, extended bool) {
	t.Helper()
	seeds := 3
	if raw := os.Getenv("LOGMANTLE_CAMPAIGN_SEEDS"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > 4096 {
			t.Fatal("invalid seed count")
		}
		seeds = v
	}
	steps := 128
	if os.Getenv("LOGMANTLE_LONG_CAMPAIGN") == "1" {
		steps = 5000
	}
	runs, appends, rounds := 0, 0, 0
	for seed := range seeds {
		t.Run(strconv.Itoa(seed), func(t *testing.T) {
			runs++
			random := rand.New(rand.NewPCG(uint64(seed), uint64(42+steps-128)))
			c := &testNetwork{snapshotEntries: uint64(5 + random.IntN(8)), packed: packed, extended: extended}
			for id := uint64(1); id <= 3; id++ {
				c.disks[id] = faultfs.New()
				c.restart(t, id)
			}
			c.elect(t, 1)
			leader := uint64(1)
			var all []string
			first, count, budget := 0, 0, 0
			finish := func(ticket Ticket, err error) Result {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
				if err = c.nodes[leader].Drain(); err != nil {
					t.Fatal(err)
				}
				c.pump(t)
				r := receipt(t, ticket)
				if r.Err != nil {
					t.Fatal(r.Err)
				}
				return r
			}
			for i := range steps {
				n := c.nodes[leader]
				if i%16 == 0 {
					count, budget = 1+random.IntN(12), 1+random.IntN(64)
					finish(n.SetRetention("operator", uint64(count), uint64(budget), 5000))
					// A policy change is irreversible even if the next payload is empty.
					for total, j := 0, len(all)-1; j >= first; j-- {
						total += len(all[j])
						if len(all)-j > count || total > budget {
							first = j + 1
							break
						}
					}
				}
				data := make([]byte, random.IntN(30))
				for j := range data {
					data[j] = byte(random.Uint32())
				}
				seq := uint64(i + 1)
				r := finish(n.Produce("p", "sensor", seq, data, 5000))
				if r.Offset != seq {
					t.Fatal("offset reset")
				}
				appends++
				all = append(all, string(data))
				for total, j := 0, len(all)-1; j >= first; j-- {
					total += len(all[j])
					if len(all)-j > count || total > budget {
						first = j + 1
						break
					}
				}
				if i%11 == 0 {
					for id := uint64(1); id <= 3; id++ {
						c.nodes[id].Stop()
						c.disks[id].PowerLoss()
						c.restart(t, id)
					}
					rounds++
					leader = leader%3 + 1
					c.elect(t, leader)
					n = c.nodes[leader]
				}
				if r := finish(n.LookupReceipt("p", "sensor", seq, data, 5000)); r.Offset != seq {
					t.Fatal(r)
				}
				page := finish(n.Fetch(uint64(first+1), 128, 4096, 5000)).Page
				if page.FirstReadableOffset != uint64(first+1) || page.HighWater != seq || len(page.Events) != len(all)-first {
					t.Fatalf("step %d first %d page %v", i, first, page)
				}
				for j, e := range page.Events {
					if e.Offset != uint64(first+j+1) || string(e.Payload) != all[first+j] {
						t.Fatal("incorrect retained bytes")
					}
				}
			}
		})
	}
	if !t.Failed() && (appends != runs*steps || rounds != runs*((steps+10)/11)) {
		t.Fatalf("incomplete turnover campaign: appends=%d restarts=%d", appends, rounds)
	}
	t.Logf("turnover packed=%t extended=%t seeds=%d steps=%d appends=%d restart_rounds=%d", packed, extended, runs, steps, appends, rounds)
}

// Lose the leader after releasing a group and before receiving any ACK.
// The two surviving voters receive the already released packets. Their
// next leader commits the group behind a new-term entry and compacts it.
func TestV2LostGroupReconciliation(t *testing.T) {
	c := &testNetwork{snapshotEntries: 5}
	for id := uint64(1); id <= 3; id++ {
		c.disks[id] = faultfs.New()
		c.restart(t, id)
	}
	c.elect(t, 1)
	n := c.nodes[1]
	must := func(ticket Ticket, err error) Ticket {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return ticket
	}
	drain := func() {
		t.Helper()
		if err := n.Drain(); err != nil {
			t.Fatal(err)
		}
	}
	group := []Ticket{
		must(n.Produce("writer", "a", 1, []byte("first"), 1000)),
		must(n.Produce("writer", "a", 1, []byte("first"), 1000)),
		must(n.Produce("writer", "a", 1, []byte("different"), 1000)),
		must(n.Produce("writer", "b", 1, []byte("second"), 1000)),
	}
	drain()
	for _, ticket := range group {
		noReceipt(t, ticket)
	}
	n.Stop()
	c.disks[1].PowerLoss()
	for _, ticket := range group {
		if r := receipt(t, ticket); !errors.Is(r.Err, ErrUnknown) {
			t.Fatal(r)
		}
	}
	c.pump(t)
	c.elect(t, 2)
	n = c.nodes[2]
	if s := n.Status(); s.Events != 2 || s.SnapshotIndex < 8 {
		t.Fatal(s)
	}

	// The read can linearize on either side of the policy command.
	fetch := must(n.Fetch(1, 2, 256, 1000))
	change := must(n.SetRetention("operator", 1, 0, 1000))
	drain()
	c.pump(t)
	r := receipt(t, fetch)
	var expired *OffsetExpired
	if r.Err == nil {
		if r.Page.FirstReadableOffset != 1 || len(r.Page.Events) != 2 || string(r.Page.Events[0].Payload) != "first" || string(r.Page.Events[1].Payload) != "second" {
			t.Fatal(r)
		}
	} else if !errors.As(r.Err, &expired) || expired.First != 2 || expired.High != 2 {
		t.Fatal(r)
	}
	if r := receipt(t, change); r.Err != nil || r.Offset != 2 {
		t.Fatal(r)
	}
	for _, tc := range []struct {
		id, payload string
		offset      uint64
		err         error
	}{
		{"a", "first", 1, nil}, {"a", "different", 0, ErrConflict}, {"b", "second", 2, nil},
	} {
		check := must(n.LookupReceipt("writer", tc.id, 1, []byte(tc.payload), 1000))
		drain()
		c.pump(t)
		if r := receipt(t, check); !errors.Is(r.Err, tc.err) || r.Offset != tc.offset {
			t.Fatal(r)
		}
	}
}
