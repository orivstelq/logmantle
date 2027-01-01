package nodehost

import (
	"strings"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/testkit"
)

func TestNetworkSnapshotCatchup(t *testing.T) {
	networkSnapshotCatchup(t, false)
}

func TestNetworkPackedSnapshotCatchup(t *testing.T) {
	networkSnapshotCatchup(t, true)
}

func networkSnapshotCatchup(t *testing.T, packed bool) {
	t.Helper()
	cfgs, _ := testkit.Configs(t, "snap-test")
	var nodes [4]*Host
	start := func(id int) {
		h, err := Start(t.Context(), cfgs[id])
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = h
		t.Cleanup(func() {
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	for _, cfg := range cfgs[1:] {
		cfg.Runtime.TickMS = 100
		cfg.Runtime.SnapshotEntries = 6
		cfg.Runtime.PackedSnapshots = &packed
		if err := Initialize(cfg); err != nil {
			t.Fatal(err)
		}
	}
	start(1)
	start(2)
	var leader *Host
	wait(t, func() bool {
		for _, h := range nodes[1:3] {
			if s := h.Status(); s.IsLeader && s.Applied >= 4 {
				leader = h
				return true
			}
		}
		return false
	})
	payload := strings.Repeat("a", 32<<10)
	for i := 1; i <= 22; i++ {
		r, err := leader.Append(t.Context(), payload)
		if err != nil || r.Offset != uint64(i) {
			t.Fatal(i, err)
		}
	}
	wait(t, func() bool { return leader.Status().SnapshotIndex >= 24 })
	began := time.Now()
	start(3)
	wait(t, func() bool { return nodes[3].Status().Events == 22 && nodes[3].Status().SnapshotIndex >= 24 })
	t.Logf("snapshot catch-up %v, base %d", time.Since(began), nodes[3].Status().SnapshotIndex)
	if r, err := leader.Append(t.Context(), "next"); err != nil || r.Offset != 23 {
		t.Fatal(r, err)
	}
	wait(t, func() bool { return nodes[3].Status().Events == 23 })
}
