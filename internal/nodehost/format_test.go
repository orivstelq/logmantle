package nodehost

import (
	"testing"

	"github.com/orivstelq/logmantle/internal/testkit"
)

func TestNetworkPersistedFormat(t *testing.T) {
	for _, setting := range []*bool{nil, new(false), new(true)} {
		cfgs, _ := testkit.Configs(t, "format-test")
		cfg := cfgs[1]
		cfg.Runtime.PackedSnapshots = setting
		cfg.Runtime.TickMS = 0
		if err := Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		want := setting == nil || *setting
		cfg.Runtime.PackedSnapshots = new(!want)
		if h, err := Start(t.Context(), cfg); err == nil {
			h.Stop()
			h.Wait()
			t.Fatal("explicit mismatch accepted")
		}
		for _, tick := range []int{0, 50, 100} {
			cfg.Runtime.PackedSnapshots = nil
			cfg.Runtime.TickMS = tick
			h, err := Start(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			got := h.Status().Diagnostics
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Fatal(err)
			}
			if tick == 0 {
				tick = 60
			}
			if got.Packed != want || got.Extended || got.TickMS != uint64(tick) {
				t.Fatalf("wrong persisted mode %t or tick %d", got.Packed, got.TickMS)
			}
		}
	}
}
