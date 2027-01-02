package nodehost

import (
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/peer"
	"testing"
	"time"
)

func TestLifecycleMeters(t *testing.T) {
	m := newMetrics()
	m.observeSync("wal", time.Millisecond)
	m.observeSync("manifest", 6*time.Millisecond)
	m.group(3, 500)
	m.notePeak(8)
	m.notePeak(2)
	h := &Host{metrics: m, transport: &peer.Transport{}}
	view := &consensus.Status{ID: 1, Events: 12, FirstReadableOffset: 10, Commit: 28, Applied: 26}
	view.Diagnostics.SuffixReusedBytes = 512
	view.Diagnostics.SuffixRewrittenBytes = 61
	h.view.Store(view)
	h.lastTurn.Store(time.Now().Add(-4 * time.Second).UnixNano())
	m.attach(h)
	s := h.Status().Diagnostics
	if s.SyncBuckets != [5]uint64{1, 0, 1, 0, 0} || s.GroupBytes != 500 || s.GroupAppends != 3 || s.QueuePeak != 8 || s.TurnAgeMS < 4000 {
		t.Fatal(s)
	}
	families, err := m.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"logmantle_event_retained_records": 3, "logmantle_raft_apply_lag_entries": 2}
	for _, key := range []string{"logmantle_storage_suffix_reused_bytes_total", "logmantle_storage_suffix_rewritten_bytes_total"} {
		expected := float64(512)
		if key == "logmantle_storage_suffix_rewritten_bytes_total" {
			expected = 61
		}
		found := false
		for _, f := range families {
			if f.GetName() == key {
				found = true
				if len(f.Metric) != 1 || len(f.Metric[0].Label) != 0 || f.Metric[0].GetCounter().GetValue() != expected {
					t.Fatal(f)
				}
			}
		}
		if !found {
			t.Fatal(key)
		}
	}
	for _, f := range families {
		if v, ok := want[f.GetName()]; ok {
			if f.Metric[0].Gauge.GetValue() != v {
				t.Fatal(f.GetName())
			}
			delete(want, f.GetName())
		}
		if f.GetName() == "logmantle_storage_target_sync_duration_seconds" {
			for _, metric := range f.Metric {
				if len(metric.Label) != 1 || metric.Label[0].GetName() != "target" {
					t.Fatal(metric)
				}
				switch metric.Label[0].GetValue() {
				case "wal":
					if metric.Histogram.GetSampleSum() != .001 {
						t.Fatal(metric)
					}
				case "manifest":
					if metric.Histogram.GetSampleSum() != .006 {
						t.Fatal(metric)
					}
				default:
					t.Fatal(metric)
				}
			}
		}
	}
	if len(want) != 0 {
		t.Fatal(want)
	}
	h.metrics = newMetrics()
	if d := h.Status().Diagnostics; d.QueuePeak != 0 || d.GroupBytes != 0 || d.SyncBuckets != [5]uint64{} {
		t.Fatal(d)
	}
}
