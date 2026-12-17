package main

import (
	"errors"
	"strings"
	"testing"
)

func TestSyncMetrics(t *testing.T) {
	const data = `# TYPE logmantle_storage_sync_duration_seconds histogram
logmantle_storage_sync_duration_seconds_bucket{le="0.01"} 12
logmantle_storage_sync_duration_seconds_count 23
logmantle_raft_applied_index 4
logmantle_event_high_water 0
`
	count, applied, high, err := syncMetrics(strings.NewReader(data))
	if count != 23 || applied != 4 || high != 0 || err != nil {
		t.Fatalf("unexpected voter metrics %d %d %d %v", count, applied, high, err)
	}
	for _, invalid := range []string{"", strings.Replace(data, " 23", " NaN", 1), strings.Replace(data, "event_high_water", "other", 1)} {
		if _, _, _, err := syncMetrics(strings.NewReader(invalid)); err == nil {
			t.Fatal("accepted incomplete or invalid metrics")
		}
	}
}

func TestBurstStopsAfterFailedRound(t *testing.T) {
	got := measureBursts(1024, 8, 128, func(worker, seq int) error {
		if worker == 1 && seq == 2 {
			return errors.New("unknown_mutation")
		}
		return nil
	})
	if got.Attempts != 16 || got.Successes != 15 || got.ErrorCount != 1 || got.Ambiguous != 1 {
		t.Fatalf("unexpected burst results: %+v", got)
	}
}
