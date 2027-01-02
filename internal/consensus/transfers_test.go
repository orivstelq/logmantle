package consensus

import "testing"

func TestRepeatedSnapshotAttempt(t *testing.T) {
	var state transferState
	a, err := state.start(7, 80)
	if err != nil {
		t.Fatal(err)
	}
	b, err := state.start(7, 80)
	if err != nil || a == b {
		t.Fatal(a, b, err)
	}
	if state.finish(7, 80, a) || state.finish(8, 80, b) || state.finish(7, 79, b) || state.finish(7, 80, 0) {
		t.Fatal("accepted unrelated completion")
	}
	if !state.finish(7, 80, b) || state.finish(7, 80, b) {
		t.Fatal("expected one completion")
	}
	state.last = ^uint64(0)
	if _, err := state.start(8, 81); err == nil {
		t.Fatal("reused sequence")
	}
}
