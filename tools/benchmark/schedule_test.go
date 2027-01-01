package main

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/streamclient"
)

func TestCommonPayloadReservations(t *testing.T) {
	for warm := 0; warm <= 1921; warm++ {
		n := pairBudget(16384, warm)
		if n != max(0, 1920-warm) || pairBudget(1024, warm) != 2048 {
			t.Fatal(warm, n)
		}
		for _, workers := range []int{1, 4, 16, 64} {
			total := 0
			for worker := range workers {
				for i := worker; i < n; i += workers {
					total++
				}
			}
			if total != n || !exhausted(n, n, false) || exhausted(n, n-1, false) {
				t.Fatal("reservation mismatch", warm, n, workers, total)
			}
		}
	}
	if exhausted(512, 512, true) || !exhausted(511, 511, true) || exhausted(2048, 2048, false) {
		t.Fatal("wrong workload classification")
	}
}

func TestExpiredSlotCannotStartRPC(t *testing.T) {
	// A nil client would panic on dispatch.
	g := trialGroup{ctx: t.Context(), clients: []*streamclient.Client{nil}}
	a, err := g.issueBefore(0, 1, time.Now().Add(-time.Second), 1)
	if err != errSlotClosed || a.StartNS <= 1 || a.Offset != 0 || a.EndNS != 0 || a.Outcome != "" {
		t.Fatal(a, err)
	}
}

func TestPostFailureObservation(t *testing.T) {
	var obs observation
	v, peer := &obs.Status[0], &obs.Status[1]
	v.ID, v.Leader, v.Term, v.Commit, v.Applied, v.IsLeader = 1, 1, 4, 12, 12, true
	v.Last = v.Commit
	peer.ID, peer.Leader, peer.Term = 2, 1, 3
	if lookupCandidate(obs) != 0 {
		t.Fatal("stale term")
	}
	peer.Term++
	if lookupCandidate(obs) != 1 {
		t.Fatal("no read target")
	}
	third := &obs.Status[2]
	third.ID, third.Term = 3, 5
	if lookupCandidate(obs) != 0 {
		t.Fatal("two stale voters hid a newer election")
	}
	third.Term = v.Term
	v.Last++
	if lookupCandidate(obs) != 0 {
		t.Fatal("uncommitted suffix")
	}
	v.Last--
	if lookupCandidate(obs) != 1 {
		t.Fatal("drained leader")
	}
	v.Applied--
	if lookupCandidate(obs) != 0 {
		t.Fatal("pending application")
	}
}

func TestFailureReceiptEvidence(t *testing.T) {
	for _, tc := range []struct {
		offsets [3]uint64
		want    uint64
	}{
		{[3]uint64{}, 0},
		{[3]uint64{0, 17, 0}, 17},
		{[3]uint64{17, 17, 0}, 17},
		{[3]uint64{0, 17, 19}, 0},
		{[3]uint64{19, 17, 17}, 0},
	} {
		if got := consistentReceipt(tc.offsets); got != tc.want {
			t.Fatal(tc, got)
		}
	}
}

func TestGeneratorCalibration(t *testing.T) {
	if os.Getenv("LOGMANTLE_CALIBRATE") != "1" {
		t.Skip("isolated scheduler calibration only")
	}
	for _, rate := range []int{10, 50, 100, 400, 1000} {
		var late [16]int
		var wg sync.WaitGroup
		start := time.Now()
		for worker := range late {
			wg.Go(func() {
				for slot := worker; slot < 10*rate; slot += len(late) {
					at := start.Add(time.Duration(slot) * time.Second / time.Duration(rate))
					if _, miss := awaitSlot(start, at, slot, rate); miss {
						late[worker]++
					}
				}
			})
		}
		wg.Wait()
		time.Sleep(time.Until(start.Add(10 * time.Second)))
		misses := 0
		for _, n := range late {
			misses += n
		}
		t.Logf("calibration rate=%d slots=%d late=%d elapsed_ns=%d", rate, rate*10, misses, time.Since(start))
	}
}
