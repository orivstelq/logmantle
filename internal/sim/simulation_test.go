package sim

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"strings"
	"testing"
)

var regressionSeeds = []uint64{0, 1, 42, 0x6c6f676d616e746c}

func mustRun(t *testing.T, options Options) Report {
	t.Helper()
	report, err := Run(options)
	if err != nil {
		t.Fatal(err)
	}
	if report.Failure != nil || report.Checker != "ok" {
		t.Fatalf("scenario %s seed %d checker=%s failure=%+v, reproduce with %s",
			report.Scenario, report.Seed, report.Checker, report.Failure, report.Reproduce())
	}
	return report
}

func TestRegressionScenarios(t *testing.T) {
	if len(Names()) != 41 {
		t.Fatalf("got %d scenarios, want 41", len(Names()))
	}
	for _, name := range Names() {
		for _, seed := range regressionSeeds {
			t.Run(fmt.Sprintf("%s/seed-%d", name, seed), func(t *testing.T) {
				mustRun(t, Options{Scenario: name, Seed: seed, MaxSteps: DefaultSteps})
			})
		}
	}
}

func TestNormalizedReplay(t *testing.T) {
	for _, name := range Names() {
		t.Run(name, func(t *testing.T) {
			options := Options{Scenario: name, Seed: 42, MaxSteps: DefaultSteps}
			left, right := mustRun(t, options), mustRun(t, options)
			if !reflect.DeepEqual(left, right) {
				for i := 0; i < min(len(left.Trace), len(right.Trace)); i++ {
					if left.Trace[i] != right.Trace[i] {
						t.Fatalf("trace differs at event %d, left=%+v right=%+v", i, left.Trace[i], right.Trace[i])
					}
				}
				t.Fatalf("normalized report differs for %s", left.Reproduce())
			}
		})
	}
}

func TestGeneratedSeeds(t *testing.T) {
	generatedSeedCount := 64
	if os.Getenv("LOGMANTLE_EXTENDED_SIM") == "1" {
		generatedSeedCount = 1000
	}
	random := rand.New(rand.NewPCG(20261206, 37001))
	names := Names()
	seen := make(map[uint64]bool, generatedSeedCount)
	for i := range generatedSeedCount {
		seed := random.Uint64()
		if seen[seed] {
			t.Fatalf("duplicate generated seed %d", seed)
		}
		seen[seed] = true
		name := names[i%len(names)]
		t.Run(fmt.Sprintf("%s/seed-%d", name, seed), func(t *testing.T) {
			mustRun(t, Options{Scenario: name, Seed: seed, MaxSteps: DefaultSteps})
		})
	}
}

func TestBoundedFailureReport(t *testing.T) {
	options := Options{Scenario: "healthy", Seed: 42, MaxSteps: 4}
	report, err := Run(options)
	if err != nil || report.Steps != 4 || report.Failure == nil || report.Failure.Invariant != "INV-09" {
		t.Fatalf("missing bounded failure: %+v, %v", report.Failure, err)
	}
	result, err := json.Marshal(report)
	if err != nil || !strings.Contains(string(result), `"scenario":"healthy"`) || !strings.Contains(report.Reproduce(), "--seed 42 --max-steps 4") {
		t.Fatalf("invalid reproduction report: %s, %v", result, err)
	}
	replay, err := Run(options)
	if err != nil || !reflect.DeepEqual(report, replay) {
		t.Fatalf("failure did not reproduce: %+v, %v", replay.Failure, err)
	}
	for _, bad := range []Options{
		{Scenario: "missing", MaxSteps: 1},
		{Scenario: "healthy", MaxSteps: 0},
		{Scenario: "healthy", MaxSteps: MaxSteps + 1},
	} {
		if _, err := Run(bad); err == nil {
			t.Fatalf("accepted invalid options %+v", bad)
		}
	}
}

func TestFrameEvidence(t *testing.T) {
	r := mustRun(t, Options{Scenario: "lost-reply", Seed: 42, MaxSteps: DefaultSteps})
	if r.Version != 1 || r.Invariants != "passed" || len(r.Frames) != r.Steps || r.Frames[r.Steps-1].Nodes != r.Nodes {
		t.Fatal("missing recorded observations")
	}
	var last uint64
	for _, f := range r.Frames {
		if f.Through <= last || f.Through > uint64(len(r.Trace)) {
			t.Fatal("frame not aligned to trace")
		}
		last = f.Through
	}
	if len(r.Events) != 1 || r.Events[0].Offset != 1 || r.Events[0].Index >= r.History[1].Result.Index || string(r.Events[0].Payload) != "reading-01" {
		t.Fatal("retry changed the committed projection")
	}
	if len(r.History) != 2 || r.History[0].Outcome != unknown || !r.History[1].Result.Duplicate || r.Nodes[0].Events != 1 {
		t.Fatal("lost response evidence incomplete")
	}
}

func TestReorderedFinalCommit(t *testing.T) {
	for _, seed := range []uint64{11629316690298021066, 8290448660617985893} {
		r := mustRun(t, Options{Scenario: "concurrent-history", Seed: seed, MaxSteps: DefaultSteps})
		if len(r.History) != 10 {
			t.Fatal("missing operation")
		}
		for _, n := range r.Nodes {
			if n.Events != 5 || n.DurableCommit != n.DurableLast || n.Applied != n.DurableCommit {
				t.Fatalf("seed %d: follower did not converge %+v", seed, n)
			}
		}
	}
}
