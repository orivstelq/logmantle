package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/orivstelq/logmantle/internal/sim"
)

func TestConsoleBoundary(t *testing.T) {
	const host = "127.0.0.1:39401"
	const origin = "http://" + host
	handler := consoleHandler(host, "local-test", consoleConfig{})
	for _, tc := range []struct {
		method, path, host, origin, auth, body string
		status                                 int
	}{
		{"GET", "/", host, "", "", "", 200},
		{"GET", "/stream", host, "", "", "", 404},
		{"GET", "/../go.mod", host, "", "", "", 404},
		{"GET", "/", "other.example", "", "", "", 403},
		{"POST", "/stream", host, origin, "", "1", 403},
		{"POST", "/stream", host, "", "Bearer local-test", "1", 403},
		{"POST", "/stream", host, "null", "Bearer local-test", "1", 403},
		{"POST", "/progress", host, "https://other.example", "Bearer local-test", "reader", 403},
		{"POST", "/progress", host, origin, "Bearer local-test", strings.Repeat("x", 65), 413},
		{"POST", "/stream", host, origin, "Bearer local-test", "0", 400},
		{"POST", "/progress", host, origin, "Bearer local-test", "other/reader", 400},
		{"GET", "/lab.js", host, "", "", "", 404},
		{"POST", "/lab/fault/kill", host, origin, "Bearer local-test", "1", 400},
		{"POST", "/append", host, origin, "Bearer local-test", "1", 400},
	} {
		r := httptest.NewRequest(tc.method, origin+tc.path, strings.NewReader(tc.body))
		r.Host = tc.host
		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}
		r.Header.Set("Authorization", tc.auth)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.status || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Content-Security-Policy") == "" || strings.Contains(w.Body.String(), "local-test") {
			t.Errorf("%s %s got %d", tc.method, tc.path, w.Code)
		}
	}
}

func TestBundledRecordings(t *testing.T) {
	for _, name := range []string{"healthy", "leader-before-quorum", "lost-reply", "snapshot-catchup", "compaction-under-load"} {
		r, err := sim.Run(sim.Options{Scenario: name, MaxSteps: sim.DefaultSteps, Seed: 42})
		if err != nil || r.Failure != nil || r.Invariants != "passed" || r.Checker != "ok" {
			t.Fatalf("%s: %v %+v", name, err, r.Failure)
		}
		want, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		got, err := assets.ReadFile("web/demo/" + name + ".json")
		if err != nil || !bytes.Equal(bytes.TrimSpace(got), want) {
			t.Fatalf("stale recording %s: %v", name, err)
		}
	}
}

func TestNativeDemo(t *testing.T) {
	var out bytes.Buffer
	if err := runDemo(t.Context(), &out, true, true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "checkpoint 2  lag 1") {
		t.Fatal("no verified progress")
	}
}

func TestLabTargets(t *testing.T) {
	l := &laboratory{}
	for _, test := range [][2]string{{"kill", "12345"}, {"restart", "0"}, {"partition", "host"}, {"reset", ""}, {"append", "/data"}, {"delay", "127.0.0.1:80"}} {
		if _, err := l.act(t.Context(), test[0], test[1]); err == nil {
			t.Fatal("unauthorized target", test[0])
		}
	}
	for i := range 160 {
		l.record("append", 0, "committed", uint64(i+1))
	}
	if len(l.events) != 128 || l.events[0].Order != 33 {
		t.Fatal("timeline not bounded")
	}
}
