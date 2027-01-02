package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
)

func TestStatusCapture(t *testing.T) {
	data, err := json.Marshal(consensus.Status{ID: 1, Term: 2, Last: 5, Commit: 4, Applied: 3})
	if err != nil {
		t.Fatal(err)
	}
	valid := string(data)
	for _, tc := range []struct {
		code int
		body string
		ok   bool
	}{
		{200, valid, true},
		{200, `{"ID":1}`, false},
		{200, strings.Replace(valid, `"Stopped":false`, `"Stopped":null`, 1), false},
		{200, strings.Replace(valid, `"Commit":4`, `"Commit":6`, 1), false},
		{200, `{"ID":1`, false},
		{200, valid + "{}", false},
		{200, strings.Replace(valid, `"ID":1`, `"ID":2`, 1), false},
		{200, strings.Replace(valid, `"Stopped":false`, `"Stopped":true`, 1), false},
		{200, strings.Repeat(" ", 1<<20) + valid, false},
		{503, valid, false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.code)
			_, _ = io.WriteString(w, tc.body)
		}))
		var v consensus.Status
		err := readStatus(srv.Client(), srv.Listener.Addr().String(), 1, &v)
		srv.Close()
		if (err == nil) != tc.ok || (v.ID == 1) != tc.ok {
			t.Fatalf("status %d valid %t: %v", tc.code, tc.ok, err)
		}
	}
}

func TestPeriodicSweep(t *testing.T) {
	g := trialGroup{start: time.Now(), http: http.Client{Timeout: 350 * time.Millisecond}}
	defer g.http.CloseIdleConnections()
	// All three handlers must arrive before any can respond. Fail
	// just the middle voter and preserve the other two responses.
	started := make(chan struct{})
	var requests [3]atomic.Int32
	var entered atomic.Int32
	for i := range 3 {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests[i].Add(1)
			if entered.Add(1) == 3 {
				close(started)
			}
			select {
			case <-started:
			case <-r.Context().Done():
				return
			}
			if i == 1 {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(consensus.Status{ID: uint64(i + 1), Term: 2})
		}))
		defer srv.Close()
		g.ports[i+6] = srv.Listener.Addr().String()
	}
	s := g.sweep(0, true)
	if len(s.Errors) != 1 || s.StatusErrors[1] == [32]byte{} ||
		s.Status[0].ID != 1 || s.Status[1].ID != 0 || s.Status[2].ID != 3 {
		t.Fatal("lost or hidden response", s.Errors)
	}
	for i := range 3 {
		if requests[i].Load() != 1 || s.StatusStartNS[i] < s.StartedNS ||
			s.StatusNS[i] <= 0 || s.StatusStartNS[i]+s.StatusNS[i] > s.AtNS {
			t.Fatal("invalid request interval", i, s.StatusStartNS, s.StatusNS)
		}
	}
}
