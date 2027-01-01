package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
