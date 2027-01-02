package main

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReceiptAtListenerLimit(t *testing.T) {
	binary := os.Getenv("LOGMANTLE_TEST_NODE")
	if binary == "" {
		t.Skip("native voter required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ports, err := addresses()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	nodes, err := launchWithSlots(ctx, binary, dir, ports, 8, 512, 8)
	if err != nil {
		t.Fatal(err)
	}
	g := trialGroup{ctx: ctx, ports: ports, nodes: nodes, dir: dir, start: time.Now(),
		payload: []byte("receipt"), http: http.Client{Timeout: 350 * time.Millisecond}}
	defer func() {
		g.http.CloseIdleConnections()
		for _, c := range g.clients {
			c.Close()
		}
		for _, child := range nodes {
			if child != nil {
				if err := child.stop(syscall.SIGTERM); err != nil {
					t.Error(err)
				}
			}
		}
	}()
	g.leader, err = ready(ctx, ports, 0)
	if err != nil {
		t.Fatal(err)
	}
	dial := func() *streamclient.Client {
		c, err := streamclient.Dial(ports[g.leader+2], benchCluster, g.leader, demokit.TLSFiles(filepath.Join(dir, "client"), "stream"))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	for range 8 {
		g.clients = append(g.clients, dial())
	}
	if err := g.probe(&startup{}); err != nil {
		t.Fatal(err)
	}
	var record trialResult
	for w := range 64 {
		a, err := g.issue(w, 1, g.start)
		if err != nil || a.Offset != uint64(w+1) {
			t.Fatal(w, a.Offset, err)
		}
		record.Failed = append(record.Failed, failure{Worker: w, Sequence: 1, Err: "unknown"})
	}
	// Reproduce the old diagnostic's extra dial under the same ceiling.
	req := &wire.AppendRequest{Producer: "producer-0", Sequence: 1, Payload: g.payload}
	extra := dial()
	probe, stop := context.WithTimeout(ctx, 3*time.Second)
	_, err = extra.LookupReceipt(probe, req)
	stop()
	extra.Close()
	if code := status.Code(err); code != codes.Unavailable && code != codes.DeadlineExceeded {
		t.Fatal("expected saturation on ninth channel", code)
	}
	g.reconcileFailures(&record)
	if record.Success != 0 || len(record.Failed) != 64 {
		t.Fatal("diagnostics changed results")
	}
	for w, f := range record.Failed {
		if f.ResolvedOffset != uint64(w+1) || f.Err != "unknown" {
			t.Fatal(w, f)
		}
	}
	page, err := g.clients[0].Fetch(ctx, &wire.FetchRequest{Offset: 1, MaxRecords: 1})
	if err != nil || page.HighWater != 64 {
		t.Fatal("borrowed channel closed or stream changed", err)
	}
}
