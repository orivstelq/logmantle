package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Refuse to issue any mutation if an authenticated channel fails its probe.
type offlineStream struct{ wire.StreamClient }

func (offlineStream) Fetch(context.Context, *wire.FetchRequest, ...grpc.CallOption) (*wire.FetchReply, error) {
	return nil, status.Error(codes.Unavailable, "unavailable")
}
func TestFailedProbe(t *testing.T) {
	g := trialGroup{ctx: t.Context(), clients: []*streamclient.Client{{StreamClient: offlineStream{}}}}
	var s startup
	if e := g.probe(&s); e == nil || s.WarmIssued != 0 || len(s.BarrierNS) != 1 || s.Stage != "authenticated-fetch" {
		t.Fatal(s, e)
	}
	if classify(context.DeadlineExceeded) != "unknown" {
		t.Fatal("deadline classified as rejection")
	}
}

type warmFailure struct {
	wire.StreamClient
	calls int
}

func (c *warmFailure) Append(context.Context, *wire.AppendRequest, ...grpc.CallOption) (*wire.AppendReply, error) {
	c.calls++
	return nil, status.Error(codes.Unavailable, "lost reply")
}

func TestWarmFailure(t *testing.T) {
	c := &warmFailure{}
	g := trialGroup{ctx: t.Context(), start: time.Now(), clients: []*streamclient.Client{{StreamClient: c}}}
	var result trialResult
	if err := g.warm(&result, 68, 117); err == nil || result.Startup.WarmIssued != 1 || c.calls != 1 ||
		len(result.Failed) != 1 || len(result.WarmHistory) != 1 || result.Warm != 0 || result.Attempts != 0 {
		t.Fatal("failed warmup lost, counted or repeated")
	}
	f := result.Failed[0]
	if f.Worker != 68 || f.Sequence != 117 || f.Err != "unknown" || f.DetailHash == [32]byte{} || f.ResolvedOffset != 0 {
		t.Fatal(f)
	}
}

func TestTrialRecovery(t *testing.T) {
	binary := os.Getenv("LOGMANTLE_TEST_NODE")
	if binary == "" {
		t.Skip("set LOGMANTLE_TEST_NODE to an absolute native development binary")
	}
	if !filepath.IsAbs(binary) {
		t.Fatal("absolute node binary required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ports, err := addresses()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	nodes, err := launchCluster(ctx, binary, dir, ports, 8, 4)
	if err != nil {
		t.Fatal(err)
	}
	var client *streamclient.Client
	closeGroup := func() {
		if client != nil {
			client.Close()
			client = nil
		}
		for i, v := range nodes {
			if v != nil {
				if e := v.stop(syscall.SIGTERM); e != nil {
					t.Error(e)
				}
				nodes[i] = nil
			}
		}
	}
	defer closeGroup()
	connect := func() {
		leader, e := ready(ctx, ports, 0)
		if e != nil {
			t.Fatal(e)
		}
		client, e = streamclient.Dial(ports[leader+2], benchCluster, leader, demokit.TLSFiles(filepath.Join(dir, "client"), "stream"))
		if e != nil {
			t.Fatal(e)
		}
	}
	connect()
	g := trialGroup{ctx: ctx, clients: []*streamclient.Client{client}}
	var s startup
	if err = g.probe(&s); err != nil {
		t.Fatal(err)
	}
	if _, err = client.SetRetention(ctx, &wire.RetentionRequest{MaxEvents: 1}); err != nil {
		t.Fatal(err)
	}
	// The observer deliberately discards the first reply, then tries the
	// same operation again. A conflicting request must have no second effect.
	base := time.Now()
	var history []attempt
	request := func(i int) *wire.AppendRequest {
		return &wire.AppendRequest{Producer: fmt.Sprintf("test-%d", i), Sequence: 1, Payload: []byte{byte(i)}}
	}
	for i, w := range []int{1, 1, 1, 2, 3, 4} {
		req := request(w)
		if i == 2 {
			req.Payload = []byte{9}
		}
		a := attempt{Worker: w, Sequence: 1, StartNS: time.Since(base).Nanoseconds()}
		reply, e := client.Append(ctx, req)
		a.EndNS = time.Since(base).Nanoseconds()
		if i == 2 {
			if status.Code(e) != codes.AlreadyExists || classify(e) != "rejected" {
				t.Fatal("expected conflict", e)
			}
			a.Outcome = classify(e)
		} else {
			if e != nil || reply.Offset != uint64(w) || reply.Duplicate != (i == 1) {
				t.Fatal(i, e, reply)
			}
			if i == 0 {
				a.Outcome = "unknown"
			} else {
				a.Outcome = "receipt"
				a.Offset = reply.Offset
			}
		}
		history = append(history, a)
	}
	a, e := account(history, 1, time.Since(base).Nanoseconds())
	if e != nil || a.Issued != 6 || a.Unknown != 1 || a.Rejected != 1 || a.Receipts != 4 || a.Pending != 0 {
		t.Fatal(a, e)
	}
	if _, err = clusterSyncs(ctx, ports, 4); err != nil {
		t.Fatal(err)
	}
	closeGroup()
	for id := 1; id <= 3; id++ {
		sub := filepath.Join(dir, fmt.Sprint(id))
		nodes[id], err = startChild(binary, filepath.Join(sub, "node.toml"), filepath.Join(sub, "restart.log"))
		if err != nil {
			t.Fatal(err)
		}
	}
	connect()
	seen := map[uint64]bool{}
	for i := 1; i <= 4; i++ {
		r, e := client.LookupReceipt(ctx, request(i))
		if e != nil || r.Offset != uint64(i) || seen[r.Offset] {
			t.Fatal(i, e, r)
		}
		seen[r.Offset] = true
	}
	page, e := client.Fetch(ctx, &wire.FetchRequest{Offset: 4, MaxRecords: 1})
	if e != nil || page.HighWater != 4 || page.FirstReadableOffset != 4 || len(page.Events) != 1 || string(page.Events[0].Payload) != string([]byte{4}) {
		t.Fatal(page, e)
	}
	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}
	t.Logf("six attempts, four logical IDs, four receipts, one unknown, one conflict, four durable offsets, one retained record. history=%+v", history)
}

func TestVoterSample(t *testing.T) {
	ids := []string{"17", "8", "12"}
	if total, per, ok := voterSample("8 100 12 20 17 70", ids); !ok || total != 190 || per != [3]uint64{70, 100, 20} {
		t.Fatal(total, per, ok)
	}
	for _, row := range []string{"17 3 12 4", "17 3 12 4 17 3", "17 3 9 4 8 4", "17 0 8 2 12 3", "17 1 8 3 12 -2"} {
		if _, _, ok := voterSample(row, ids); ok {
			t.Fatal(row)
		}
	}
}

func TestWindowLimits(t *testing.T) {
	m, w, size := *trialMode, *windowMiB, *trialSize
	defer func() { *trialMode, *windowMiB, *trialSize = m, w, size }()
	*trialMode, *trialSize = "window", 16384
	for _, n := range []int{-1, 0, 64, 128} {
		*windowMiB = n
		if r, err := qualification("", 8); err == nil || r.Startup.Stage != "" {
			t.Fatal(n, err)
		}
	}
}

func TestChannelLimit(t *testing.T) {
	m, n, slots, exclusive := *trialMode, *trialWorkers, *listenerSlots, *dedicated
	defer func() { *trialMode, *trialWorkers, *listenerSlots, *dedicated = m, n, slots, exclusive }()
	*trialMode, *trialWorkers, *listenerSlots, *dedicated = "short", 16, 8, true
	if r, err := qualification("", 8); err == nil || r.Startup.Stage != "" {
		t.Fatal("listener overcommit")
	}
	*trialMode, *listenerSlots = "sustained", 16
	if r, err := qualification("", 8); err == nil || r.Startup.Stage != "" {
		t.Fatal("diagnostics in scored trial")
	}
}
