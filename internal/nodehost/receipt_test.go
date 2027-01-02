package nodehost

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNetworkReceiptAtCapacity(t *testing.T) {
	cfgs, author, _ := testkit.StreamConfigs(t, "stream-test")
	// Use the production heartbeat and RPC budgets. Coverage and cold
	// TLS setup can stall a 30 ms test clock during synchronous writes.
	const end = limits.Entries
	for _, cfg := range cfgs[1:] {
		cfg.Runtime.TickMS, cfg.Runtime.PeerTimeoutMS = 0, 0
		if err := Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		disk, err := storage.OpenExisting(cfg.Runtime.DataDir, storage.Options{Identity: cfg.Identity(), V2: true, FollowPacked: true})
		if err != nil {
			t.Fatal(err)
		}
		entries := make([]raftpb.Entry, end-3)
		for i := range entries {
			entries[i] = raftpb.Entry{Index: uint64(i + 4), Term: 1, Data: []byte{8, 1, 16, 1, 26, 0}}
		}
		if err := disk.Save(entries, raftpb.HardState{Term: 1, Commit: end}); err != nil {
			t.Fatal(err)
		}
	}
	var nodes [4]*Host
	var clients [4]*streamclient.Client
	start := func(id uint64) {
		t.Helper()
		n, err := Start(t.Context(), cfgs[id])
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
		t.Cleanup(func() {
			n.Stop()
			if err := n.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	for id := uint64(1); id <= 3; id++ {
		start(id)
		c, err := streamclient.Dial(cfgs[id].Runtime.ClientListen, "stream-test", id, author)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		clients[id] = c
	}
	var leader uint64
	elect := func(after uint64) {
		wait(t, func() bool {
			for id := uint64(1); id <= 3; id++ {
				if nodes[id] != nil {
					s := nodes[id].Status()
					if s.IsLeader && s.Applied > after {
						// A cached leader flag can outlive quorum. Require a
						// live current-term barrier and converged participants.
						for _, peer := range nodes[1:] {
							if peer == nil {
								continue
							}
							p := peer.Status()
							if p.Term != s.Term || p.Leader != id || p.Applied < s.Commit {
								return false
							}
						}
						ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
						defer cancel()
						if _, err := clients[id].Fetch(ctx, &wire.FetchRequest{Offset: 1}); err != nil || nodes[id].Status().Term != s.Term {
							return false
						}
						leader = id
						return true
					}
				}
			}
			return false
		})
	}
	elect(end)
	if _, err := clients[leader].Append(t.Context(), &wire.AppendRequest{Producer: "warm", Sequence: 1}); err != nil {
		t.Fatal(err)
	}
	req := &wire.AppendRequest{Producer: "p", Sequence: 1, Payload: []byte("B")}
	c := clients[leader]
	if _, err := c.Append(t.Context(), req); err != nil {
		t.Fatal(err)
	} // discard response
	if _, err := c.Append(t.Context(), &wire.AppendRequest{Producer: "q", Sequence: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Append(t.Context(), req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("full retry: %v", err)
	} else {
		t.Log(err)
	}
	for path, want := range map[string]int{"healthz": 200, "ownerz": 200, "read-readyz": 200, "readyz": 503} {
		resp, err := (&http.Client{Timeout: time.Second}).Get("http://" + cfgs[leader].Runtime.OperatorListen + "/" + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s status %d, want %d", path, resp.StatusCode, want)
		}
	}
	r, err := c.LookupReceipt(t.Context(), req)
	if err != nil || !r.Duplicate || r.Offset != limits.Entries-1 {
		t.Fatalf("recover: %v %v", r, err)
	}
	req.Payload = nil
	if _, err = c.LookupReceipt(t.Context(), req); status.Code(err) != codes.AlreadyExists {
		t.Fatal(err)
	}
	req.Sequence++
	if _, err = c.LookupReceipt(t.Context(), req); status.Code(err) != codes.NotFound {
		t.Fatal(err)
	}
	if _, err = clients[leader%3+1].LookupReceipt(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}

}
