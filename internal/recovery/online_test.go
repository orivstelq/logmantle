package recovery

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNetworkOnlineRestore(t *testing.T) {
	t.Run("inline", func(t *testing.T) { networkRestore(t, false, false) })
	t.Run("packed", func(t *testing.T) { networkRestore(t, true, false) })
	t.Run("extended", func(t *testing.T) { networkRestore(t, true, true) })
}

func networkRestore(t *testing.T, packed, extended bool) {
	cfg, auth, other := testkit.StreamConfigs(t, "online")
	var nodes [4]*nodehost.Host
	for _, c := range cfg[1:] {
		c.Runtime.PackedSnapshots, c.Runtime.Extended = &packed, extended
		c.Runtime.OperatorPrincipal = "operator"
		c.Runtime.SnapshotEntries = 5
		c.Runtime.TickMS = 100
		if err := nodehost.Initialize(c); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range cfg[1:] {
		h, err := nodehost.Start(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		nodes[c.NodeID] = h
		t.Cleanup(func() {
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Error(err)
			}
		})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var id uint64
	for id == 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
		for _, h := range nodes[1:] {
			if s := h.Status(); s.IsLeader && s.Applied >= 4 {
				id = s.ID
			}
		}
	}
	c, err := streamclient.Dial(cfg[id].Runtime.ClientListen, "online", id, auth)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	denied, err := streamclient.Dial(cfg[id].Runtime.ClientListen, "online", id, other)
	if err != nil {
		t.Fatal(err)
	}
	defer denied.Close()
	root := t.TempDir()
	path := filepath.Join(root, "backup")
	if _, err = Online(ctx, denied, "online", path); status.Code(err) != codes.PermissionDenied {
		t.Fatal(err)
	}
	if _, err = denied.SetRetention(ctx, &wire.RetentionRequest{MaxEvents: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatal(err)
	}
	if _, err = c.SetRetention(ctx, &wire.RetentionRequest{MaxEvents: 4}); err != nil {
		t.Fatal(err)
	}
	appendEvent := func(i int) error {
		r, err := c.Append(ctx, &wire.AppendRequest{Producer: "p", Sequence: uint64(i), Payload: bytes.Repeat([]byte{byte(i)}, 48000)})
		if err != nil {
			return err
		}
		if r.Offset != uint64(i) {
			return fmt.Errorf("wrong offset %d", r.Offset)
		}
		return nil
	}
	for i := 1; i <= 6; i++ {
		if err = appendEvent(i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = c.CommitCheckpoint(ctx, &wire.CommitCheckpointRequest{Group: "g", Offset: 1}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		for i := 7; i <= 20; i++ {
			if err := appendEvent(i); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	r, err := Online(ctx, c, "online", path)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	version := 2
	if extended {
		version = 3
	}
	if err != nil || r.HighWater < 6 || r.HighWater > 20 || r.First != r.HighWater-3 || r.Version != version {
		t.Fatal(r, err)
	}
	if check, err := Verify(path); err != nil || r != check {
		t.Fatal(check, err)
	}
	dest := filepath.Join(root, "new")
	if _, err = Restore(path, dest, "fresh", r.SHA256); err != nil {
		t.Fatal(err)
	}
	if _, err = Restore(path, dest, "fresh", r.SHA256); err == nil {
		t.Fatal("replaced a published group")
	}
	restored, dirs := openFormatGroup(t, dest, "fresh", true, extended, extended)
	n := restored.nodes[1]
	a, err := n.LookupReceipt("operator", "p", r.HighWater, bytes.Repeat([]byte{byte(r.HighWater)}, 48000), 100)
	if restored.result(t, a, err).Offset != r.HighWater {
		t.Fatal("missing receipt")
	}
	a, err = n.ReadCheckpoint("operator", "g", 100)
	if restored.result(t, a, err).Offset != 1 {
		t.Fatal("checkpoint changed")
	}
	a, err = n.Fetch(r.First, 4, 256<<10, 100)
	page := restored.result(t, a, err).Page
	if len(page.Events) != 4 || page.HighWater != r.HighWater {
		t.Fatal("wrong recovery point")
	}
	for i, e := range page.Events {
		if !bytes.Equal(e.Payload, bytes.Repeat([]byte{byte(r.First + uint64(i))}, 48000)) {
			t.Fatal("payload mismatch")
		}
	}
	for _, v := range restored.nodes[1:] {
		v.Stop()
	}
	if _, err = Backup(filepath.Join(root, "offline"), dirs); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt([]byte{0xff}, 100); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if _, err = Verify(path); err == nil {
		t.Fatal("accepted corrupt backup")
	}
}
