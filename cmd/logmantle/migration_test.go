package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/recovery"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMigrationCLI(t *testing.T) {
	dir := t.TempDir()
	files, err := filepath.Glob("../../internal/consensus/testdata/m3-node1/*.lm")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, filepath.Base(f)), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	_, legacy, err := storage.InspectLog(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		end  int
		high uint64
	}{{"empty", 3, 0}, {"binary", len(legacy), 2}, {"near", limits.Entries - 128, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			entries := append([]raftpb.Entry(nil), legacy[:min(tc.end, len(legacy))]...)
			for len(entries) < tc.end {
				entries = append(entries, raftpb.Entry{Index: uint64(len(entries) + 1), Term: entries[len(entries)-1].Term})
			}
			data, err := storage.EncodeImage("legacy-fixture", entries)
			if err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			src, dst := filepath.Join(root, "v1"), filepath.Join(root, "v2")
			if err = os.WriteFile(src, data, 0600); err != nil {
				t.Fatal(err)
			}
			call := func(args ...string) recovery.Report {
				c := command()
				var out bytes.Buffer
				c.SetOut(&out)
				c.SetArgs(append([]string{"storage", "migrate", src}, args...))
				if err := c.Execute(); err != nil {
					t.Fatal(err)
				}
				var r recovery.Report
				if err := json.Unmarshal(out.Bytes(), &r); err != nil {
					t.Fatal(err)
				}
				return r
			}
			r := call(dst, "--dry-run")
			if r.Version != 1 || r.HighWater != tc.high {
				t.Fatal(r)
			}
			if _, err = os.Stat(dst); !os.IsNotExist(err) {
				t.Fatal("dry run published files")
			}
			call(dst, "--cluster", "new", "--sha256", r.SHA256)
			check, err := storage.Inspect(filepath.Join(dst, "node-1"), nil)
			if err != nil || check.Version != 2 || check.Base != uint64(tc.end) || check.ClusterID != "new" {
				t.Fatal(check, err)
			}
			got, err := os.ReadFile(src)
			if err != nil || sha256.Sum256(data) != sha256.Sum256(got) {
				t.Fatal("source changed")
			}
		})
	}
}
