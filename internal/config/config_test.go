package config

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/orivstelq/logmantle/internal/limits"
)

func TestDecode(t *testing.T) {
	base := "cluster_id = 'test-1'\nnode_id = 1\n"
	atLimit := base + "#" + strings.Repeat("x", limits.ConfigBytes-len(base)-1)
	tests := []struct {
		name, input string
		valid       bool
	}{
		{"valid", base, true},
		{"max bytes", atLimit, true},
		{"oversized", atLimit + "x", false},
		{"unknown", base + "unknown = 1", false},
		{"nested unknown", base + "[unknown]\nx = 1", false},
		{"duplicate", base + "node_id = 2", false},
		{"bad syntax", base + "[", false},
		{"missing cluster", "node_id = 1", false},
		{"missing node", "cluster_id = 'x'", false},
		{"invalid ID", "cluster_id = 'x'\nnode_id = 4", false},
		{"negative ID", "cluster_id = 'x'\nnode_id = -1", false},
		{"invalid cluster", "cluster_id = 'X'\nnode_id = 1", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := Decode(strings.NewReader(test.input))
			if (err == nil) != test.valid || test.valid && (cfg.ClusterID != "test-1" || cfg.NodeID != 1) {
				t.Fatalf("Decode = %#v, %v", cfg, err)
			}
		})
	}
}

func TestDecodeReadError(t *testing.T) {
	_, err := Decode(errorReader{})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v", err)
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestAppendBatchSize(t *testing.T) {
	const base = `cluster_id = "batch"
node_id = 1
[runtime]
data_dir = "data"
peer_listen = "127.0.0.1:7801"
peer_tls = {ca="ca", cert="cert", key="key"}
peers = [
  {id=1, address="127.0.0.1:7801"},
  {id=2, address="127.0.0.1:7802"},
  {id=3, address="127.0.0.1:7803"},
]
`
	for _, tc := range []struct {
		name, value string
		want        int
	}{
		{"omitted", "", 8},
		{"disabled", "1", 1},
		{"intermediate", "4", 4},
		{"maximum", "64", 64},
		{"zero", "0", 0},
		{"negative", "-1", 0},
		{"above maximum", "65", 0},
		{"fraction", "1.5", 0},
		{"string", "'8'", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := base
			if tc.value != "" {
				input += "append_batch_size = " + tc.value + "\n"
			}
			cfg, err := Decode(strings.NewReader(input))
			if tc.want == 0 {
				if err == nil {
					t.Fatalf("accepted append_batch_size = %s", tc.value)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			r, err := cfg.Node()
			if err != nil || r.AppendBatchSize == nil || *r.AppendBatchSize != tc.want {
				t.Fatalf("Node() = %+v, %v, want batch size %d", r, err, tc.want)
			}
		})
	}
}
