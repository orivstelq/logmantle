package consensus

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

func TestExtendedIdentityAndRanges(t *testing.T) {
	if retentionLimit(false) != 32<<20 || retentionLimit(true) != 128<<20 {
		t.Fatal("retention contract changed")
	}
	s := streamState{extended: true, maxBytes: limits.ExtendedRetention, maxEvents: limits.Entries}
	s.addEvent(4, "abc")
	s.addEvent(6, "def")
	var b bytes.Buffer
	if err := s.emitImage("source", 7, 2, nil, func(_ uint64, data []byte) error {
		_, err := b.Write(data)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	data := b.Bytes()
	if _, err := decodeState(data); err == nil {
		t.Fatal("legacy accepted an extended image")
	}
	for i := range data {
		if _, err := decodeExtended(bytes.NewReader(data[:i]), i); err == nil {
			t.Fatalf("accepted prefix %d", i)
		}
	}
	stage, err := parseStage(bytes.NewReader(data), len(data))
	if err != nil || stage.im.state.bytes != 6 || stage.im.state.events[0].Payload != "" {
		t.Fatal("expected disk ranges", err)
	}
	digest := sha256.Sum256(data)
	snap := raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: 7, Term: 2, ConfState: fixedVoters()}, Data: digest[:]}
	if !stage.matches(snap) {
		t.Fatal("missing stage")
	}
	snap.Metadata.Index++
	if stage.matches(snap) {
		t.Fatal("matched a different generation")
	}
	emit := func(uint64, []byte) error { return nil }
	if err := stage.source("source")(nil, emit); err != nil {
		t.Fatal(err)
	}
	data[imageHeader("source")+16] ^= 1
	if stage.source("target")(nil, emit) == nil {
		t.Fatal("restored changed data")
	}
	if _, err := parseStage(bytes.NewReader(data), len(data)); err == nil {
		t.Fatal("accepted corrupt image")
	}
}
