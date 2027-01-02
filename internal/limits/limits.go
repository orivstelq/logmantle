// Package limits defines the resource ceilings shared by storage, Raft and simulation.
package limits

const (
	SnapshotBytes = 34 << 20
	MaxIndex      = 1<<62 - 1
	ConfigBytes   = 16 << 10
	PayloadBytes  = 64 << 10
	SegmentBytes  = 1 << 20
	StorageBytes  = 32 << 20
	Entries       = 32_768
	Segments      = 512
	Operations    = 128
	MessageBytes  = 256 << 10
	Messages      = 1_024
	SimSteps      = 20_000
)

// Extended storage does not expand the WAL, individual RPCs, payloads,
// or event count. It supports 8192 live 16 KiB records, not 131072 1 KiB
// records. Two MiB covers bounded indexing, receipts and checkpoints.
const (
	ExtendedRetention = 128 << 20
	ExtendedImage     = ExtendedRetention + 2<<20
)
