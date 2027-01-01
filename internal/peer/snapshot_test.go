package peer

import (
	"context"
	"crypto/sha256"
	"fmt"
	"google.golang.org/protobuf/encoding/protowire"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/testkit"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func peerFixture(t testing.TB) (*Transport, *grpc.ClientConn) {
	t.Helper()
	cfg, _ := testkit.Configs(t, "transfer")
	r, err := cfg[1].Node()
	if err != nil {
		t.Fatal(err)
	}
	server, err := New(cfg[1].Identity(), r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	m, err := secure.Load(cfg[2].Runtime.PeerTLS)
	if err != nil {
		t.Fatal(err)
	}
	c, err := grpc.NewClient("passthrough:///"+r.PeerListen, grpc.WithTransportCredentials(credentials.NewTLS(m.Client(secure.PeerName("transfer", 1)))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return server, c
}

func TestAuthenticatedPeerSnapshotInterruptions(t *testing.T) {
	server, conn := peerFixture(t)
	server.Start(t.Context())
	for _, kind := range []string{"truncated", "digest", "unordered", "cluster", "destination", "sender", "total", "stale", "cancel"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			call, err := wire.NewPeerClient(conn).Install(ctx)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte("test")
			hash := sha256.Sum256(data)
			c := &wire.SnapshotChunk{ClusterId: "transfer", SenderId: 2, DestinationId: 1, LeaderTerm: 2, Index: 5, Term: 1, Total: 4, Data: data, Digest: hash[:]}
			switch kind {
			case "truncated":
				c.Total = chunkBytes + 10
				c.Data = make([]byte, chunkBytes)
			case "digest":
				c.Digest[0]++
			case "unordered":
				c.Offset = 1
			case "cluster":
				c.ClusterId = "other"
			case "destination":
				c.DestinationId = 3
			case "sender":
				c.SenderId = 3
			case "total":
				c.Total = limits.SnapshotBytes + 1
			case "stale":
				c.Term = 3
			case "cancel":
				c.Total = chunkBytes + 1
				c.Data = make([]byte, chunkBytes)
			}
			if err = call.Send(c); err != nil {
				t.Fatal(err)
			}
			if kind == "cancel" {
				cancel()
			}
			if _, err = call.CloseAndRecv(); err == nil {
				t.Fatal("accepted invalid snapshot")
			}
			if ctx.Err() != nil && kind != "cancel" {
				t.Fatal("hung waiting for owner")
			}
		})
	}
}

// BenchmarkPeerRPC keeps the persistent stream experiment out of production.
// Both modes enforce the same TLS identity, queue, frame and per-frame ack.
func BenchmarkPeerRPC(b *testing.B) {
	for _, size := range []int{0, 128, 1024, 16384} {
		for _, mode := range []string{"unary", "stream"} {
			b.Run(fmt.Sprintf("%s/%d", mode, size), func(b *testing.B) {
				tr, conn := peerFixture(b)
				desc := grpc.StreamDesc{StreamName: "Deliver", ClientStreams: true, ServerStreams: true, Handler: func(_ any, in grpc.ServerStream) error {
					for {
						var frame wire.PeerMessage
						if err := in.RecvMsg(&frame); err != nil {
							if err == io.EOF {
								return nil
							}
							return err
						}
						ack, err := tr.Deliver(in.Context(), &frame)
						if err != nil {
							return err
						}
						if err = in.SendMsg(ack); err != nil {
							return err
						}
					}
				}}
				tr.server.RegisterService(&grpc.ServiceDesc{ServiceName: "test.Peer", HandlerType: (*wire.PeerServer)(nil), Streams: []grpc.StreamDesc{desc}}, tr)
				tr.Start(b.Context())
				ctx, cancel := context.WithTimeout(b.Context(), 30*time.Second)
				defer cancel()
				client := wire.NewPeerClient(conn)
				var stream grpc.ClientStream
				if mode == "stream" {
					var err error
					stream, err = conn.NewStream(ctx, &desc, "/test.Peer/Deliver")
					if err != nil {
						b.Fatal(err)
					}
				}
				call := func(i uint64) {
					msg := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 2, To: 1, Term: 2, Commit: i}
					if size > 0 {
						msg.Type = raftpb.MsgApp
						msg.Entries = []raftpb.Entry{{Index: i + 5, Term: 2, Data: protowire.AppendBytes([]byte{8, 2, 16, 1, 26}, make([]byte, size))}}
						msg.Index = i + 4
						if msg.Index > 0 {
							msg.LogTerm = 2
						}
					}
					data, err := msg.Marshal()
					if err != nil {
						b.Fatal(err)
					}
					frame := &wire.PeerMessage{ClusterId: "transfer", SenderId: 2, DestinationId: 1, RaftMessage: data}
					if stream == nil {
						_, err = client.Deliver(ctx, frame)
					} else if err = stream.SendMsg(frame); err == nil {
						err = stream.RecvMsg(&wire.PeerAccepted{})
					}
					if err != nil {
						b.Fatal(err)
					}
					if (<-tr.Inbox()).Message.Commit != i {
						b.Fatal("out of order")
					}
				}
				call(0)
				const window = 4096
				timings := make([]time.Duration, min(b.N, window))
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					start := time.Now()
					call(uint64(i + 1))
					timings[i%window] = time.Since(start)
				}
				b.StopTimer()
				slices.Sort(timings)
				b.ReportMetric(float64(timings[(len(timings)-1)*99/100].Nanoseconds())/1000, "p99-us")
			})
		}
	}
}
