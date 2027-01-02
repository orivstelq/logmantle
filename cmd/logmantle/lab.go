package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orivstelq/logmantle/client"
	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/pelletier/go-toml/v2"
	"github.com/spf13/cobra"
)

// A lab capability can only be created by this explicit command. No config
// file, address, PID, executable or storage root is accepted from a caller.
func labCommand() *cobra.Command {
	return &cobra.Command{Use: "lab", Args: cobra.NoArgs, Short: "Open a disposable local three-voter fault lab", RunE: func(c *cobra.Command, _ []string) error {
		ctx, cancel := context.WithCancel(c.Context())
		defer cancel()
		l, err := newLab(ctx)
		if err != nil {
			return err
		}
		defer l.close()
		l.cfg.lab = l
		l.cfg.synthetic = true
		return serveConsole(ctx, c.OutOrStdout(), l.cfg)
	}}
}

type labVoter struct {
	path    string
	process *exec.Cmd
	done    chan struct{}
}

func (v *labVoter) start() error {
	if v.process != nil {
		select {
		case <-v.done:
		default:
			return errors.New("already running")
		}
	}
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(binary, "node", "run", "--file", v.path)
	if err = cmd.Start(); err != nil {
		return err
	}
	done := make(chan struct{})
	v.process, v.done = cmd, done
	go func() { _ = cmd.Wait(); close(done) }()
	return nil
}
func (v *labVoter) kill() error {
	if v.process == nil {
		return errors.New("no owned voter")
	}
	if err := v.process.Process.Kill(); err != nil {
		return err
	}
	<-v.done
	v.process = nil
	return nil
}

type labEvent struct {
	Order   uint64 `json:"order"`
	Action  string `json:"action"`
	Voter   int    `json:"voter"`
	Outcome string `json:"outcome"`
	Offset  uint64 `json:"offset"`
	Elapsed int64  `json:"elapsed_ms"`
}
type labLog struct {
	Version int        `json:"version"`
	Seed    int        `json:"seed"`
	Mode    string     `json:"mode"`
	Events  []labEvent `json:"events"`
}
type laboratory struct {
	mu         sync.Mutex
	cfg        consoleConfig
	root       string
	nodes      [3]labVoter
	links      [3][3]*labLink
	events     []labEvent
	began      time.Time
	order, seq uint64
	closed     bool
}

func newLab(ctx context.Context) (*laboratory, error) {
	root, err := os.MkdirTemp("", "logmantle-lab-")
	if err != nil {
		return nil, err
	}
	l := &laboratory{root: root, began: time.Now()}
	ok := false
	defer func() {
		if !ok {
			l.close()
		}
	}()
	ports, err := demoPorts()
	if err != nil {
		return nil, err
	}
	const cluster = "lab"
	creds, err := demokit.NewCredentials(cluster)
	if err != nil {
		return nil, err
	}
	user := filepath.Join(root, "client")
	if err = creds.Client.WriteDirectory(user); err != nil {
		return nil, err
	}
	auth := demokit.TLSFiles(user, "stream")
	l.cfg = consoleConfig{Identity: client.Config{ClusterID: cluster, CAFile: auth.CA, CertFile: auth.Cert, KeyFile: auth.Key}, Streams: [3]string(ports[3:6]), Operators: [3]string(ports[6:])}
	for i := range l.nodes {
		var peers []config.Peer
		for j := range 3 {
			peer := config.Peer{ID: uint64(j + 1), Address: ports[j]}
			if i != j {
				listener, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					return nil, err
				}
				link := &labLink{listener: listener, target: peer.Address, active: map[net.Conn]net.Conn{}}
				l.links[i][j] = link
				peer.Address = listener.Addr().String()
				link.work.Go(link.accept)
			}
			peers = append(peers, peer)
		}
		dir := filepath.Join(root, strconv.Itoa(i+1))
		if err = creds.Nodes[i+1].WriteDirectory(dir); err != nil {
			return nil, err
		}
		tls := demokit.TLSFiles(dir, "stream")
		cfg := config.Config{ClusterID: cluster, NodeID: uint64(i + 1), Runtime: &config.Runtime{
			OperatorPrincipal: "demo", SnapshotEntries: 8, DataDir: filepath.Join(dir, "data"), PeerListen: ports[i], PeerTLS: demokit.TLSFiles(dir, "peer"), Peers: peers, OperatorListen: ports[i+6], ClientListen: ports[i+3], ClientTLS: &tls}}
		data, err := toml.Marshal(cfg)
		if err != nil {
			return nil, err
		}
		l.nodes[i].path = filepath.Join(dir, "node.toml")
		if err = os.WriteFile(l.nodes[i].path, data, 0600); err != nil {
			return nil, err
		}
		if err = nodehost.Initialize(cfg); err != nil {
			return nil, err
		}
	}
	for i := range l.nodes {
		if err = l.nodes[i].start(); err != nil {
			return nil, err
		}
	}
	if err = sample(ctx, io.Discard, l.cfg); err != nil {
		return nil, err
	}
	l.record("start", 0, "ready", 0)
	ok = true
	return l, nil
}
func (l *laboratory) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.closed = true
	for i := range l.nodes {
		for _, link := range l.links[i] {
			if link != nil {
				link.listener.Close()
				link.block(true)
				link.work.Wait()
			}
		}
		if l.nodes[i].process != nil {
			_ = l.nodes[i].kill()
			<-l.nodes[i].done
		}
	}
	// Only the directory constructed above can reach this removal.
	_ = os.RemoveAll(l.root)
}
func (l *laboratory) record(action string, id int, outcome string, offset uint64) {
	l.order++
	l.events = append(l.events, labEvent{l.order, action, id, outcome, offset, time.Since(l.began).Milliseconds()})
	if len(l.events) > 128 {
		l.events = l.events[1:]
	}
}
func (l *laboratory) act(ctx context.Context, action, arg string) (labLog, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	bad := errors.New("invalid lab action")
	if l.closed || ctx.Err() != nil {
		return labLog{}, bad
	}
	id := 0
	switch action {
	case "kill", "restart", "partition", "delay":
		if arg != "1" && arg != "2" && arg != "3" {
			return labLog{}, bad
		}
		id = int(arg[0] - '0')
	case "heal", "compact", "retain", "lost", "retry", "append", "history":
		if arg != "" {
			return labLog{}, bad
		}
	default:
		return labLog{}, bad
	}
	if action != "history" {
		outcome, offset, err := l.perform(ctx, action, id)
		if err != nil {
			outcome = "unavailable"
			var ce *client.Error
			if errors.As(err, &ce) && ce.Kind == client.UnknownMutation {
				outcome = "unknown"
			}
		}
		l.record(action, id, outcome, offset)
	}
	return labLog{1, 42, "disposable", append([]labEvent{}, l.events...)}, nil
}
func (l *laboratory) perform(ctx context.Context, action string, id int) (string, uint64, error) {
	switch action {
	case "kill":
		return "stopped", 0, l.nodes[id-1].kill()
	case "restart":
		return "started", 0, l.nodes[id-1].start()
	case "partition", "delay", "heal":
		for i := range 3 {
			for j, p := range l.links[i] {
				if p == nil {
					continue
				}
				match := i+1 == id || j+1 == id
				p.delay.Store(match && action == "delay")
				p.block(match && action == "partition")
			}
		}
		return "configured", 0, nil
	}
	c, _, err := client.Discover(ctx, l.cfg.Identity, l.cfg.Streams)
	if err != nil {
		return "", 0, err
	}
	defer c.Close()
	if action == "retain" {
		b, err := c.SetRetention(ctx, 2, 4096)
		return "first-readable", b.FirstReadableOffset, err
	}
	if action == "lost" || action == "retry" {
		payload := []byte("synthetic-42-receipt")
		if action == "lost" {
			// Drop the application response. The next action must read the
			// authoritative outcome before retrying the identical sequence.
			_, err = c.Append(ctx, "incident", 1, payload)
			return "reply-discarded", 0, err
		}
		receipt, err := c.LookupReceipt(ctx, "incident", 1, payload)
		if err != nil {
			return "", 0, err
		}
		retry, err := c.Append(ctx, "incident", 1, payload)
		if err != nil {
			return "", 0, err
		}
		if !retry.Duplicate || retry.Offset != receipt.Offset {
			return "", 0, errors.New("conflicting retry")
		}
		return "duplicate", receipt.Offset, nil
	}
	count := 1
	if action == "compact" {
		count = 9
	}
	var r client.Receipt
	for range count {
		next := l.seq + 1
		r, err = c.Append(ctx, "lab-writer", next, []byte(fmt.Sprintf("synthetic-42-%06d", next)))
		if err != nil {
			return "", 0, err
		}
		l.seq = next
	}
	return "committed", r.Offset, nil
}

type delayedWriter struct {
	net.Conn
	link *labLink
}

func (w delayedWriter) Write(b []byte) (int, error) {
	if w.link.delay.Load() {
		time.Sleep(75 * time.Millisecond)
	}
	return w.Conn.Write(b)
}

type labLink struct {
	delay    atomic.Bool
	listener net.Listener
	target   string
	mu       sync.Mutex
	blocked  bool
	active   map[net.Conn]net.Conn
	work     sync.WaitGroup
}

func (l *labLink) block(blocked bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.blocked = blocked
	if blocked {
		for a, b := range l.active {
			a.Close()
			b.Close()
		}
	}
}

func (l *labLink) accept() {
	for {
		a, err := l.listener.Accept()
		if err != nil {
			return
		}
		l.mu.Lock()
		if l.blocked {
			l.mu.Unlock()
			a.Close()
			continue
		}
		b, err := net.DialTimeout("tcp", l.target, 100*time.Millisecond)
		if err != nil {
			l.mu.Unlock()
			a.Close()
			continue
		}
		l.active[a] = b
		l.mu.Unlock()
		l.work.Go(func() {
			defer func() {
				a.Close()
				b.Close()
				l.mu.Lock()
				delete(l.active, a)
				l.mu.Unlock()
			}()
			copied := make(chan struct{})
			go func() { io.Copy(delayedWriter{a, l}, b); a.Close(); b.Close(); close(copied) }()
			io.Copy(delayedWriter{b, l}, a)
			a.Close()
			b.Close()
			<-copied
		})
	}
}
