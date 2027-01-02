package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/orivstelq/logmantle/client"
	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/pelletier/go-toml/v2"
	"github.com/spf13/cobra"
)

type consoleConfig struct {
	lab       *laboratory
	synthetic bool
	Identity  client.Config
	Streams   [3]string
	Operators [3]string
}

func demoCommand() *cobra.Command {
	var once, discard bool
	c := &cobra.Command{Use: "demo", Short: "Run a new disposable loopback cluster and read-only console", Args: cobra.NoArgs,
		RunE: func(c *cobra.Command, _ []string) error { return runDemo(c.Context(), c.OutOrStdout(), once, discard) }}
	c.Flags().BoolVar(&once, "once", false, "check the complete sample and exit without serving a console")
	c.Flags().BoolVar(&discard, "discard", false, "remove only this run's newly generated temporary directory on exit")
	return c
}

func demoPorts() ([9]string, error) {
	var addresses [9]string
	for i := range addresses {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return addresses, err
		}
		defer l.Close()
		addresses[i] = l.Addr().String()
	}
	return addresses, nil
}

func runDemo(ctx context.Context, out io.Writer, once, discard bool) (ret error) {
	dir, err := os.MkdirTemp("", "logmantle-demo-")
	if err != nil {
		return err
	}
	if discard {
		defer func() { ret = errors.Join(ret, os.RemoveAll(dir)) }()
	}
	fmt.Fprintln(out, "Disposable state", dir)
	ports, err := demoPorts()
	if err != nil {
		return err
	}
	const cluster = "local-demo"
	creds, err := demokit.NewCredentials(cluster)
	if err != nil {
		return err
	}
	user := filepath.Join(dir, "client")
	if err := creds.Client.WriteDirectory(user); err != nil {
		return err
	}
	tls := demokit.TLSFiles(user, "stream")
	setup := consoleConfig{synthetic: true, Identity: client.Config{ClusterID: cluster, CAFile: tls.CA, CertFile: tls.Cert, KeyFile: tls.Key}, Streams: [3]string(ports[3:6]), Operators: [3]string(ports[6:])}
	var peers []config.Peer
	for i, addr := range ports[:3] {
		peers = append(peers, config.Peer{ID: uint64(i + 1), Address: addr})
	}
	var configs [3]config.Config
	for i := range configs {
		id := uint64(i + 1)
		path := filepath.Join(dir, fmt.Sprintf("node%d", id))
		if err := creds.Nodes[id].WriteDirectory(path); err != nil {
			return err
		}
		server := demokit.TLSFiles(path, "stream")
		cfg := config.Config{ClusterID: cluster, NodeID: id, Runtime: &config.Runtime{
			DataDir: filepath.Join(path, "data"), PeerListen: ports[i], PeerTLS: demokit.TLSFiles(path, "peer"), Peers: peers,
			OperatorListen: setup.Operators[i], ClientListen: setup.Streams[i], ClientTLS: &server}}
		raw, err := toml.Marshal(cfg)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(path, "node.toml"), raw, 0600); err != nil {
			return err
		}
		if err := nodehost.Initialize(cfg); err != nil {
			return err
		}
		configs[i] = cfg
	}
	var hosts []*nodehost.Host
	defer func() {
		for _, h := range hosts {
			h.Stop()
		}
		for _, h := range hosts {
			ret = errors.Join(ret, h.Wait())
		}
	}()
	for _, cfg := range configs {
		h, err := nodehost.Start(ctx, cfg)
		if err != nil {
			return err
		}
		hosts = append(hosts, h)
	}
	if err := sample(ctx, out, setup); err != nil {
		return err
	}
	for _, h := range hosts {
		s := h.Status()
		fmt.Fprintf(out, "Voter %d  term %d  leader %d  commit %d  applied %d  events %d\n", s.ID, s.Term, s.Leader, s.Commit, s.Applied, s.Events)
	}
	if once {
		return nil
	}
	return serveConsole(ctx, out, setup)
}

func sample(parent context.Context, out io.Writer, setup consoleConfig) error {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	var c *client.Client
	for {
		var id uint64
		var err error
		c, id, err = client.Discover(ctx, setup.Identity, setup.Streams)
		if err == nil {
			fmt.Fprintln(out, "Ready leader", id)
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("discover leader: %w", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	defer c.Close()
	for i, payload := range [][]byte{[]byte("line started"), {0, 255, 42}, []byte("line stopped")} {
		r, err := c.Append(ctx, "line", uint64(i+1), payload)
		if err != nil {
			return err
		}
		if r.Offset != uint64(i+1) || r.Duplicate {
			return errors.New("unexpected demo receipt")
		}
	}
	page, err := c.Fetch(ctx, 1, client.FetchOptions{})
	if err != nil {
		return err
	}
	if len(page.Events) != 3 || !bytes.Equal(page.Events[1].Payload, []byte{0, 255, 42}) {
		return errors.New("binary sample mismatch")
	}
	fmt.Fprintln(out, "Fetched committed offsets 1 through 3")
	if err := c.CommitCheckpoint(ctx, "reader", 2); err != nil {
		return err
	}
	p, err := c.Progress(ctx, "reader")
	if err != nil {
		return err
	}
	if p.Checkpoint != 2 || p.Lag != 1 {
		return errors.New("invalid sample progress")
	}
	fmt.Fprintln(out, "Consumer reader  checkpoint 2  lag 1")
	return nil
}
