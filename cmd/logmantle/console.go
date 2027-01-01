package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/orivstelq/logmantle/client"
	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/rpcbound"
	"github.com/spf13/cobra"
)

//go:embed web/console.html web/lab.js web/style.css web/app.js web/replay.js web/demo/*.json
var assets embed.FS

func consoleCommand() *cobra.Command {
	var cfg consoleConfig
	cmd := &cobra.Command{Use: "console node1.toml node2.toml node3.toml", Short: "Open a local read-only console with stream client credentials", Args: cobra.ExactArgs(3),
		RunE: func(cmd *cobra.Command, args []string) error {
			for i, path := range args {
				c, err := config.Load(path)
				if err != nil {
					return err
				}
				r, err := c.Node()
				if err != nil {
					return err
				}
				if c.NodeID != uint64(i+1) || i > 0 && cfg.Identity.ClusterID != c.ClusterID || r.ClientListen == "" {
					return errors.New("supply three stream-enabled voters in ID order from one cluster")
				}
				cfg.Identity.ClusterID = c.ClusterID
				cfg.Streams[i], cfg.Operators[i] = r.ClientListen, r.OperatorListen
			}
			check := cfg.Identity
			check.Address, check.VoterID = cfg.Streams[0], 1
			cli, err := client.New(check)
			if err != nil {
				return err
			}
			cli.Close()
			return serveConsole(cmd.Context(), cmd.OutOrStdout(), cfg)
		}}
	cmd.Flags().StringVar(&cfg.Identity.CAFile, "ca", "", "stream CA")
	cmd.Flags().StringVar(&cfg.Identity.CertFile, "cert", "", "client certificate")
	cmd.Flags().StringVar(&cfg.Identity.KeyFile, "key", "", "client private key file")
	return cmd
}

func serveConsole(ctx context.Context, out io.Writer, cfg consoleConfig) error {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer l.Close()
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return err
	}
	token := hex.EncodeToString(secret)
	// A private link transports the capability in a fragment. The HTTP
	// server never receives it in the request URL or writes it to logs.
	launch, err := os.CreateTemp("", "logmantle-open-*.html")
	if err != nil {
		return err
	}
	defer os.Remove(launch.Name())
	host := l.Addr().String()
	_, err = fmt.Fprintf(launch, `<!doctype html><html lang="en"><meta name="referrer" content="no-referrer"><title>Logmantle</title><a href="http://%s/#%s" rel="noreferrer">Open Logmantle console</a></html>`, host, token)
	if err := errors.Join(err, launch.Close()); err != nil {
		return err
	}
	fmt.Fprintln(out, "Open the private console link file", launch.Name())
	fmt.Fprintln(out, "Press Ctrl+C to stop.")
	srv := &http.Server{Handler: consoleHandler(host, token, cfg), ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 7 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 8192, BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(rpcbound.Limit(l, 12)) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		deadline, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		defer srv.Close()
		return srv.Shutdown(deadline)
	}
}

type observation struct {
	ReadReady bool
	Status    *consensus.Status
	Ready     bool
	Time      time.Time
}

func (cfg consoleConfig) observe(ctx context.Context, i int) observation {
	addr := cfg.Operators[i]
	transport := &http.Transport{DisableKeepAlives: true, MaxResponseHeaderBytes: 8192}
	probe := http.Client{Transport: transport, Timeout: 700 * time.Millisecond, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	get := func(path string) ([]byte, bool) {
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+addr+path, nil)
		if err != nil {
			return nil, false
		}
		resp, err := probe.Do(req)
		if err != nil {
			return nil, false
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("X-Logmantle-Cluster") != cfg.Identity.ClusterID {
			return nil, false
		}
		b, err := io.ReadAll(io.LimitReader(resp.Body, 16385))
		return b, err == nil && len(b) <= 16384
	}
	data, ok := get("/status")
	if !ok {
		return observation{}
	}
	s, err := decodeStatus(data, uint64(i+1))
	if err != nil {
		return observation{}
	}
	result := observation{Status: &s, Time: time.Now().UTC()}
	if s.IsLeader && s.MutationCapacity {
		body, ok := get("/readyz")
		result.Ready = ok && string(body) == "ready for linearizable operations\n"
		result.ReadReady = result.Ready
	} else if s.IsLeader {
		body, ok := get("/read-readyz")
		result.ReadReady = ok && string(body) == "ready for linearizable operations\n"
	}
	return result
}

func consoleHandler(host, token string, cfg consoleConfig) http.Handler {
	slots := make(chan struct{}, 3)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; form-action 'none'; base-uri 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Cross-Origin-Resource-Policy", "same-origin")
		origin := r.Header.Get("Origin")
		if r.Host != host || r.URL.RawQuery != "" || origin != "" && origin != "http://"+host || len(r.Header.Values("Origin")) > 1 {
			http.Error(w, "Forbidden", 403)
			return
		}
		if r.Method == "GET" {
			path := r.URL.Path
			switch path {
			case "/":
				path = "/console.html"
			case "/lab.js":
				if cfg.lab == nil {
					http.NotFound(w, r)
					return
				}
			case "/demo/snapshot-catchup.json", "/demo/compaction-under-load.json", "/style.css", "/app.js", "/replay.js", "/demo/healthy.json", "/demo/leader-before-quorum.json", "/demo/lost-reply.json":
			default:
				http.NotFound(w, r)
				return
			}
			data, err := assets.ReadFile("web" + path)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			h.Set("Content-Type", map[string]string{".html": "text/html; charset=utf-8", ".css": "text/css", ".js": "text/javascript", ".json": "application/json"}[filepath.Ext(path)])
			if path == "/console.html" {
				mode := "read-only"
				if cfg.lab != nil {
					mode = "lab"
				} else if cfg.synthetic {
					mode = "sample"
				}
				data = bytes.Replace(data, []byte("data-mode=\"read-only\""), []byte("data-mode=\""+mode+"\""), 1)
			}
			w.Write(data)
			return
		}
		if r.Method != "POST" || origin != "http://"+host || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			http.Error(w, "Forbidden", 403)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "Busy", 429)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64))
		if err != nil {
			http.Error(w, "Request too large", 413)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		h.Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		if cfg.lab != nil && strings.HasPrefix(r.URL.Path, "/lab/fault/") {
			log, err := cfg.lab.act(ctx, strings.TrimPrefix(r.URL.Path, "/lab/fault/"), string(body))
			if err != nil {
				http.Error(w, "Invalid lab request", 400)
				return
			}
			enc.Encode(log)
			return
		}
		if r.URL.Path == "/cluster" {
			var nodes [3]observation
			var group sync.WaitGroup
			for i := range nodes {
				group.Go(func() { nodes[i] = cfg.observe(ctx, i) })
			}
			group.Wait()
			enc.Encode(map[string]any{"nodes": nodes, "cluster": cfg.Identity.ClusterID})
			return
		}
		offset, parseErr := strconv.ParseUint(string(body), 10, 64)
		if !((r.URL.Path == "/stream" && parseErr == nil && offset > 0) || (r.URL.Path == "/progress" && config.ValidClusterID(string(body)))) {
			http.Error(w, "Invalid input", 400)
			return
		}
		c, _, err := client.Discover(ctx, cfg.Identity, cfg.Streams)
		if err == nil {
			defer c.Close()
			var result any
			if r.URL.Path == "/stream" {
				result, err = c.Fetch(ctx, offset, client.FetchOptions{MaxRecords: 25})
			} else {
				result, err = c.Progress(ctx, string(body))
			}
			if err == nil {
				enc.Encode(result)
				return
			}
		}
		var detail *client.Error
		if errors.As(err, &detail) && detail.Kind == client.OffsetExpired {
			w.WriteHeader(http.StatusGone)
			enc.Encode(map[string]uint64{"first": detail.FirstReadableOffset, "high": detail.HighWater})
			return
		}
		if errors.As(err, &detail) && detail.Kind == client.OffsetOutOfRange {
			http.Error(w, "Offset out of range", 416)
			return
		}
		http.Error(w, "Read unavailable", 503)
	})
}
