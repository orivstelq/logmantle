package nodehost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"runtime"
	"runtime/metrics"
	"time"

	"github.com/orivstelq/logmantle/internal/rpcbound"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type operatorServer struct {
	server   *http.Server
	listener net.Listener
	failure  chan error
	done     chan struct{}
}

func prepareOperator(address string) (*operatorServer, error) {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("bind operator listener: %w", err)
	}
	return &operatorServer{
		listener: rpcbound.Limit(l, 8), failure: make(chan error, 1),
		server: &http.Server{
			ReadHeaderTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second,
			IdleTimeout: 10 * time.Second, MaxHeaderBytes: 8 << 10,
		},
	}, nil
}

func (s *operatorServer) start(h *Host) {
	slots := make(chan struct{}, 2)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(h.metrics.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2, Timeout: time.Second}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if h.Status().Stopped {
			http.Error(w, "stopped", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "healthy")
	})
	mux.HandleFunc("GET /ownerz", func(w http.ResponseWriter, _ *http.Request) {
		if h.Status().Stopped || time.Since(time.Unix(0, h.lastTurn.Load())) > 3*time.Second {
			http.Error(w, "owner stalled", 503)
			return
		}
		fmt.Fprintln(w, "owner running")
	})
	ready := func(w http.ResponseWriter, r *http.Request) {
		state := h.Status()
		if !h.streamEnabled || !state.IsLeader || (r.URL.Path != "/read-readyz" && !state.MutationCapacity) {
			http.Error(w, "leader operations unavailable", http.StatusServiceUnavailable)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "readiness probes busy", http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 300*time.Millisecond)
		defer cancel()
		if _, err := h.Read(ctx, 1); err != nil {
			http.Error(w, "quorum barrier unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ready for linearizable operations")
	}
	mux.HandleFunc("GET /readyz", ready)
	mux.HandleFunc("GET /read-readyz", ready)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		v := h.Status()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		v.GCPauseNS = m.PauseTotalNs
		d := &v.Diagnostics
		// These are overlapping runtime classes, never additive RSS estimates.
		d.ManagedBytes = m.Sys - m.HeapReleased
		d.UnusedSpanBytes = m.HeapInuse - m.HeapAlloc
		d.StackBytes = m.StackInuse
		d.HeapObjects = m.HeapObjects
		d.HeapReleased = m.HeapReleased
		d.HeapLive, d.HeapInUse, d.HeapGoal, d.Goroutines = m.HeapAlloc, m.HeapInuse, m.NextGC, uint64(runtime.NumGoroutine())
		samples := []metrics.Sample{{Name: "/cpu/classes/gc/mark/assist:cpu-seconds"}, {Name: "/sched/latencies:seconds"}, {Name: "/gc/gomemlimit:bytes"}}
		metrics.Read(samples)
		if target := samples[2].Value.Uint64(); target < math.MaxInt64 {
			d.MemoryTarget = target
		}
		d.AssistNS = uint64(samples[0].Value.Float64() * 1e9)
		hist := samples[1].Value.Float64Histogram()
		var sum, total uint64
		for _, count := range hist.Counts {
			total += count
		}
		for i, count := range hist.Counts {
			sum += count
			if total > 0 && sum*100 >= 99*total {
				if bound := hist.Buckets[i+1]; bound > 0 && !math.IsInf(bound, 1) {
					d.SchedulerP99NS = uint64(bound * 1e9)
				}
				break
			}
		}
		json.NewEncoder(w).Encode(v)
	})
	// Only the configured loopback authority may make these observations.
	host := s.listener.Addr().String()
	s.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != host || (r.Header.Get("Origin") != "" && r.Header.Get("Origin") != "http://"+host) {
			http.Error(w, "invalid local authority", http.StatusForbidden)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Logmantle-Cluster", h.cluster)
		mux.ServeHTTP(w, r)
	})
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.failure <- fmt.Errorf("serve operator endpoints: %w", err)
		}
	}()
}

func (s *operatorServer) close() {
	if s.done == nil {
		s.listener.Close()
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.server.Shutdown(ctx); err != nil {
		s.server.Close()
	}
	<-s.done
}
