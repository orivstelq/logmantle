// Command benchmark measures native storage and authenticated three-process workloads.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

const samples = 128

type result struct {
	Raw                []time.Duration `json:"successful_latency_ns,omitempty"`
	Operation          string          `json:"operation"`
	Payload            int             `json:"payload_bytes"`
	Concurrency        int             `json:"concurrency"`
	Attempts           int             `json:"attempts"`
	Successes          int             `json:"successes"`
	ErrorCount         int             `json:"error_count"`
	Ambiguous          int             `json:"ambiguous_count"`
	Seconds            float64         `json:"seconds"`
	OpsPerSecond       float64         `json:"successful_ops_per_second"`
	Medians            pcts            `json:"latency_ms"`
	WriteBytes         uint64          `json:"bytes_written,omitempty"`
	WriteAmplification float64         `json:"write_amplification,omitempty"`
	Errors             []string        `json:"errors,omitempty"`
}

type pcts struct {
	Median float64 `json:"median"`
	P95    float64 `json:"p95"`
	P99    float64 `json:"p99"`
}

type measurement struct {
	samples   []time.Duration
	errors    []string
	ambiguous int
}

func (s *measurement) record(d time.Duration, err error) {
	if err == nil {
		s.samples = append(s.samples, d)
		return
	}
	s.errors = append(s.errors, err.Error())
	if strings.Contains(err.Error(), "unknown_mutation") {
		s.ambiguous++
	}
}

func measure(name string, payload, workers, ops int, call func(worker, seq int) error) result {
	start := time.Now()
	stats := make([]measurement, workers)
	var group sync.WaitGroup
	for worker := range workers {
		group.Go(func() {
			for seq := 1; seq <= ops/workers; seq++ {
				called := time.Now()
				err := call(worker, seq)
				stats[worker].record(time.Since(called), err)
				if err != nil {
					// Do not advance a producer sequence after any failed
					// operation. The caller can audit the unattempted work.
					break
				}
			}
		})
	}
	group.Wait()
	return summarize(name, payload, workers, time.Since(start), stats)
}

// Start one request per producer and wait for the entire round before
// issuing the next burst. Round waits count toward throughput only.
func measureBursts(payload, workers, ops int, call func(worker, seq int) error) result {
	start := time.Now()
	stats := make([]measurement, workers)
rounds:
	for seq := 1; seq <= ops/workers; seq++ {
		var group sync.WaitGroup
		for worker := range workers {
			group.Go(func() {
				called := time.Now()
				err := call(worker, seq)
				stats[worker].record(time.Since(called), err)
			})
		}
		group.Wait()
		for _, stat := range stats {
			if len(stat.errors) > 0 {
				break rounds
			}
		}
	}
	return summarize("append-burst", payload, workers, time.Since(start), stats)
}

func summarize(name string, payload, workers int, elapsed time.Duration, stats []measurement) result {
	r := result{Operation: name, Payload: payload, Concurrency: workers, Seconds: elapsed.Seconds()}
	var durations []time.Duration
	for _, stat := range stats {
		durations = append(durations, stat.samples...)
		r.Errors = append(r.Errors, stat.errors...)
		r.Ambiguous += stat.ambiguous
	}
	r.Successes, r.ErrorCount = len(durations), len(r.Errors)
	r.Attempts = r.Successes + r.ErrorCount
	if elapsed > 0 {
		r.OpsPerSecond = float64(r.Successes) / elapsed.Seconds()
	}
	if len(durations) > 0 {
		r.Raw = append(r.Raw, durations...)
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		percentile := func(p float64) float64 {
			i := int(math.Ceil(float64(len(durations))*p)) - 1
			return float64(durations[i]) / float64(time.Millisecond)
		}
		r.Medians = pcts{percentile(.5), percentile(.95), percentile(.99)}
	}
	return r
}

type countingFS struct {
	storage.OSFS
	bytes uint64
}

type countingFile struct {
	storage.File
	fs *countingFS
}

func (s *countingFS) OpenFile(path string, flag int, mode fs.FileMode) (storage.File, error) {
	f, err := s.OSFS.OpenFile(path, flag, mode)
	if err != nil {
		return nil, err
	}
	return &countingFile{f, s}, nil
}

func (f *countingFile) Write(data []byte) (int, error) {
	n, err := f.File.Write(data)
	f.fs.bytes += uint64(n)
	return n, err
}

func storageTrial(dir string, size int) ([]result, error) {
	filesystem := new(countingFS)
	opts := storage.Options{V2: true, Identity: config.Config{ClusterID: "benchmark", NodeID: 1}, FS: filesystem}
	log, err := storage.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	before := filesystem.bytes
	payload := make([]byte, size)
	appendResult := measure("storage-append-sync", size, 1, samples, func(_, seq int) error {
		i := uint64(seq)
		return log.Save([]raftpb.Entry{{Index: i, Term: 1, Data: payload}}, raftpb.HardState{Term: 1, Commit: i})
	})
	appendResult.WriteBytes = filesystem.bytes - before
	if appendResult.Successes > 0 {
		appendResult.WriteAmplification = float64(appendResult.WriteBytes) / float64(appendResult.Successes*size)
	}
	reopen := measure("storage-reopen", size, 1, 32, func(_, _ int) error {
		reopened, err := storage.OpenExisting(dir, opts)
		if err != nil {
			return err
		}
		if got := reopened.HardState().Commit; got != uint64(appendResult.Successes) {
			return fmt.Errorf("recovered commit %d", got)
		}
		return nil
	})
	return []result{appendResult, reopen}, nil
}

type report struct {
	AppendBatchSize int             `json:"append_batch_size"`
	Date            string          `json:"utc_date"`
	OS              string          `json:"os"`
	Architecture    string          `json:"architecture"`
	OSVersion       string          `json:"os_version"`
	Hardware        string          `json:"hardware"`
	CPUs            int             `json:"cpus"`
	RAMBytes        uint64          `json:"ram_bytes,omitempty"`
	Go              string          `json:"go"`
	Storage         string          `json:"storage_environment"`
	Mode            string          `json:"execution_mode"`
	Results         []result        `json:"results"`
	Cluster         []clusterResult `json:"cluster_trials"`
	Failures        []string        `json:"failed_trials,omitempty"`
}

func systemText(binary string, args ...string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, binary, args...).Output()
	if err != nil {
		return "unavailable"
	}
	return strings.TrimSpace(string(data))
}

func main() {
	binary := flag.String("binary", "bin/logmantle", "native Logmantle executable to benchmark")
	storageName := flag.String("storage", "native temporary directory", "verified storage environment description")
	workload := flag.String("workload", "full", "full, append, burst, matrix, or turnover")
	batchSize := flag.Int("append-batch-size", 1, "runtime append batch size on every voter (1 to 64)")
	flag.Parse()
	if *batchSize < 1 || *batchSize > config.MaxAppendBatchSize {
		fmt.Fprintf(os.Stderr, "append-batch-size must be between 1 and %d\n", config.MaxAppendBatchSize)
		os.Exit(2)
	}
	if *trialMode != "" {
		omitBatch = true
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "append-batch-size" {
				omitBatch = false
			}
		})
		t, err := qualification(*binary, *batchSize)
		if e := json.NewEncoder(os.Stdout).Encode(t); e != nil {
			fmt.Fprintln(os.Stderr, e)
			os.Exit(1)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	var sizes, concurrencies []int
	switch *workload {
	case "full":
		sizes, concurrencies = []int{128, 1024, 16384}, []int{1, 4}
	case "matrix":
		sizes, concurrencies = []int{1024, 128, 16384}, []int{16, 1, 4, 64}
	case "turnover":
		sizes, concurrencies = []int{1024}, []int{16}
	case "append":
		sizes, concurrencies = []int{1024}, []int{1, 8}
	case "burst":
		sizes, concurrencies = []int{1024}, []int{8}
	default:
		fmt.Fprintln(os.Stderr, "workload must be full, append, burst, matrix or turnover")
		os.Exit(2)
	}
	path, err := filepath.Abs(*binary)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	root, err := os.MkdirTemp("", "logmantle-benchmark-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer os.RemoveAll(root)
	r := report{
		AppendBatchSize: *batchSize,
		Date:            time.Now().UTC().Format(time.DateOnly), OS: runtime.GOOS, Architecture: runtime.GOARCH,
		Go: runtime.Version(), OSVersion: systemText("uname", "-sr"), CPUs: runtime.NumCPU(),
		Hardware: systemText("sysctl", "-n", "machdep.cpu.brand_string"), Storage: *storageName, Mode: "native separate processes, TCP loopback",
	}
	if runtime.GOOS == "darwin" {
		r.OSVersion = systemText("sw_vers", "-productVersion")
		r.RAMBytes, _ = strconv.ParseUint(systemText("sysctl", "-n", "hw.memsize"), 10, 64)
	}
	for _, size := range sizes {
		if *workload == "full" {
			rs, e := storageTrial(filepath.Join(root, "storage-"+strconv.Itoa(size)), size)
			r.Results = append(r.Results, rs...)
			if e != nil {
				r.Failures = append(r.Failures, e.Error())
			}
		}
		for _, workers := range concurrencies {
			dir, err := os.MkdirTemp(root, "cluster-")
			if err != nil {
				r.Failures = append(r.Failures, err.Error())
				continue
			}
			trial, e := clusterTrial(ctx, path, dir, size, workers, *workload, *batchSize)
			r.Cluster = append(r.Cluster, trial)
			if e != nil {
				r.Failures = append(r.Failures, fmt.Sprintf("%d bytes, concurrency %d: %v", size, workers, e))
			}
			os.RemoveAll(dir)
		}
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	err = encoder.Encode(r)
	if err != nil || len(r.Failures) > 0 || hasErrors(r) {
		fmt.Fprintln(os.Stderr, errors.Join(err, errors.New("benchmark report contains failures")))
		os.RemoveAll(root)
		os.Exit(1)
	}
}

func hasErrors(r report) bool {
	for _, res := range r.Results {
		if res.ErrorCount > 0 {
			return true
		}
	}
	for _, trial := range r.Cluster {
		for _, res := range trial.Results {
			if res.ErrorCount > 0 {
				return true
			}
		}
	}
	return false
}
