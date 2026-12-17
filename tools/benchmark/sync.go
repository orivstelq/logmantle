package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Count file and directory Sync calls on all three voters. Wait for each
// published view to include the election no-op and all measured events so
// the last follower's commit is charged to the same workload.
func clusterSyncs(ctx context.Context, ports [9]string, events int) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	var total uint64
	for _, addr := range ports[6:] {
		converged := false
		for {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
			if err != nil {
				return 0, err
			}
			resp, err := client.Do(req)
			if err != nil {
				return 0, err
			}
			if resp.StatusCode != http.StatusOK {
				resp.Body.Close()
				return 0, fmt.Errorf("scrape voter metrics: %s", resp.Status)
			}
			count, applied, high, err := syncMetrics(resp.Body)
			resp.Body.Close()
			if err != nil {
				return 0, fmt.Errorf("scrape voter metrics: %w", err)
			}
			// The histogram and gauges can be collected concurrently.
			// Use a fresh scrape after observing convergence.
			if converged {
				total += count
				break
			}
			if applied >= 4 && high == uint64(events) {
				converged = true
				continue
			}
			select {
			case <-ctx.Done():
				return 0, fmt.Errorf("wait for %d events: %w", events, ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	return total, nil
}

func syncMetrics(r io.Reader) (count, applied, high uint64, err error) {
	want := map[string]*uint64{
		"logmantle_storage_sync_duration_seconds_count": &count,
		"logmantle_raft_applied_index":                  &applied,
		"logmantle_event_high_water":                    &high,
	}
	scanner := bufio.NewScanner(io.LimitReader(r, 1<<20))
	for scanner.Scan() {
		name, value, _ := strings.Cut(scanner.Text(), " ")
		if dst := want[name]; dst != nil {
			*dst, err = strconv.ParseUint(value, 10, 64)
			if err != nil {
				return 0, 0, 0, err
			}
			delete(want, name)
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, 0, 0, err
	}
	if len(want) != 0 {
		return 0, 0, 0, errors.New("missing voter metrics")
	}
	return count, applied, high, nil
}
