package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/recovery"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
)

type windowCheck struct {
	RestartIDs [2][3]int
	BeforeCold observation

	Stage                          string
	Lagged, High, Staged, Installs uint64
	Online, Offline, Restored      string
	Rejoin, Cold                   observation
	PeakKiB                        uint64
	Samples, Misses                int
	GapsNS                         []int64
}

// Keep the frozen fill interval intact. Report additional phases, their
// costs in separate process lifetimes. All processes and files
// belong to this invocation's disposable group.
func (g *trialGroup) checkExtended(binary string, t *trialResult) error {
	x := &t.ExtendedCheck
	ctx, cancel := context.WithTimeout(g.ctx, 3*time.Minute)
	defer cancel()
	path := func(i uint64, name string) string { return filepath.Join(g.dir, fmt.Sprint(i), name) }
	var running [4]*child
	for i, p := range g.nodes {
		running[i] = p
	}
	defer func() {
		for _, p := range running[1:] {
			if p != nil {
				p.stop(syscall.SIGTERM)
			}
		}
	}()
	restart := func(i uint64, label string) error {
		p, err := startChild(binary, path(i, "node.toml"), path(i, label+".log"))
		if err == nil {
			running[i] = p
		}
		return err
	}
	measure := func() func() {
		var prior time.Time
		_, end := observeRSS(ctx, running, func(_ uint64, _ [3]uint64) {
			now := time.Now()
			if !prior.IsZero() {
				x.GapsNS = append(x.GapsNS, now.Sub(prior).Nanoseconds())
			}
			prior = now
		}, func(string) { x.Misses++ })
		return func() {
			peak, n := end()
			x.PeakKiB, x.Samples = max(x.PeakKiB, peak), x.Samples+n
		}
	}
	x.Stage = "lag"
	x.Lagged = g.leader%3 + 1
	if err := running[x.Lagged].stop(syscall.SIGKILL); err != nil {
		return err
	}
	// Cross at least two local publication thresholds. A compacted
	// follower needs a real transfer even with the hot suffix enabled.
	high := uint64(t.Warm + t.Success)
	for i := uint64(1); i <= 1056; i++ {
		req := &wire.AppendRequest{Producer: "lag-window", Sequence: i, Payload: g.payload}
		result, err := g.clients[0].Append(ctx, req)
		if err != nil || result.Duplicate || result.Offset != high+i {
			return errors.Join(err, errors.New("lag history diverged"))
		}
	}
	x.High = high + 1056
	x.Stage = "transfer"
	if err := restart(x.Lagged, "lag"); err != nil {
		return err
	}
	for i, p := range running[1:] {
		x.RestartIDs[0][i] = p.cmd.Process.Pid
	}
	end := measure()
	defer func() {
		if end != nil {
			end()
		}
	}()
	deadline := time.Now().Add(40 * time.Second)
	for {
		var s consensus.Status
		if readStatus(&g.http, g.ports[x.Lagged+5], x.Lagged, &s) == nil {
			x.Staged, x.Installs = s.Diagnostics.StagingBytes, s.Diagnostics.Installs
			if s.Events == x.High && s.Applied == s.Commit && !s.Installing {
				break
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return errors.New("rejoin deadline")
		}
		time.Sleep(25 * time.Millisecond)
	}
	if x.Installs == 0 || x.Staged < uint64(t.WindowMiB)<<20 {
		return errors.New("missing full transfer")
	}
	if _, err := clusterSyncs(ctx, g.ports, int(x.High)); err != nil {
		return err
	}
	x.Rejoin = g.observe(0)
	x.Stage = "online"
	online := filepath.Join(g.dir, "point.lms")
	point, err := recovery.Online(ctx, g.clients[0], benchCluster, online)
	if err != nil || point.HighWater != x.High || point.First != x.High-uint64(t.WindowMiB*64)+1 {
		return errors.Join(err, errors.New("online cut mismatch"))
	}
	x.Online = point.SHA256
	x.BeforeCold = g.observe(0)
	end()
	end = nil
	x.Stage = "offline"
	var dirs []string
	for id := uint64(1); id <= 3; id++ {
		if err := running[id].stop(syscall.SIGTERM); err != nil {
			return err
		}
		dirs = append(dirs, path(id, "data"))
	}
	offline := filepath.Join(g.dir, "stopped.lms")
	stopped, err := recovery.Backup(offline, dirs)
	if err != nil || stopped != point {
		return errors.Join(err, errors.New("stopped cut mismatch"))
	}
	x.Offline = stopped.SHA256
	x.Stage = "restore"
	dest := filepath.Join(g.dir, "fresh")
	if _, err := recovery.Restore(online, dest, "restored", point.SHA256); err != nil {
		return err
	}
	var fresh []string
	for id := 1; id <= 3; id++ {
		fresh = append(fresh, filepath.Join(dest, fmt.Sprintf("node-%d", id)))
	}
	report, err := recovery.Backup(filepath.Join(g.dir, "restored.lms"), fresh)
	if err != nil || report.Source != "restored" || report.First != point.First ||
		report.HighWater != point.HighWater || report.Commit != point.Commit || report.Term != point.Term {
		return errors.Join(err, errors.New("restored cut mismatch"))
	}
	x.Restored = report.SHA256
	x.Stage = "cold"
	for id := uint64(1); id <= 3; id++ {
		if err := restart(id, "cold"); err != nil {
			return err
		}
	}
	for i, p := range running[1:] {
		x.RestartIDs[1][i] = p.cmd.Process.Pid
	}
	end = measure()
	leader, err := ready(ctx, g.ports, 0)
	if err != nil {
		return err
	}
	c, err := streamclient.Dial(g.ports[leader+2], benchCluster, leader, demokit.TLSFiles(filepath.Join(g.dir, "client"), "stream"))
	if err != nil {
		return err
	}
	defer c.Close()
	for next := point.First; next <= x.High; {
		page, err := c.Fetch(ctx, &wire.FetchRequest{Offset: next, MaxRecords: 64})
		if err != nil || len(page.Events) == 0 || page.HighWater != x.High {
			return errors.Join(err, errors.New("missing cold page"))
		}
		for _, e := range page.Events {
			if e.Offset != next || !bytes.Equal(e.Payload, g.payload) || next > x.High {
				return errors.New("incorrect retained bytes")
			}
			next++
		}
	}
	retry, err := c.Append(ctx, &wire.AppendRequest{Producer: "lag-window", Sequence: 1056, Payload: g.payload})
	if err != nil || !retry.Duplicate || retry.Offset != x.High {
		return errors.Join(err, errors.New("cold receipt mismatch"))
	}
	x.Cold = g.observe(0)
	end()
	end = nil
	for _, obs := range []observation{x.Rejoin, x.BeforeCold, x.Cold} {
		if len(obs.Errors) != 0 {
			return errors.New("incomplete status after restart")
		}
		for i, s := range obs.Status {
			if s.ID != uint64(i+1) || s.Events != x.High || s.FirstReadableOffset != point.First || s.RetainedBytes != uint64(t.WindowMiB)<<20 {
				return errors.New("inconsistent restart")
			}
		}
	}
	if x.Samples < 4 || x.Misses != 0 {
		return errors.New("restart samples missing")
	}
	x.Stage = "complete"
	return nil
}
