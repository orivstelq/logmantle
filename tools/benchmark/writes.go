package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/orivstelq/logmantle/internal/storage"
)

type voterMeasurement struct {
	ID                                                                 uint64
	Written                                                            storage.WriteStats
	SnapshotIndex, FirstReadableOffset, Events, PeakPending, GCPauseNS uint64
}

// Collect outside the timed append interval after all three publication
// gauges converge. Counters include staging and exclude device metadata.
func measureWrites(ctx context.Context, ports [9]string, prior []voterMeasurement) ([]voterMeasurement, error) {
	c := http.Client{Timeout: time.Second}
	defer c.CloseIdleConnections()
	out := make([]voterMeasurement, 3)
	for i, addr := range ports[6:] {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/status", nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.Do(req)
		if err != nil {
			return nil, err
		}
		v := &out[i]
		err = json.NewDecoder(io.LimitReader(resp.Body, 16384)).Decode(v)
		resp.Body.Close()
		if err != nil || v.ID != uint64(i+1) {
			return nil, fmt.Errorf("missing voter status %d: %v", i+1, err)
		}
		if prior != nil {
			p := prior[i]
			if v.Written.WAL <= p.Written.WAL || v.Written.Manifest <= p.Written.Manifest || v.Written.Snapshot < p.Written.Snapshot || v.GCPauseNS < p.GCPauseNS {
				return nil, fmt.Errorf("invalid write counters from voter %d", v.ID)
			}
			v.Written.WAL -= p.Written.WAL
			v.Written.Manifest -= p.Written.Manifest
			v.Written.Snapshot -= p.Written.Snapshot
			v.GCPauseNS -= p.GCPauseNS
		}
	}
	return out, nil
}
