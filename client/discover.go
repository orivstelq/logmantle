package client

import (
	"context"
	"errors"
	"time"
)

// Discover probes the configured voters in ID order with bounded, read-only
// calls. A successful probe proves a quorum barrier during that call only.
// The caller owns the returned connection. No mutation is ever retried.
func Discover(ctx context.Context, cfg Config, addresses [3]string) (*Client, uint64, error) {
	if _, ok := ctx.Deadline(); !ok {
		return nil, 0, invalid("context deadline required")
	}
	var failures []error
	for i, address := range addresses {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		cfg.Address, cfg.VoterID = address, uint64(i+1)
		c, err := New(cfg)
		if err != nil {
			return nil, 0, err
		}
		probe, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		// A checkpoint read is side-effect free, even with a full log.
		_, err = c.ReadCheckpoint(probe, "leader-probe")
		cancel()
		if err == nil {
			return c, cfg.VoterID, nil
		}
		c.Close()
		failures = append(failures, err)
	}
	return nil, 0, &Error{Kind: Unavailable, cause: errors.Join(failures...)}
}

type Progress struct {
	Checkpoint uint64
	HighWater  uint64
	Lag        uint64
}

// Progress brackets a stream read with two monotone checkpoint reads.
// Equal observations establish the group's offset at the page barrier.
func (c *Client) Progress(ctx context.Context, group string) (Progress, error) {
	before, err := c.ReadCheckpoint(ctx, group)
	if err != nil {
		return Progress{}, err
	}
	page, err := c.Fetch(ctx, before+1, FetchOptions{MaxRecords: 1})
	if err != nil {
		return Progress{}, err
	}
	after, err := c.ReadCheckpoint(ctx, group)
	if err != nil {
		return Progress{}, err
	}
	if before != after || after > page.HighWater {
		return Progress{}, &Error{Kind: Unavailable, cause: errors.New("checkpoint changed during observation")}
	}
	return Progress{after, page.HighWater, page.HighWater - after}, nil
}
