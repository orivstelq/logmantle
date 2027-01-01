package main

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime/debug"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/spf13/cobra"
)

// Reserve room for the runtime, executable and filesystem mappings under
// the three-voter resident budget. This is a soft target for standalone
// extended voters only. Never change an embedding process or user limit.
const extendedMemoryTarget = 52 << 20

func nodeMemory(extended bool) func() {
	if _, configured := os.LookupEnv("GOMEMLIMIT"); !extended || configured || debug.SetMemoryLimit(-1) != math.MaxInt64 {
		return func() {}
	}
	previous := debug.SetMemoryLimit(extendedMemoryTarget)
	return func() { debug.SetMemoryLimit(previous) }
}

func nodeCommand() *cobra.Command {
	root := &cobra.Command{Use: "node", Short: "Initialize and run a Logmantle node"}
	var path string
	root.PersistentFlags().StringVar(&path, "file", "logmantle.toml", "node configuration path")
	root.AddCommand(nodeStatusCommand(&path), &cobra.Command{
		Use: "init", Short: "Initialize a new voter in an empty data directory", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(path)
			if err != nil {
				return err
			}
			if err := nodehost.Initialize(cfg); err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), "node initialized")
			return err
		},
	}, &cobra.Command{
		Use: "run", Short: "Run an initialized node", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			events := slog.New(slog.NewJSONHandler(cmd.ErrOrStderr(), nil))
			cfg, err := config.Load(path)
			if err != nil {
				events.Error("node_start_failed", "stage", "config")
				return err
			}
			restore := nodeMemory(cfg.Runtime != nil && cfg.Runtime.Extended)
			defer restore()
			node, err := nodehost.StartLogged(cmd.Context(), cfg, events)
			if err != nil {
				events.Error("node_start_failed", "node", cfg.NodeID)
				return err
			}
			select {
			case <-node.Done():
				return node.Wait()
			case <-cmd.Context().Done():
				node.Stop()
			}
			timer := time.NewTimer(4 * time.Second)
			defer timer.Stop()
			select {
			case <-node.Done():
				return node.Wait()
			case <-timer.C:
				events.Error("node_shutdown_deadline", "node", cfg.NodeID)
				return errors.New("shutdown deadline exceeded; admitted mutations may have unknown outcomes")
			}
		},
	})
	return root
}
