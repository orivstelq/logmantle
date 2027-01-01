package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/orivstelq/logmantle/internal/recovery"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/spf13/cobra"
)

func recoveryCommands(store *cobra.Command) {
	run := func(op func([]string) (recovery.Report, error)) func(*cobra.Command, []string) error {
		return func(cmd *cobra.Command, args []string) error {
			r, err := op(args)
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(r)
		}
	}
	online := &cobra.Command{Use: "online-backup <new-image>", Short: "Capture an applied image from the leader", Args: cobra.ExactArgs(1)}
	flags := bindClientFlags(online)
	online.PersistentFlags().Lookup("timeout").Usage = "backup deadline (maximum 30s)"
	online.RunE = func(cmd *cobra.Command, args []string) error {
		if flags.timeout <= 0 || flags.timeout > 30*time.Second {
			return errors.New("backup timeout must be positive and at most 30 seconds")
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), flags.timeout)
		defer cancel()
		c, err := streamclient.Dial(flags.target, flags.cluster, flags.node, flags.tls)
		if err != nil {
			return err
		}
		defer c.Close()
		r, err := recovery.Online(ctx, c, flags.cluster, args[0])
		if err != nil {
			return err
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(r)
	}
	var cluster, digest, format string
	var dry bool
	migrate := &cobra.Command{Use: "migrate <v1-image> [new-directory]", Short: "Inspect or import a stopped v1 backup into a fresh v2 group", Args: cobra.RangeArgs(1, 2), RunE: run(func(a []string) (recovery.Report, error) {
		r, err := recovery.Verify(a[0])
		if err != nil {
			return r, err
		}
		if r.Version != 1 {
			return r, errors.New("migrate expects a version 1 image")
		}
		if dry {
			return r, nil
		}
		if len(a) != 2 || cluster == "" || digest == "" {
			return r, errors.New("provide new-directory, --cluster and --sha256 or use --dry-run")
		}
		return recovery.Restore(a[0], a[1], cluster, digest)
	})}
	migrate.Flags().BoolVar(&dry, "dry-run", false, "verify the source without writing")
	migrate.Flags().StringVar(&cluster, "cluster", "", "new fenced cluster ID")
	migrate.Flags().StringVar(&digest, "sha256", "", "trusted source digest")
	store.AddCommand(online, migrate)
	restore := &cobra.Command{Use: "restore <image> <new-directory>", Short: "Install a pinned backup as three new offline voters", Args: cobra.ExactArgs(2), RunE: run(func(a []string) (recovery.Report, error) {
		return recovery.RestoreAs(a[0], a[1], cluster, digest, format)
	})}
	restore.Flags().StringVar(&format, "format", "auto", "destination storage for a new group (auto, packed or extended)")
	restore.Flags().StringVar(&cluster, "cluster", "", "fresh cluster ID")
	restore.Flags().StringVar(&digest, "sha256", "", "trusted lowercase SHA-256 from backup")
	for _, name := range []string{"cluster", "sha256"} {
		if err := restore.MarkFlagRequired(name); err != nil {
			panic(err)
		}
	}
	store.AddCommand(restore, &cobra.Command{Use: "backup <new-image> <voter-dir> <voter-dir> <voter-dir>", Short: "Snapshot three agreeing, stopped voters", Args: cobra.ExactArgs(4), RunE: run(func(a []string) (recovery.Report, error) { return recovery.Backup(a[0], a[1:]) })}, &cobra.Command{Use: "verify-backup <image>", Short: "Check snapshot integrity and replay its committed log", Args: cobra.ExactArgs(1), RunE: run(func(a []string) (recovery.Report, error) { return recovery.Verify(a[0]) })})
}
