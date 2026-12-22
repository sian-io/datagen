package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
)

func NewRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "datagen",
		Short: "Deterministic synthetic data generator with chaos injection",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}

	root.AddCommand(newRunCmd())
	return root
}

func Execute() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return NewRootCmd().ExecuteContext(ctx)
}

func newRunCmd() *cobra.Command {
	cfg := config.DefaultConfig()
	var startTimeStr string

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run a synthetic data generation job",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Flags().Changed("seed") {
				cfg.SeedSet = true
			}
			if cmd.Flags().Changed("start-time") {
				t, err := time.Parse(time.RFC3339, startTimeStr)
				if err != nil {
					return fmt.Errorf("invalid --start-time %q: %w", startTimeStr, err)
				}
				cfg.StartTime = t.UTC()
				cfg.StartTimeSet = true
			}

			metrics := engine.NewMetrics(cfg.Rows, time.Now())
			return RunJob(cmd.Context(), cfg, metrics)
		},
	}

	f := cmd.Flags()
	f.StringVar(&cfg.Mode, "mode", cfg.Mode, "generation mode (batch)")
	f.StringVar(&cfg.Preset, "preset", cfg.Preset, "domain preset (iot, ecommerce)")
	f.Int64Var(&cfg.Rows, "rows", cfg.Rows, "total rows to generate in batch mode")
	f.StringVar(&cfg.Output.Format, "format", cfg.Output.Format, "output format (ndjson, csv)")
	f.StringVar(&cfg.Output.Compression, "compression", cfg.Output.Compression, "compression codec (none, gzip, zstd)")
	f.StringVar(&cfg.Output.Target, "output", cfg.Output.Target, "output file path")
	f.Uint64Var(&cfg.Seed, "seed", cfg.Seed, "PRNG seed for deterministic output")
	f.IntVar(&cfg.Workers, "workers", cfg.Workers, "number of worker goroutines")
	f.StringVar(&startTimeStr, "start-time", "", "RFC3339 start timestamp anchor")
	f.IntVar(&cfg.IoTDevices, "iot-devices", cfg.IoTDevices, "number of simulated IoT devices")
	f.IntVar(&cfg.EcommerceUsers, "ecommerce-users", cfg.EcommerceUsers, "number of simulated e-commerce users")
	f.IntVar(&cfg.EcommerceProducts, "ecommerce-products", cfg.EcommerceProducts, "number of simulated e-commerce products")
	f.Float64Var(&cfg.Chaos.DuplicateRate, "chaos-dup-rate", cfg.Chaos.DuplicateRate, "duplicate event injection rate [0,1]")
	f.Float64Var(&cfg.Chaos.LateRate, "chaos-late-rate", cfg.Chaos.LateRate, "late event injection rate [0,1]")
	f.DurationVar(&cfg.Chaos.LateMaxDelay, "chaos-late-max-delay", cfg.Chaos.LateMaxDelay, "maximum delay subtracted from event_time for late events")
	f.Float64Var(&cfg.Chaos.NullRate, "chaos-null-rate", cfg.Chaos.NullRate, "null field injection rate [0,1]")
	f.Float64Var(&cfg.Chaos.MalformedRate, "chaos-malformed-rate", cfg.Chaos.MalformedRate, "malformed event injection rate [0,1]")

	return cmd
}
