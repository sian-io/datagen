package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
	"github.com/sian-io/datagen/internal/tui"
)

var isStdinTTY = func() bool {
	info, err := os.Stdin.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func NewRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "datagen",
		Short: "Deterministic synthetic data generator with chaos injection",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !isStdinTTY() {
				return fmt.Errorf("interactive TUI requires a TTY; use 'datagen run' for headless mode")
			}
			return tui.RunInteractive(cmd.Context(), func(ctx context.Context, cfg config.Config, metrics *engine.Metrics, setCtrl func(tui.StreamControl)) error {
				return runJobWithCtrl(ctx, cfg, metrics, setCtrl)
			}, cmd.OutOrStdout())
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
	flagCfg := config.DefaultConfig()
	var configPath string
	var startTimeStr string
	var httpURL string
	var httpHeaders []string

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run a synthetic data generation job",
		RunE: func(cmd *cobra.Command, _ []string) error {
			var cfg config.Config
			var err error
			if configPath != "" {
				cfg, err = config.LoadYAML(configPath)
				if err != nil {
					return err
				}
			} else {
				cfg = config.DefaultConfig()
			}

			flags := cmd.Flags()
			if flags.Changed("mode") {
				cfg.Mode = flagCfg.Mode
			}
			if flags.Changed("preset") {
				cfg.Preset = flagCfg.Preset
			}
			if flags.Changed("rows") {
				cfg.Rows = flagCfg.Rows
			}
			if flags.Changed("rate") {
				cfg.Rate = flagCfg.Rate
			}
			if flags.Changed("duration") {
				cfg.Duration = flagCfg.Duration
			}
			if flags.Changed("format") {
				cfg.Output.Format = flagCfg.Output.Format
			}
			if flags.Changed("compression") {
				cfg.Output.Compression = flagCfg.Output.Compression
			}
			if flags.Changed("output") {
				cfg.Output.Target = flagCfg.Output.Target
			}
			if flags.Changed("s3-endpoint") {
				cfg.Output.S3Endpoint = flagCfg.Output.S3Endpoint
			}
			if flags.Changed("s3-region") {
				cfg.Output.S3Region = flagCfg.Output.S3Region
			}
			if flags.Changed("kafka-brokers") {
				cfg.Output.KafkaBrokers = flagCfg.Output.KafkaBrokers
			}
			if flags.Changed("kafka-topic") {
				cfg.Output.KafkaTopic = flagCfg.Output.KafkaTopic
			}
			if flags.Changed("kafka-key") {
				cfg.Output.KafkaKey = flagCfg.Output.KafkaKey
			}
			if flags.Changed("sink") {
				cfg.Output.Sink = flagCfg.Output.Sink
			}
			if flags.Changed("http-url") {
				cfg.Output.Target = httpURL
				if !flags.Changed("sink") {
					cfg.Output.Sink = "http"
				}
			}
			if flags.Changed("http-batch-size") {
				cfg.Output.HTTPBatchSize = flagCfg.Output.HTTPBatchSize
			}
			if flags.Changed("http-timeout") {
				cfg.Output.HTTPTimeout = flagCfg.Output.HTTPTimeout
			}
			if flags.Changed("http-header") {
				hdrs := make(map[string]string, len(httpHeaders))
				for _, raw := range httpHeaders {
					k, v, err := parseHTTPHeader(raw)
					if err != nil {
						return err
					}
					hdrs[k] = v
				}
				cfg.Output.HTTPHeaders = hdrs
			}
			if flags.Changed("seed") {
				cfg.Seed = flagCfg.Seed
				cfg.SeedSet = true
			}
			if flags.Changed("workers") {
				cfg.Workers = flagCfg.Workers
			}
			if flags.Changed("start-time") {
				t, err := time.Parse(time.RFC3339, startTimeStr)
				if err != nil {
					return fmt.Errorf("invalid --start-time %q: %w", startTimeStr, err)
				}
				cfg.StartTime = t.UTC()
				cfg.StartTimeSet = true
			}
			if flags.Changed("iot-devices") {
				cfg.IoTDevices = flagCfg.IoTDevices
			}
			if flags.Changed("ecommerce-users") {
				cfg.EcommerceUsers = flagCfg.EcommerceUsers
			}
			if flags.Changed("ecommerce-products") {
				cfg.EcommerceProducts = flagCfg.EcommerceProducts
			}
			if flags.Changed("chaos-dup-rate") {
				cfg.Chaos.DuplicateRate = flagCfg.Chaos.DuplicateRate
			}
			if flags.Changed("chaos-late-rate") {
				cfg.Chaos.LateRate = flagCfg.Chaos.LateRate
			}
			if flags.Changed("chaos-late-max-delay") {
				cfg.Chaos.LateMaxDelay = flagCfg.Chaos.LateMaxDelay
			}
			if flags.Changed("chaos-null-rate") {
				cfg.Chaos.NullRate = flagCfg.Chaos.NullRate
			}
			if flags.Changed("chaos-malformed-rate") {
				cfg.Chaos.MalformedRate = flagCfg.Chaos.MalformedRate
			}
			if flags.Changed("chaos-spike-every") {
				cfg.Chaos.SpikeEvery = flagCfg.Chaos.SpikeEvery
			}
			if flags.Changed("chaos-spike-mult") {
				cfg.Chaos.SpikeMult = flagCfg.Chaos.SpikeMult
			}
			if flags.Changed("chaos-spike-dur") {
				cfg.Chaos.SpikeDur = flagCfg.Chaos.SpikeDur
			}

			var target int64
			if cfg.Mode == "batch" {
				target = cfg.Rows
			}
			metrics := engine.NewMetrics(target, time.Now())
			return RunJob(cmd.Context(), cfg, metrics)
		},
	}

	f := cmd.Flags()
	f.StringVar(&configPath, "config", "", "path to YAML configuration file")
	f.StringVar(&flagCfg.Mode, "mode", flagCfg.Mode, "generation mode (batch, stream)")
	f.StringVar(&flagCfg.Preset, "preset", flagCfg.Preset, "domain preset (iot, ecommerce)")
	f.Int64Var(&flagCfg.Rows, "rows", flagCfg.Rows, "total rows to generate in batch mode")
	f.Float64Var(&flagCfg.Rate, "rate", flagCfg.Rate, "target events per second in stream mode")
	f.DurationVar(&flagCfg.Duration, "duration", flagCfg.Duration, "stream duration (e.g. 30s, 10m; 0 = run until canceled)")
	f.StringVar(&flagCfg.Output.Sink, "sink", flagCfg.Output.Sink, "output sink (file, stdout, http, s3, kafka)")
	f.StringVar(&flagCfg.Output.Format, "format", flagCfg.Output.Format, "output format (ndjson, csv, parquet)")
	f.StringVar(&flagCfg.Output.Compression, "compression", flagCfg.Output.Compression, "compression codec (none, gzip, snappy, zstd)")
	f.StringVar(&flagCfg.Output.Target, "output", flagCfg.Output.Target, "output file path, s3:// URI, or URL")
	f.StringVar(&flagCfg.Output.S3Endpoint, "s3-endpoint", flagCfg.Output.S3Endpoint, "custom S3/MinIO endpoint URL")
	f.StringVar(&flagCfg.Output.S3Region, "s3-region", flagCfg.Output.S3Region, "AWS S3 region")
	f.StringSliceVar(&flagCfg.Output.KafkaBrokers, "kafka-brokers", flagCfg.Output.KafkaBrokers, "comma-separated Kafka broker addresses")
	f.StringVar(&flagCfg.Output.KafkaTopic, "kafka-topic", flagCfg.Output.KafkaTopic, "Kafka destination topic")
	f.StringVar(&flagCfg.Output.KafkaKey, "kafka-key", flagCfg.Output.KafkaKey, "Kafka partition key field (event_id, device_id, user_id)")
	f.StringVar(&httpURL, "http-url", "", "HTTP endpoint URL (implies --sink http)")
	f.IntVar(&flagCfg.Output.HTTPBatchSize, "http-batch-size", flagCfg.Output.HTTPBatchSize, "events per HTTP POST micro-batch")
	f.DurationVar(&flagCfg.Output.HTTPTimeout, "http-timeout", flagCfg.Output.HTTPTimeout, "HTTP client timeout")
	f.StringArrayVar(&httpHeaders, "http-header", nil, "custom HTTP header (key=value or key: value, repeatable)")
	f.Uint64Var(&flagCfg.Seed, "seed", flagCfg.Seed, "PRNG seed for deterministic output")
	f.IntVar(&flagCfg.Workers, "workers", flagCfg.Workers, "number of worker goroutines")
	f.StringVar(&startTimeStr, "start-time", "", "RFC3339 start timestamp anchor")
	f.IntVar(&flagCfg.IoTDevices, "iot-devices", flagCfg.IoTDevices, "number of simulated IoT devices")
	f.IntVar(&flagCfg.EcommerceUsers, "ecommerce-users", flagCfg.EcommerceUsers, "number of simulated e-commerce users")
	f.IntVar(&flagCfg.EcommerceProducts, "ecommerce-products", flagCfg.EcommerceProducts, "number of simulated e-commerce products")
	f.Float64Var(&flagCfg.Chaos.DuplicateRate, "chaos-dup-rate", flagCfg.Chaos.DuplicateRate, "duplicate event injection rate [0,1]")
	f.Float64Var(&flagCfg.Chaos.LateRate, "chaos-late-rate", flagCfg.Chaos.LateRate, "late event injection rate [0,1]")
	f.DurationVar(&flagCfg.Chaos.LateMaxDelay, "chaos-late-max-delay", flagCfg.Chaos.LateMaxDelay, "maximum delay subtracted from event_time for late events")
	f.Float64Var(&flagCfg.Chaos.NullRate, "chaos-null-rate", flagCfg.Chaos.NullRate, "null field injection rate [0,1]")
	f.Float64Var(&flagCfg.Chaos.MalformedRate, "chaos-malformed-rate", flagCfg.Chaos.MalformedRate, "malformed event injection rate [0,1]")
	f.DurationVar(&flagCfg.Chaos.SpikeEvery, "chaos-spike-every", flagCfg.Chaos.SpikeEvery, "interval between volume spikes in stream mode")
	f.Float64Var(&flagCfg.Chaos.SpikeMult, "chaos-spike-mult", flagCfg.Chaos.SpikeMult, "rate multiplier during volume spikes")
	f.DurationVar(&flagCfg.Chaos.SpikeDur, "chaos-spike-dur", flagCfg.Chaos.SpikeDur, "duration of each volume spike")

	return cmd
}

func parseHTTPHeader(raw string) (string, string, error) {
	idx := strings.IndexAny(raw, "=:")
	if idx <= 0 {
		return "", "", fmt.Errorf("invalid --http-header %q (expected key=value or key: value)", raw)
	}
	k := strings.TrimSpace(raw[:idx])
	v := strings.TrimSpace(raw[idx+1:])
	if k == "" {
		return "", "", fmt.Errorf("invalid --http-header %q (expected key=value or key: value)", raw)
	}
	return k, v, nil
}
