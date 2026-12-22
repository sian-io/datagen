package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/sian-io/datagen/internal/chaos"
	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
	"github.com/sian-io/datagen/internal/preset"
	"github.com/sian-io/datagen/internal/preset/ecommerce"
	"github.com/sian-io/datagen/internal/preset/iot"
	"github.com/sian-io/datagen/internal/sink"
	"github.com/sian-io/datagen/internal/sink/file"
	"github.com/sian-io/datagen/internal/tui"
)

func RunJob(ctx context.Context, cfg config.Config, metrics *engine.Metrics) error {
	return runJobWithCtrl(ctx, cfg, metrics, nil)
}

func runJobWithCtrl(ctx context.Context, cfg config.Config, metrics *engine.Metrics, setCtrl func(tui.StreamControl)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg.ResolveDefaults()
	if err := cfg.Validate(); err != nil {
		return err
	}

	var genFactory engine.GeneratorFactory
	var columns, criticalFields []string
	switch cfg.Preset {
	case "iot":
		sample := iot.New(cfg.IoTDevices, cfg.Seed)
		columns = sample.Columns()
		criticalFields = sample.CriticalFields()
		genFactory = func(uint64) preset.Generator {
			return iot.New(cfg.IoTDevices, cfg.Seed)
		}
	case "ecommerce":
		sample := ecommerce.New(cfg.EcommerceUsers, cfg.EcommerceProducts, cfg.Seed)
		columns = sample.Columns()
		criticalFields = sample.CriticalFields()
		genFactory = func(uint64) preset.Generator {
			return ecommerce.New(cfg.EcommerceUsers, cfg.EcommerceProducts, cfg.Seed)
		}
	default:
		return fmt.Errorf("preset %q is not implemented yet", cfg.Preset)
	}

	chaosFactory := func(uint64) *chaos.Pipeline {
		return chaos.NewFromConfig(cfg.Chaos, criticalFields)
	}

	if cfg.Output.Sink != "file" {
		return fmt.Errorf("sink %q is not implemented yet", cfg.Output.Sink)
	}

	var out sink.Sink
	var err error
	switch cfg.Output.Format {
	case "ndjson":
		out, err = file.NewNDJSONSink(cfg.Output.Target, cfg.Output.Compression)
	case "csv":
		out, err = file.NewCSVSink(cfg.Output.Target, columns, cfg.Output.Compression)
	case "parquet":
		out, err = file.NewParquetSink(cfg.Output.Target, cfg.Preset, cfg.Output.Compression)
	default:
		return fmt.Errorf("format %q is not implemented yet", cfg.Output.Format)
	}
	if err != nil {
		return err
	}

	if metrics == nil {
		var target int64
		if cfg.Mode == "batch" {
			target = cfg.Rows
		}
		metrics = engine.NewMetrics(target, time.Now())
	}

	switch cfg.Mode {
	case "batch":
		runner := engine.NewBatchRunner(cfg, genFactory, chaosFactory, out, metrics)
		return runner.Run(ctx)
	case "stream":
		runner := engine.NewStreamRunner(cfg, genFactory, chaosFactory, out, metrics)
		if setCtrl != nil {
			setCtrl(runner)
		}
		return runner.Run(ctx)
	default:
		_ = out.Close()
		return fmt.Errorf("mode %q is not implemented yet", cfg.Mode)
	}
}
