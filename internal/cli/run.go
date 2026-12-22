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
)

func RunJob(ctx context.Context, cfg config.Config, metrics *engine.Metrics) error {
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

	if cfg.Mode != "batch" {
		return fmt.Errorf("mode %q is not implemented yet", cfg.Mode)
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
		metrics = engine.NewMetrics(cfg.Rows, time.Now())
	}

	runner := engine.NewBatchRunner(cfg, genFactory, chaosFactory, out, metrics)
	return runner.Run(ctx)
}
