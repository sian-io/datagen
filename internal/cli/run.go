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
	httpsink "github.com/sian-io/datagen/internal/sink/http"
	"github.com/sian-io/datagen/internal/sink/kafka"
	"github.com/sian-io/datagen/internal/sink/s3"
	"github.com/sian-io/datagen/internal/sink/stdout"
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
	if err := ctx.Err(); err != nil {
		return err
	}

	var genFactory engine.GeneratorFactory
	var columns, criticalFields []string
	switch cfg.Preset {
	case "iot":
		columns = iot.Columns()
		criticalFields = iot.CriticalFields()
		fleet := iot.NewFleet(cfg.IoTDevices, cfg.Seed)
		if cfg.Mode == "stream" {
			streamWorkers := engine.EffectiveStreamWorkers(cfg.Workers)
			if streamWorkers > fleet.Len() {
				streamWorkers = fleet.Len()
			}
			cfg.Workers = streamWorkers
			genFactory = func(id uint64) preset.Generator {
				return fleet.NewShard(int(id), streamWorkers)
			}
		} else {
			genFactory = func(uint64) preset.Generator {
				return fleet.NewGenerator()
			}
		}
	case "ecommerce":
		columns = ecommerce.Columns()
		criticalFields = ecommerce.CriticalFields()
		cat := ecommerce.NewCatalog(cfg.EcommerceUsers, cfg.EcommerceProducts, cfg.Seed)
		genFactory = func(uint64) preset.Generator {
			return cat.NewGenerator()
		}
	default:
		return fmt.Errorf("preset %q is not implemented yet", cfg.Preset)
	}

	chaosFactory := func(uint64) *chaos.Pipeline {
		return chaos.NewFromConfig(cfg.Chaos, criticalFields)
	}

	var out sink.Sink
	var err error
	switch cfg.Output.Sink {
	case "file":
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
	case "stdout":
		out = stdout.New(nil)
	case "http":
		out, err = httpsink.New(httpsink.Options{
			Ctx:       ctx,
			URL:       cfg.Output.Target,
			BatchSize: cfg.Output.HTTPBatchSize,
			Timeout:   cfg.Output.HTTPTimeout,
			Headers:   cfg.Output.HTTPHeaders,
		})
	case "s3":
		out, err = s3.New(ctx, s3.Options{
			URI:         cfg.Output.Target,
			Endpoint:    cfg.Output.S3Endpoint,
			Region:      cfg.Output.S3Region,
			Format:      cfg.Output.Format,
			Compression: cfg.Output.Compression,
			Preset:      cfg.Preset,
			Columns:     columns,
		})
	case "kafka":
		out, err = kafka.New(kafka.Options{
			Ctx:      ctx,
			Brokers:  cfg.Output.KafkaBrokers,
			Topic:    cfg.Output.KafkaTopic,
			KeyField: cfg.Output.KafkaKey,
		})
	default:
		return fmt.Errorf("sink %q is not implemented yet", cfg.Output.Sink)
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
