package tui

import (
	"fmt"
	"strconv"
	"time"

	"charm.land/huh/v2"

	"github.com/sian-io/datagen/internal/config"
)

func initialSeedString(cfg config.Config) string {
	if !cfg.SeedSet {
		return ""
	}
	return strconv.FormatUint(cfg.Seed, 10)
}

func NewWizardForm(cfg *config.Config) *huh.Form {
	rowsStr := strconv.FormatInt(cfg.Rows, 10)
	rateStr := strconv.FormatFloat(cfg.Rate, 'f', -1, 64)
	durStr := cfg.Duration.String()
	if cfg.Duration == 0 {
		durStr = "30s"
	}
	seedStr := initialSeedString(*cfg)
	dupStr := strconv.FormatFloat(cfg.Chaos.DuplicateRate, 'f', -1, 64)
	lateStr := strconv.FormatFloat(cfg.Chaos.LateRate, 'f', -1, 64)
	nullStr := strconv.FormatFloat(cfg.Chaos.NullRate, 'f', -1, 64)
	if cfg.Output.Target == "" {
		cfg.Output.Target = "./tmp/output.ndjson"
	}

	return huh.NewForm(
		huh.NewGroup(
			huh.NewSelect[string]().
				Title("Mode").
				Options(
					huh.NewOption("Batch", "batch"),
					huh.NewOption("Stream", "stream"),
				).
				Value(&cfg.Mode),
			huh.NewSelect[string]().
				Title("Preset").
				Options(
					huh.NewOption("IoT Telemetry", "iot"),
					huh.NewOption("E-commerce Funnel", "ecommerce"),
				).
				Value(&cfg.Preset),
		),
		huh.NewGroup(
			huh.NewInput().
				Title("Rows (batch mode)").
				Value(&rowsStr).
				Validate(func(s string) error {
					v, err := strconv.ParseInt(s, 10, 64)
					if err != nil || v <= 0 {
						return fmt.Errorf("enter a positive integer")
					}
					cfg.Rows = v
					return nil
				}),
			huh.NewInput().
				Title("Rate events/s (stream mode)").
				Value(&rateStr).
				Validate(func(s string) error {
					v, err := strconv.ParseFloat(s, 64)
					if err != nil || v <= 0 {
						return fmt.Errorf("enter a positive number")
					}
					cfg.Rate = v
					return nil
				}),
			huh.NewInput().
				Title("Duration (stream mode, e.g. 30s, 5m)").
				Value(&durStr).
				Validate(func(s string) error {
					d, err := time.ParseDuration(s)
					if err != nil || d < 0 {
						return fmt.Errorf("invalid duration")
					}
					cfg.Duration = d
					return nil
				}),
			huh.NewInput().
				Title("Seed (empty for random)").
				Value(&seedStr).
				Validate(func(s string) error {
					if s == "" {
						cfg.SeedSet = false
						return nil
					}
					v, err := strconv.ParseUint(s, 10, 64)
					if err != nil {
						return fmt.Errorf("enter an unsigned integer")
					}
					cfg.Seed = v
					cfg.SeedSet = true
					return nil
				}),
		),
		huh.NewGroup(
			huh.NewInput().
				Title("Duplicate rate [0,1]").
				Value(&dupStr).
				Validate(func(s string) error {
					v, err := strconv.ParseFloat(s, 64)
					if err != nil || v < 0 || v > 1 {
						return fmt.Errorf("must be between 0 and 1")
					}
					cfg.Chaos.DuplicateRate = v
					return nil
				}),
			huh.NewInput().
				Title("Late rate [0,1]").
				Value(&lateStr).
				Validate(func(s string) error {
					v, err := strconv.ParseFloat(s, 64)
					if err != nil || v < 0 || v > 1 {
						return fmt.Errorf("must be between 0 and 1")
					}
					cfg.Chaos.LateRate = v
					if v > 0 && cfg.Chaos.LateMaxDelay == 0 {
						cfg.Chaos.LateMaxDelay = 30 * time.Minute
					}
					return nil
				}),
			huh.NewInput().
				Title("Null rate [0,1]").
				Value(&nullStr).
				Validate(func(s string) error {
					v, err := strconv.ParseFloat(s, 64)
					if err != nil || v < 0 || v > 1 {
						return fmt.Errorf("must be between 0 and 1")
					}
					cfg.Chaos.NullRate = v
					return nil
				}),
		),
		huh.NewGroup(
			huh.NewSelect[string]().
				Title("Format").
				Options(
					huh.NewOption("NDJSON", "ndjson"),
					huh.NewOption("CSV", "csv"),
					huh.NewOption("Parquet", "parquet"),
				).
				Value(&cfg.Output.Format),
			huh.NewSelect[string]().
				Title("Compression").
				Options(
					huh.NewOption("None", "none"),
					huh.NewOption("Gzip", "gzip"),
					huh.NewOption("Snappy", "snappy"),
					huh.NewOption("Zstd", "zstd"),
				).
				Value(&cfg.Output.Compression),
			huh.NewInput().
				Title("Output target").
				Value(&cfg.Output.Target),
		),
	)
}
