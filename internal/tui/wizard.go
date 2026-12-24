package tui

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"charm.land/huh/v2"

	"github.com/sian-io/datagen/internal/config"
)

type wizardStep struct {
	Index int
	Label string
}

var wizardSteps = []wizardStep{
	{Index: 0, Label: "Target"},
	{Index: 1, Label: "Volume"},
	{Index: 2, Label: "Chaos"},
	{Index: 3, Label: "Output"},
}

func initialSeedString(cfg config.Config) string {
	if !cfg.SeedSet {
		return ""
	}
	return strconv.FormatUint(cfg.Seed, 10)
}

func wizardStepForFieldKey(key string) int {
	switch key {
	case "mode", "preset":
		return 0
	case "rows", "batch_seed", "rate", "duration", "stream_seed":
		return 1
	case "dup_rate", "late_rate", "null_rate":
		return 2
	case "format", "compression", "target":
		return 3
	default:
		return 0
	}
}

func isTextFieldKey(key string) bool {
	switch key {
	case "rows", "batch_seed", "rate", "duration", "stream_seed",
		"dup_rate", "late_rate", "null_rate", "target":
		return true
	default:
		return false
	}
}

func compressionOptionsForFormat(format string) []huh.Option[string] {
	if format == "parquet" {
		return []huh.Option[string]{
			huh.NewOption("None", "none"),
			huh.NewOption("Snappy", "snappy"),
			huh.NewOption("Zstd", "zstd"),
		}
	}
	return []huh.Option[string]{
		huh.NewOption("None", "none"),
		huh.NewOption("Gzip", "gzip"),
		huh.NewOption("Zstd", "zstd"),
	}
}

func validateWizardProb(s string) (float64, error) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
		return 0, fmt.Errorf("must be between 0 and 1")
	}
	return v, nil
}

func validateWizardRate(s string) (float64, error) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0, fmt.Errorf("enter a positive number")
	}
	return v, nil
}

func validateWizardTarget(s string, _ string) error {
	if strings.TrimSpace(s) == "" {
		return fmt.Errorf("output target is required in interactive mode (use 'datagen run' for stdout)")
	}
	return nil
}

// NewWizardForm constructs the interactive configuration form styled with the
// shared semantic theme and mode-aware step groups.
func NewWizardForm(cfg *config.Config) *huh.Form {
	return newWizardFormWithTheme(cfg, AdaptiveHuhTheme(), true)
}

func newWizardFormWithTheme(cfg *config.Config, theme huh.Theme, showHelp bool) *huh.Form {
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

	validateSeed := func(s string) error {
		s = strings.TrimSpace(s)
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
	}

	validateRateProb := func(dst *float64, onLate bool) func(string) error {
		return func(s string) error {
			v, err := validateWizardProb(s)
			if err != nil {
				return err
			}
			*dst = v
			if onLate && v > 0 && cfg.Chaos.LateMaxDelay == 0 {
				cfg.Chaos.LateMaxDelay = 30 * time.Minute
			}
			return nil
		}
	}

	targetGroup := huh.NewGroup(
		huh.NewSelect[string]().
			Key("mode").
			Title("Mode").
			Options(
				huh.NewOption("Batch   · bounded file export", "batch"),
				huh.NewOption("Stream  · continuous rate-paced events", "stream"),
			).
			Value(&cfg.Mode),
		huh.NewSelect[string]().
			Key("preset").
			Title("Preset").
			Options(
				huh.NewOption("IoT Telemetry       · sensor time-series", "iot"),
				huh.NewOption("E-commerce Funnel   · user session events", "ecommerce"),
			).
			Value(&cfg.Preset),
	).
		Title("Mode & Domain Preset").
		Description("Choose execution mode and synthetic event schema.")

	batchVolumeGroup := huh.NewGroup(
		huh.NewInput().
			Key("rows").
			Title("Rows").
			Description("Total synthetic records to generate.").
			Prompt("› ").
			Placeholder("100000").
			Value(&rowsStr).
			Validate(func(s string) error {
				v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
				if err != nil || v <= 0 {
					return fmt.Errorf("enter a positive integer")
				}
				cfg.Rows = v
				return nil
			}),
		huh.NewInput().
			Key("batch_seed").
			Title("Seed").
			Description("Optional PRNG seed for deterministic output (blank = random).").
			Prompt("› ").
			Placeholder("random").
			Value(&seedStr).
			Validate(validateSeed),
	).
		Title("Batch Volume & Seed").
		Description("Configure dataset size and reproducibility.").
		WithHideFunc(func() bool { return cfg.Mode != "batch" })

	streamVolumeGroup := huh.NewGroup(
		huh.NewInput().
			Key("rate").
			Title("Rate (events/s)").
			Description("Target continuous emission throughput.").
			Prompt("› ").
			Placeholder("100").
			Value(&rateStr).
			Validate(func(s string) error {
				v, err := validateWizardRate(s)
				if err != nil {
					return err
				}
				cfg.Rate = v
				return nil
			}),
		huh.NewInput().
			Key("duration").
			Title("Duration").
			Description("Stream length such as 30s, 5m, or 0s for unbounded.").
			Prompt("› ").
			Placeholder("30s").
			Value(&durStr).
			Validate(func(s string) error {
				d, err := time.ParseDuration(strings.TrimSpace(s))
				if err != nil || d < 0 {
					return fmt.Errorf("invalid duration (e.g. 30s, 5m)")
				}
				cfg.Duration = d
				return nil
			}),
		huh.NewInput().
			Key("stream_seed").
			Title("Seed").
			Description("Optional PRNG seed for deterministic output (blank = random).").
			Prompt("› ").
			Placeholder("random").
			Value(&seedStr).
			Validate(validateSeed),
	).
		Title("Stream Throughput & Seed").
		Description("Configure emission rate, run duration, and reproducibility.").
		WithHideFunc(func() bool { return cfg.Mode != "stream" })

	chaosGroup := huh.NewGroup(
		huh.NewInput().
			Key("dup_rate").
			Title("Duplicate rate [0, 1]").
			Prompt("› ").
			Placeholder("0").
			Value(&dupStr).
			Validate(validateRateProb(&cfg.Chaos.DuplicateRate, false)),
		huh.NewInput().
			Key("late_rate").
			Title("Late arrival rate [0, 1]").
			Prompt("› ").
			Placeholder("0").
			Value(&lateStr).
			Validate(validateRateProb(&cfg.Chaos.LateRate, true)),
		huh.NewInput().
			Key("null_rate").
			Title("Null injection rate [0, 1]").
			Prompt("› ").
			Placeholder("0").
			Value(&nullStr).
			Validate(validateRateProb(&cfg.Chaos.NullRate, false)),
	).
		Title("Chaos Injection").
		Description("Simulate duplicates, late watermarks, and null fields (0 = disabled).")

	outputGroup := huh.NewGroup(
		huh.NewSelect[string]().
			Key("format").
			Title("Format").
			Options(
				huh.NewOption("NDJSON", "ndjson"),
				huh.NewOption("CSV", "csv"),
				huh.NewOption("Parquet", "parquet"),
			).
			Value(&cfg.Output.Format),
		huh.NewSelect[string]().
			Key("compression").
			Title("Compression").
			Height(4).
			OptionsFunc(func() []huh.Option[string] {
				return compressionOptionsForFormat(cfg.Output.Format)
			}, &cfg.Output.Format).
			Value(&cfg.Output.Compression),
		huh.NewInput().
			Key("target").
			Title("Output target").
			Prompt("› ").
			Placeholder("./tmp/output.ndjson").
			Value(&cfg.Output.Target).
			Validate(func(s string) error {
				return validateWizardTarget(s, cfg.Mode)
			}),
	).
		Title("Output Destination").
		Description("Select serialization format, compression codec, and destination path.")

	return huh.NewForm(
		targetGroup,
		batchVolumeGroup,
		streamVolumeGroup,
		chaosGroup,
		outputGroup,
	).
		WithTheme(theme).
		WithShowHelp(showHelp)
}
