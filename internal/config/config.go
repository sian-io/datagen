package config

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"time"
)

// DefaultBatchStartTime is the deterministic anchor timestamp used in batch mode
// when --start-time is omitted.
var DefaultBatchStartTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type OutputConfig struct {
	Sink          string
	Format        string
	Compression   string
	Target        string
	S3Endpoint    string
	S3Region      string
	HTTPBatchSize int
	HTTPTimeout   time.Duration
	HTTPHeaders   map[string]string
	KafkaBrokers  []string
	KafkaTopic    string
	KafkaKey      string
}

type ChaosConfig struct {
	DuplicateRate float64
	LateRate      float64
	LateMaxDelay  time.Duration
	NullRate      float64
	MalformedRate float64
	SpikeEvery    time.Duration
	SpikeMult     float64
	SpikeDur      time.Duration
}

type Config struct {
	Mode              string
	Preset            string
	Rows              int64
	Rate              float64
	Duration          time.Duration
	Seed              uint64
	SeedSet           bool
	Workers           int
	StartTime         time.Time
	StartTimeSet      bool
	IoTDevices        int
	EcommerceUsers    int
	EcommerceProducts int
	Output            OutputConfig
	Chaos             ChaosConfig
}

func DefaultConfig() Config {
	workers := runtime.NumCPU()
	if workers < 1 {
		workers = 1
	}
	return Config{
		Mode:              "batch",
		Preset:            "iot",
		Rows:              100_000,
		Rate:              100,
		Workers:           workers,
		IoTDevices:        100,
		EcommerceUsers:    1000,
		EcommerceProducts: 200,
		Output: OutputConfig{
			Format:        "ndjson",
			Compression:   "none",
			S3Region:      "us-east-1",
			HTTPBatchSize: 100,
			HTTPTimeout:   10 * time.Second,
			KafkaKey:      "event_id",
		},
	}
}

func (c *Config) ResolveDefaults() {
	if c.Workers <= 0 {
		w := runtime.NumCPU()
		if w < 1 {
			w = 1
		}
		c.Workers = w
	}

	if !c.SeedSet {
		c.Seed = randomNonZeroSeed()
		c.SeedSet = true
	}

	if !c.StartTimeSet && c.StartTime.IsZero() {
		if c.Mode == "batch" {
			c.StartTime = DefaultBatchStartTime
		} else {
			c.StartTime = time.Now().UTC()
		}
	}

	if c.Output.Sink == "" {
		switch {
		case strings.HasPrefix(c.Output.Target, "s3://"):
			c.Output.Sink = "s3"
		case strings.HasPrefix(c.Output.Target, "http://"), strings.HasPrefix(c.Output.Target, "https://"):
			c.Output.Sink = "http"
		case c.Mode == "stream" && strings.TrimSpace(c.Output.Target) == "":
			c.Output.Sink = "stdout"
		default:
			c.Output.Sink = "file"
		}
	}
}

func randomNonZeroSeed() uint64 {
	var buf [8]byte
	for {
		if _, err := rand.Read(buf[:]); err != nil {
			// Fallback to timestamp entropy only if crypto/rand fails.
			v := uint64(time.Now().UnixNano())
			if v == 0 {
				return 1
			}
			return v
		}
		if v := binary.LittleEndian.Uint64(buf[:]); v != 0 {
			return v
		}
	}
}

func (c Config) Validate() error {
	switch c.Mode {
	case "batch":
		if c.Rows <= 0 {
			return errors.New("rows must be > 0 in batch mode")
		}
	case "stream":
		if math.IsNaN(c.Rate) || math.IsInf(c.Rate, 0) || c.Rate <= 0 {
			return errors.New("rate must be finite and > 0 in stream mode")
		}
		if c.Duration < 0 {
			return errors.New("duration must be >= 0 in stream mode")
		}
	default:
		return fmt.Errorf("invalid mode %q (must be batch or stream)", c.Mode)
	}

	switch c.Preset {
	case "iot", "ecommerce":
	default:
		return fmt.Errorf("invalid preset %q (must be iot or ecommerce)", c.Preset)
	}

	if err := validateRate("duplicate_rate", c.Chaos.DuplicateRate); err != nil {
		return err
	}
	if err := validateRate("late_rate", c.Chaos.LateRate); err != nil {
		return err
	}
	if err := validateRate("null_rate", c.Chaos.NullRate); err != nil {
		return err
	}
	if err := validateRate("malformed_rate", c.Chaos.MalformedRate); err != nil {
		return err
	}

	if c.Chaos.LateRate > 0 && c.Chaos.LateMaxDelay <= 0 {
		return errors.New("late_max_delay must be > 0 when late_rate > 0")
	}

	if c.Chaos.SpikeEvery < 0 {
		return errors.New("spike_every must be >= 0")
	}
	if c.Chaos.SpikeEvery > 0 {
		if math.IsNaN(c.Chaos.SpikeMult) || math.IsInf(c.Chaos.SpikeMult, 0) || c.Chaos.SpikeMult <= 1 {
			return errors.New("spike_mult must be finite and > 1 when spike_every > 0")
		}
		if c.Chaos.SpikeDur <= 0 {
			return errors.New("spike_dur must be > 0 when spike_every > 0")
		}
		if c.Chaos.SpikeDur >= c.Chaos.SpikeEvery {
			return errors.New("spike_dur must be < spike_every when spike_every > 0")
		}
	}

	switch c.Output.Format {
	case "ndjson", "csv":
		switch c.Output.Compression {
		case "none", "gzip", "zstd", "":
		default:
			return fmt.Errorf("compression %q is not supported for format %q", c.Output.Compression, c.Output.Format)
		}
	case "parquet":
		switch c.Output.Compression {
		case "none", "snappy", "zstd", "":
		default:
			return fmt.Errorf("compression %q is not supported for format %q", c.Output.Compression, c.Output.Format)
		}
		if c.Chaos.MalformedRate > 0 {
			return errors.New("malformed_rate > 0 is not supported for parquet format")
		}
	default:
		return fmt.Errorf("invalid format %q (must be ndjson, csv, or parquet)", c.Output.Format)
	}

	switch c.Output.Sink {
	case "file":
		if strings.TrimSpace(c.Output.Target) == "" {
			return errors.New("output target is required for file sink")
		}
	case "stdout":
		if err := validateNDJSONOnlySink(c.Output); err != nil {
			return err
		}
	case "s3":
		if !strings.HasPrefix(c.Output.Target, "s3://") {
			return fmt.Errorf("s3 sink requires target starting with s3://, got %q", c.Output.Target)
		}
	case "http":
		if strings.TrimSpace(c.Output.Target) == "" {
			return errors.New("http sink requires a target URL")
		}
		if err := validateNDJSONOnlySink(c.Output); err != nil {
			return err
		}
	case "kafka":
		if len(c.Output.KafkaBrokers) == 0 {
			return errors.New("kafka sink requires at least one broker")
		}
		if strings.TrimSpace(c.Output.KafkaTopic) == "" {
			return errors.New("kafka sink requires a topic")
		}
		switch c.Output.KafkaKey {
		case "event_id", "device_id", "user_id":
		default:
			return fmt.Errorf("invalid kafka_key %q (must be event_id, device_id, or user_id)", c.Output.KafkaKey)
		}
		if err := validateNDJSONOnlySink(c.Output); err != nil {
			return err
		}
	default:
		return fmt.Errorf("invalid sink %q (must be file, stdout, s3, http, or kafka)", c.Output.Sink)
	}

	return nil
}

func validateRate(name string, v float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
		return fmt.Errorf("%s must be between 0 and 1, got %v", name, v)
	}
	return nil
}

func validateNDJSONOnlySink(out OutputConfig) error {
	if out.Format != "" && out.Format != "ndjson" {
		return fmt.Errorf("sink %q only supports ndjson format, got %q", out.Sink, out.Format)
	}
	if out.Compression != "" && out.Compression != "none" {
		return fmt.Errorf("sink %q does not support compression %q", out.Sink, out.Compression)
	}
	return nil
}
