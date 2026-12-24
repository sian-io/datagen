package config

import (
	"math"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Mode != "batch" || cfg.Preset != "iot" || cfg.Workers <= 0 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.IoTDevices != 100 || cfg.EcommerceUsers != 1000 || cfg.EcommerceProducts != 200 {
		t.Fatalf("unexpected preset defaults: %+v", cfg)
	}
	if cfg.Output.Format != "ndjson" || cfg.Output.Compression != "none" {
		t.Fatalf("unexpected output defaults: %+v", cfg.Output)
	}
	if cfg.Output.KafkaKey != "event_id" || cfg.Output.HTTPBatchSize != 100 {
		t.Fatalf("unexpected network defaults: %+v", cfg.Output)
	}
}

func TestResolveDefaults_ExplicitSeedZeroPreserved(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Seed = 0
	cfg.SeedSet = true
	cfg.ResolveDefaults()
	if cfg.Seed != 0 {
		t.Fatalf("expected explicit seed 0 to be preserved, got %d", cfg.Seed)
	}
	if !cfg.StartTime.Equal(DefaultBatchStartTime) {
		t.Fatalf("expected default batch start time %v, got %v", DefaultBatchStartTime, cfg.StartTime)
	}
}

func TestResolveDefaults_OmittedSeedGeneratesNonZero(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SeedSet = false
	cfg.ResolveDefaults()
	if !cfg.SeedSet || cfg.Seed == 0 {
		t.Fatalf("expected generated non-zero seed with SeedSet=true, got seed=%d set=%v", cfg.Seed, cfg.SeedSet)
	}
}

func TestResolveDefaults_InfersSinkFromTarget(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Output.Target = "s3://raw-zone/iot.parquet"
	cfg.ResolveDefaults()
	if cfg.Output.Sink != "s3" {
		t.Fatalf("expected inferred sink s3, got %q", cfg.Output.Sink)
	}
}

func TestValidate_ValidConfigs(t *testing.T) {
	batch := DefaultConfig()
	batch.Rows = 1000
	batch.Output.Target = "./tmp/out.ndjson"
	batch.ResolveDefaults()
	if err := batch.Validate(); err != nil {
		t.Fatalf("expected valid batch config, got %v", err)
	}

	stream := DefaultConfig()
	stream.Mode = "stream"
	stream.Rate = 500
	stream.Duration = 10 * time.Second
	stream.Output.Sink = "stdout"
	stream.ResolveDefaults()
	if err := stream.Validate(); err != nil {
		t.Fatalf("expected valid stream config, got %v", err)
	}
}

func TestValidate_RejectsInvalidCombinations(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"invalid mode", func(c *Config) { c.Mode = "replay" }},
		{"invalid preset", func(c *Config) { c.Preset = "finance" }},
		{"negative rows", func(c *Config) { c.Rows = -1 }},
		{"zero rows batch", func(c *Config) { c.Rows = 0 }},
		{"dup rate > 1", func(c *Config) { c.Chaos.DuplicateRate = 1.5 }},
		{"dup rate NaN", func(c *Config) { c.Chaos.DuplicateRate = math.NaN() }},
		{"null rate < 0", func(c *Config) { c.Chaos.NullRate = -0.1 }},
		{"null rate +Inf", func(c *Config) { c.Chaos.NullRate = math.Inf(1) }},
		{"stream rate NaN", func(c *Config) { c.Mode = "stream"; c.Rate = math.NaN(); c.Output.Sink = "stdout" }},
		{"stream rate +Inf", func(c *Config) { c.Mode = "stream"; c.Rate = math.Inf(1); c.Output.Sink = "stdout" }},
		{"spike mult NaN", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Chaos.SpikeEvery = time.Minute; c.Chaos.SpikeMult = math.NaN(); c.Chaos.SpikeDur = 5 * time.Second }},
		{"spike mult +Inf", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Chaos.SpikeEvery = time.Minute; c.Chaos.SpikeMult = math.Inf(1); c.Chaos.SpikeDur = 5 * time.Second }},
		{"late rate without delay", func(c *Config) { c.Chaos.LateRate = 0.05; c.Chaos.LateMaxDelay = 0 }},
		{"parquet with gzip", func(c *Config) { c.Output.Format = "parquet"; c.Output.Compression = "gzip" }},
		{"csv with snappy", func(c *Config) { c.Output.Format = "csv"; c.Output.Compression = "snappy" }},
		{"parquet with malformed", func(c *Config) { c.Output.Format = "parquet"; c.Chaos.MalformedRate = 0.01 }},
		{"s3 without s3 scheme", func(c *Config) { c.Output.Sink = "s3"; c.Output.Target = "./local.parquet" }},
		{"kafka without brokers", func(c *Config) { c.Output.Sink = "kafka"; c.Output.KafkaTopic = "t" }},
		{"kafka without topic", func(c *Config) { c.Output.Sink = "kafka"; c.Output.KafkaBrokers = []string{"localhost:9092"} }},
		{"invalid kafka key", func(c *Config) { c.Output.Sink = "kafka"; c.Output.KafkaBrokers = []string{"localhost:9092"}; c.Output.KafkaTopic = "t"; c.Output.KafkaKey = "bad_key" }},
		{"http without url", func(c *Config) { c.Output.Sink = "http"; c.Output.Target = "" }},
		{"spike without mult", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Chaos.SpikeEvery = time.Minute; c.Chaos.SpikeMult = 1; c.Chaos.SpikeDur = 5 * time.Second }},
		{"spike without dur", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Chaos.SpikeEvery = time.Minute; c.Chaos.SpikeMult = 3; c.Chaos.SpikeDur = 0 }},
		{"stream negative duration", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Duration = -5 * time.Second; c.Output.Sink = "stdout" }},
		{"spike negative every", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Chaos.SpikeEvery = -time.Minute; c.Chaos.SpikeMult = 2; c.Chaos.SpikeDur = 5 * time.Second }},
		{"spike dur >= every", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Chaos.SpikeEvery = time.Minute; c.Chaos.SpikeMult = 2; c.Chaos.SpikeDur = time.Minute }},
		{"stdout with csv format", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Output.Format = "csv" }},
		{"stdout with gzip compression", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "stdout"; c.Output.Compression = "gzip" }},
		{"http with parquet format", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "http"; c.Output.Target = "http://localhost:8080"; c.Output.Format = "parquet" }},
		{"http with zstd compression", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "http"; c.Output.Target = "http://localhost:8080"; c.Output.Compression = "zstd" }},
		{"kafka with csv format", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "kafka"; c.Output.KafkaBrokers = []string{"localhost:9092"}; c.Output.KafkaTopic = "t"; c.Output.Format = "csv" }},
		{"kafka with gzip compression", func(c *Config) { c.Mode = "stream"; c.Rate = 10; c.Output.Sink = "kafka"; c.Output.KafkaBrokers = []string{"localhost:9092"}; c.Output.KafkaTopic = "t"; c.Output.Compression = "gzip" }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Rows = 100
			cfg.Output.Target = "./tmp/out"
			cfg.ResolveDefaults()
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected error for case %q, got nil", tc.name)
			}
		})
	}
}
