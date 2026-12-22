package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadYAML_ReadmeExample(t *testing.T) {
	raw := `mode: batch
preset: ecommerce
rows: 500000
seed: 42
workers: 8
output:
  format: parquet
  compression: snappy
  target: ./data/ecommerce_raw.parquet
chaos:
  duplicate_rate: 0.02
  late_rate: 0.05
  late_max_delay: 30m
  null_rate: 0.01
`
	p := filepath.Join(t.TempDir(), "datagen.yaml")
	if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadYAML(p)
	if err != nil {
		t.Fatalf("LoadYAML: %v", err)
	}
	if cfg.Mode != "batch" || cfg.Preset != "ecommerce" || cfg.Rows != 500_000 {
		t.Fatalf("unexpected core fields: %+v", cfg)
	}
	if cfg.Seed != 42 || !cfg.SeedSet || cfg.Workers != 8 {
		t.Fatalf("unexpected seed/workers: seed=%d set=%v workers=%d", cfg.Seed, cfg.SeedSet, cfg.Workers)
	}
	if cfg.Output.Format != "parquet" || cfg.Output.Compression != "snappy" || cfg.Output.Target != "./data/ecommerce_raw.parquet" {
		t.Fatalf("unexpected output: %+v", cfg.Output)
	}
	if cfg.Chaos.DuplicateRate != 0.02 || cfg.Chaos.LateRate != 0.05 || cfg.Chaos.LateMaxDelay != 30*time.Minute || cfg.Chaos.NullRate != 0.01 {
		t.Fatalf("unexpected chaos: %+v", cfg.Chaos)
	}
}

func TestLoadYAML_RejectsUnknownFields(t *testing.T) {
	p := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(p, []byte("unknown_key: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadYAML(p); err == nil {
		t.Fatal("expected error for unknown YAML field, got nil")
	}
}

func TestLoadYAML_ExplicitSeedZero(t *testing.T) {
	p := filepath.Join(t.TempDir(), "seed0.yaml")
	if err := os.WriteFile(p, []byte("seed: 0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadYAML(p)
	if err != nil {
		t.Fatalf("LoadYAML: %v", err)
	}
	if cfg.Seed != 0 || !cfg.SeedSet {
		t.Fatalf("expected Seed=0 SeedSet=true, got seed=%d set=%v", cfg.Seed, cfg.SeedSet)
	}
}
