# datagen Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `datagen`, a pure-Go (`CGO_ENABLED=0`) synthetic data generator with a TUI-decoupled deterministic engine, `iot` and `ecommerce` presets, chaos injection middleware, batch (`NDJSON`, `CSV`, `Parquet` -> local/S3) and streaming (`stdout`, `HTTP`, `Kafka`) modes, YAML/CLI config, and a Charm v2 interactive TUI.

**Architecture:** Core packages (`internal/config`, `internal/engine`, `internal/preset`, `internal/chaos`, `internal/sink`) have zero dependency on UI/CLI packages (`internal/cli`, `internal/tui`). Batch execution partitions work into fixed 10,000-row blocks each seeded with `math/rand/v2.NewPCG(seed, blockID)` and flushed in block order for worker-count-independent determinism; streaming execution uses per-worker PCG RNGs, a token bucket rate limiter, and a spike controller.

**Tech Stack:** Go 1.27+ (`encoding/json/v2`, `math/rand/v2`, `compress/gzip`), `github.com/spf13/cobra`, `github.com/klauspost/compress/zstd`, `github.com/parquet-go/parquet-go`, `gopkg.in/yaml.v3`, `charm.land/huh/v2`, `charm.land/bubbletea/v2`, `charm.land/lipgloss/v2`, `github.com/aws/aws-sdk-go-v2/config` + `service/s3`, `github.com/twmb/franz-go/pkg/kgo`, Docker (`golang:1.27-alpine` -> `gcr.io/distroless/static-debian12`).

**Spec:** `README.md`, `docs/adr/adr_001_decoupled_core_tui_and_headless_cli.md`, `docs/adr/adr_002_deterministic_partitioned_prng.md`, `docs/adr/adr_003_domain_presets_and_chaos_middleware.md`.

## Global Constraints

1. Go 1.27+ module `github.com/sian-io/datagen`; required for `encoding/json/v2`.
2. Pure Go (`CGO_ENABLED=0`): every package and dependency (including Parquet and Kafka) must build and test with `CGO_ENABLED=0`.
3. Strict decoupling (ADR-001): `internal/engine`, `internal/preset`, `internal/chaos`, and `internal/sink` must never import `internal/tui`, `internal/cli`, `github.com/spf13/cobra`, or `charm.land/*`.
4. Determinism first (ADR-002): never call global `math/rand` or `time.Now()` inside presets or chaos rules; accept `*rand.Rand` (`math/rand/v2`) and `now time.Time` as parameters. Pass `json.Deterministic(true)` to `encoding/json/v2` whenever marshaling maps or determinism-hashed records.
5. Phase-gated validation: advance to the next phase only after `go test ./...`, `go vet ./...`, and `CGO_ENABLED=0 go build ./cmd/datagen` pass with zero errors.
6. Branch policy: working directly on `main` (explicit user consent recorded).

## Review Focus

1. Explicit `--seed 0` vs omitted `--seed`, and CLI zero-value overrides (`--chaos-dup-rate 0`) over non-zero YAML values — must preserve explicit zeros rather than falling back to random seeds or YAML values (Tasks 1, 10).
2. Incompatible format/compression/chaos combinations (`parquet` + `gzip`, `csv` + `snappy`, `parquet` + `malformed_rate > 0`) rejected in `Config.Validate()` with clear errors, and missing parent directories auto-created by file sinks (`os.MkdirAll`) so `--output ./tmp/iot.ndjson` works on a fresh repo (Tasks 1, 5).
3. Non-block-multiple and edge row counts (`rows = 1`, `rows = 10001`, `workers > numBlocks`) emit exact generated counts with zero deadlock and identical SHA-256 across `--workers 1` and `--workers 8` (Task 6).
4. Mid-run cancellation (`context.Canceled` / `SIGINT` / `SIGTERM`) or failing sinks stop workers cleanly without goroutine leaks, invoke `Flush()` and `Close()`, and propagate errors rather than silently truncating output (Tasks 6, 12).
5. Bare `datagen` invoked without a TTY exits with a clear hint to use `datagen run`, and `tui.ExportCLI` shell-quotes values containing spaces or special characters (Task 11).

## Phase Roadmap & Acceptance Criteria

| Phase | Tasks | Goal |
| :--- | :--- | :--- |
| Phase 1 — Functional MVP | Tasks 1–7 | Deterministic, high-throughput `NDJSON` and `CSV` generation via CLI with IoT preset and duplicate/null chaos. |
| Phase 2 — E-commerce, Parquet, YAML, and TUI | Tasks 8–11 | E-commerce Zipf funnel preset, late/malformed chaos, typed Parquet sink, YAML loader with CLI override precedence, and Charm v2 TUI. |
| Phase 3 — Streaming, Network Sinks, and Packaging | Tasks 12–15 | Token-bucket streaming engine with spikes and TUI controls, `stdout`/`HTTP`/`S3`/`Kafka` sinks, Dockerfile, and MinIO/Redpanda compose stack. |

- **Phase 1 Acceptance Criteria:**
  - `datagen run --mode batch --preset iot --rows 100000 --format ndjson --output ./tmp/iot.ndjson --seed 42` completes in `< 2s`.
  - Determinism test (`internal/engine/engine_test.go`): `--workers 1` vs `--workers 4` produce the exact same record set (identical SHA-256 after sorting by block/seq).
  - Statistical test (`internal/chaos/chaos_test.go`): 100,000 events with `duplicate_rate = 0.05` yield an observed duplicate rate in `[4.5%, 5.5%]`.
- **Phase 2 Acceptance Criteria:**
  - Generated `.parquet` files for both `iot` and `ecommerce` read cleanly via `parquet-go` read tests (`parquet.ReadFile`).
  - Bare `datagen` opens the TUI wizard & live metrics dashboard and prints the reproducible `datagen run ...` CLI command on completion.
  - `datagen run --config datagen.yaml` honors all YAML settings and lets explicit CLI flags override individual fields.
- **Phase 3 Acceptance Criteria:**
  - `CGO_ENABLED=0 go build ./cmd/datagen` compiles a single static binary.
  - Streaming to `stdout` maintains configured `--rate` within `±5%` and exits cleanly on `Ctrl+C` (`SIGINT`/`SIGTERM`) after calling `Flush()`.
  - Integration tests (`-tags=integration` against `docker-compose.test.yml`) verify Parquet writes to MinIO and publishing to a Kafka (Redpanda) topic.

## File Map

```text
.
├── .gitignore
├── Dockerfile
├── Makefile
├── docker-compose.test.yml
├── go.mod
├── go.sum
├── cmd/datagen/main.go
└── internal/
    ├── config/
    │   ├── config.go
    │   ├── config_test.go
    │   ├── yaml.go
    │   └── yaml_test.go
    ├── preset/
    │   ├── preset.go
    │   ├── preset_test.go
    │   ├── iot/
    │   │   ├── iot.go
    │   │   └── iot_test.go
    │   └── ecommerce/
    │       ├── ecommerce.go
    │       └── ecommerce_test.go
    ├── chaos/
    │   ├── pipeline.go
    │   ├── duplicate.go
    │   ├── corrupt.go
    │   ├── late.go
    │   └── chaos_test.go
    ├── sink/
    │   ├── sink.go
    │   ├── file/
    │   │   ├── compress.go
    │   │   ├── ndjson.go
    │   │   ├── csv.go
    │   │   ├── parquet.go
    │   │   ├── file_test.go
    │   │   └── parquet_test.go
    │   ├── stdout/
    │   │   ├── stdout.go
    │   │   └── stdout_test.go
    │   ├── http/
    │   │   ├── http.go
    │   │   └── http_test.go
    │   ├── s3/
    │   │   ├── s3.go
    │   │   ├── s3_test.go
    │   │   └── s3_integration_test.go
    │   └── kafka/
    │       ├── kafka.go
    │       ├── kafka_test.go
    │       └── kafka_integration_test.go
    ├── engine/
    │   ├── rng.go
    │   ├── metrics.go
    │   ├── runner.go
    │   ├── stream.go
    │   ├── rng_metrics_test.go
    │   ├── engine_test.go
    │   └── stream_test.go
    ├── tui/
    │   ├── cli_export.go
    │   ├── wizard.go
    │   ├── dashboard.go
    │   └── tui_test.go
    └── cli/
        ├── root.go
        ├── run.go
        └── root_test.go
```

---

### Task 1: [Phase 1] Module Bootstrap, Makefile, and Configuration

**Files:**
- Create: `go.mod`
- Create: `Makefile`
- Create: `.gitignore`
- Create: `internal/config/config.go`
- Test: `internal/config/config_test.go`

**Interfaces:**
- Consumes: Go 1.27 standard library (`crypto/rand`, `encoding/binary`, `errors`, `fmt`, `runtime`, `strings`, `time`).
- Produces:
  - `const DefaultBatchStartTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)` (implemented as `var DefaultBatchStartTime`)
  - `type OutputConfig struct { Sink, Format, Compression, Target, S3Endpoint, S3Region string; HTTPBatchSize int; HTTPTimeout time.Duration; HTTPHeaders map[string]string; KafkaBrokers []string; KafkaTopic, KafkaKey string }`
  - `type ChaosConfig struct { DuplicateRate, LateRate float64; LateMaxDelay time.Duration; NullRate, MalformedRate float64; SpikeEvery time.Duration; SpikeMult float64; SpikeDur time.Duration }`
  - `type Config struct { Mode, Preset string; Rows int64; Rate float64; Duration time.Duration; Seed uint64; SeedSet bool; Workers int; StartTime time.Time; StartTimeSet bool; IoTDevices, EcommerceUsers, EcommerceProducts int; Output OutputConfig; Chaos ChaosConfig }`
  - `func DefaultConfig() Config`
  - `func (c *Config) ResolveDefaults()`
  - `func (c Config) Validate() error`

- [ ] **Step 1: Create `go.mod`, `Makefile`, and `.gitignore`**

Create `go.mod` with module `github.com/sian-io/datagen` and `go 1.27`.
Create `.gitignore` ignoring `/bin/`, `/tmp/`, `/.superpowers/`, and `*.parquet` generated outside test fixtures.
Create `Makefile` with targets:
- `build`: `CGO_ENABLED=0 go build -o ./bin/datagen ./cmd/datagen`
- `test`: `go test -race ./...`
- `bench`: `go test -bench=. -benchmem ./...`
- `lint`: `go vet ./...`

- [ ] **Step 2: Write failing configuration tests in `internal/config/config_test.go`**

```go
package config

import (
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
		{"null rate < 0", func(c *Config) { c.Chaos.NullRate = -0.1 }},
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
```

- [ ] **Step 3: Run test to verify it fails**

Run: `go test ./internal/config -v`
Expected: FAIL with undefined `DefaultConfig`, `Config`, `DefaultBatchStartTime`.

- [ ] **Step 4: Implement `internal/config/config.go`**

Implement `OutputConfig`, `ChaosConfig`, `Config`, `DefaultBatchStartTime`, `DefaultConfig() Config`, `(c *Config) ResolveDefaults()`, and `(c Config) Validate() error`:
- `DefaultConfig()` sets `Mode: "batch"`, `Preset: "iot"`, `Rows: 100_000`, `Rate: 100`, `Workers: runtime.NumCPU()`, `IoTDevices: 100`, `EcommerceUsers: 1000`, `EcommerceProducts: 200`, `Output.Format: "ndjson"`, `Output.Compression: "none"`, `Output.HTTPBatchSize: 100`, `Output.HTTPTimeout: 10 * time.Second`, `Output.S3Region: "us-east-1"`, `Output.KafkaKey: "event_id"`.
- `ResolveDefaults()` sets `Workers = runtime.NumCPU()` (min 1) if `<= 0`; generates a non-zero `uint64` seed from `crypto/rand` only when `!c.SeedSet` (preserving explicit `Seed == 0`); sets `StartTime = DefaultBatchStartTime` when `!c.StartTimeSet` and `Mode == "batch"` (or `time.Now().UTC()` in `stream` mode if zero); infers `Output.Sink = "s3"` when `strings.HasPrefix(Output.Target, "s3://")` and `Sink == ""`, else `"file"` when `Sink == ""`.
- `Validate()` validates mode (`batch`|`stream`), preset (`iot`|`ecommerce`), positive `Rows` (in batch mode), positive `Rate` (in stream mode), all chaos rates in `[0, 1]`, `LateMaxDelay > 0` when `LateRate > 0`, `SpikeMult > 1` and `SpikeDur > 0` when `SpikeEvery > 0`, allowed format (`ndjson`|`csv`|`parquet`), compression compatibility (`ndjson`/`csv`: `none`|`gzip`|`zstd`; `parquet`: `none`|`snappy`|`zstd`), rejects `parquet` + `MalformedRate > 0`, and validates sink-specific requirements (`file`, `stdout`, `s3`, `http`, `kafka` with `KafkaKey` in `event_id`|`device_id`|`user_id`).

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test -race ./internal/config -v && go vet ./internal/config`
Expected: PASS (all 6 test functions pass, zero vet warnings).

- [ ] **Step 6: Commit**

```bash
git add go.mod Makefile .gitignore internal/config/config.go internal/config/config_test.go
git commit -m "feat: bootstrap go module, makefile, and config package"
```

---

### Task 2: [Phase 1] Core Contracts, Deterministic PRNG, and Atomic Metrics

**Files:**
- Create: `internal/engine/rng.go`
- Create: `internal/engine/metrics.go`
- Create: `internal/preset/preset.go`
- Create: `internal/sink/sink.go`
- Test: `internal/engine/rng_metrics_test.go`
- Test: `internal/preset/preset_test.go`

**Interfaces:**
- Consumes: Go 1.27 standard library (`fmt`, `maps`, `math/rand/v2`, `sync/atomic`, `time`).
- Produces:
  - `func engine.NewBlockRNG(seed, blockID uint64) *rand.Rand`
  - `func engine.NewWorkerRNG(seed, workerID uint64) *rand.Rand`
  - `type engine.MetricsSnapshot struct { Events, Target, Bytes, Duplicates, Late, Nulls, Malformed int64; Elapsed time.Duration; EventsPerSec, MBPerSec float64 }`
  - `type engine.Metrics struct { ... }`
  - `func engine.NewMetrics(target int64, startedAt time.Time) *Metrics`
  - `func (m *Metrics) AddEvents(n int64)`
  - `func (m *Metrics) AddBytes(n int64)`
  - `func (m *Metrics) SetBytes(n int64)`
  - `func (m *Metrics) AddDuplicates(n int64)`
  - `func (m *Metrics) AddLate(n int64)`
  - `func (m *Metrics) AddNulls(n int64)`
  - `func (m *Metrics) AddMalformed(n int64)`
  - `func (m *Metrics) Snapshot(now time.Time) MetricsSnapshot`
  - `type preset.Event struct { Preset, EventID string; EventTime, IngestedAt time.Time; BlockID, Seq uint64; Fields map[string]any; RawPayload []byte; Malformed bool }`
  - `func (e Event) Clone() Event`
  - `func (e Event) FlatMap() map[string]any`
  - `func (e Event) KeyValue(field string) string`
  - `func preset.FormatUUID(rng *rand.Rand) string`
  - `type preset.Generator interface { Name() string; Columns() []string; CriticalFields() []string; Next(rng *rand.Rand, now time.Time, blockID, seq uint64) Event }`
  - `type sink.Sink interface { Write(ev preset.Event) error; Flush() error; Close() error }`
  - `type sink.ByteCounter interface { BytesWritten() int64 }`

- [ ] **Step 1: Write failing tests in `internal/engine/rng_metrics_test.go` and `internal/preset/preset_test.go`**

In `internal/engine/rng_metrics_test.go`:
- `TestNewBlockRNG_DeterministicAndPartitioned`: two `NewBlockRNG(42, 7)` streams emit identical first 10 `Uint64()` values; `NewBlockRNG(42, 7)` differs from `NewBlockRNG(42, 8)`.
- `TestMetrics_ConcurrentSnapshots`: spawn 8 goroutines each adding events, bytes, duplicates, late, nulls, malformed; assert final `Snapshot(started.Add(2*time.Second))` matches exact totals and computes `EventsPerSec` and `MBPerSec > 0`.

In `internal/preset/preset_test.go`:
- `TestEvent_CloneDeepCopiesFieldsAndRaw`: mutating cloned `Fields` or `RawPayload` does not affect the original `Event`.
- `TestEvent_FlatMapAndKeyValue`: `FlatMap()` includes `event_id`, `event_time` (RFC3339Nano string), `ingested_at` (RFC3339Nano string), and all `Fields` entries; `KeyValue("event_id")` returns `EventID`, `KeyValue("device_id")` returns string value from `Fields`.
- `TestFormatUUID_DeterministicV4Shape`: two calls with `rand.New(rand.NewPCG(1, 2))` return identical 36-char UUID v4 strings (`uuid[14] == '4'`, variant nibble in `89ab`).

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/engine ./internal/preset -v`
Expected: FAIL with undefined symbols / missing packages.

- [ ] **Step 3: Implement `rng.go`, `metrics.go`, `preset.go`, and `sink.go`**

- `internal/engine/rng.go`: `NewBlockRNG` and `NewWorkerRNG` return `rand.New(rand.NewPCG(seed, id))`.
- `internal/engine/metrics.go`: store counters in `atomic.Int64`; `Snapshot(now)` divides `Events` by `elapsed.Seconds()` and `Bytes / (1024*1024)` by `elapsed.Seconds()` (guarding `elapsed <= 0`).
- `internal/preset/preset.go`: implement `Event`, `Clone()` (via `maps.Clone` + byte slice copy), `FlatMap()`, `KeyValue(field)`, `FormatUUID(rng)` (two `rng.Uint64()` calls formatted with RFC 4122 v4 version/variant bits), and `Generator`.
- `internal/sink/sink.go`: declare `Sink` and `ByteCounter` interfaces.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./internal/engine ./internal/preset ./internal/sink -v && go vet ./internal/engine ./internal/preset ./internal/sink`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/engine/rng.go internal/engine/metrics.go internal/engine/rng_metrics_test.go internal/preset/preset.go internal/preset/preset_test.go internal/sink/sink.go
git commit -m "feat: add core preset/sink contracts, partitioned PCG RNG, and atomic metrics"
```

---

### Task 3: [Phase 1] IoT Domain Preset

**Files:**
- Create: `internal/preset/iot/iot.go`
- Test: `internal/preset/iot/iot_test.go`

**Interfaces:**
- Consumes: `preset.Event`, `preset.Generator`, `preset.FormatUUID`, `engine.NewBlockRNG` (in tests).
- Produces:
  - `func iot.New(deviceCount int, seed uint64) *Generator` (implements `preset.Generator`).
  - Columns: `[]string{"event_id", "device_id", "sensor_type", "event_time", "ingested_at", "temperature_c", "humidity_pct", "vibration_mm_s", "battery_pct"}`.
  - CriticalFields: `[]string{"device_id", "temperature_c", "humidity_pct", "vibration_mm_s"}`.

- [ ] **Step 1: Write failing tests in `internal/preset/iot/iot_test.go`**

- `TestIoTGenerator_Deterministic`: two `iot.New(25, 42)` instances with identical `engine.NewBlockRNG(42, 0)` and timestamp emit identical `EventID` and `Fields` over 100 events.
- `TestIoTGenerator_FleetSizeAndColumns`: `iot.New(0, 1)` defaults to 100 devices; `Columns()` returns the 9 exact column names; `Name()` returns `"iot"`.
- `TestIoTGenerator_SmoothRandomWalkBounds`: generate 1,000 events for `iot.New(5, 99)` and assert `0 <= humidity_pct <= 100`, `vibration_mm_s >= 0`, `5 <= battery_pct <= 100`, and consecutive readings for the same device do not jump by `> 15°C`.
- `TestIoTGenerator_DiurnalTemperatureCycle`: compare mean `temperature_c` at `00:00` vs `12:00` UTC across 200 devices and assert `noonMean > midnightMean`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/preset/iot -v`
Expected: FAIL with missing package `internal/preset/iot`.

- [ ] **Step 3: Implement `internal/preset/iot/iot.go`**

- `New(deviceCount int, seed uint64)` defaults `deviceCount = 100` when `<= 0`.
- Uses `rand.New(rand.NewPCG(seed, 0x107))` to initialize each device (`dev-0001`..`dev-NNNN`) with `sensor_type` cycling `hvac`, `motor`, `compressor`, `turbine`, and baselines for `temperature_c`, `humidity_pct`, `vibration_mm_s`, `battery_pct`.
- `Next(rng, now, blockID, seq)` picks device `idx = int(seq % uint64(len(g.devices)))`, updates mean-reverting walk `x += alpha*(target-x) + sigma*rng.NormFloat64()` where temperature target includes diurnal cycle `4.0 * math.Sin(2*math.Pi*(hour-6)/24)`, clamps `humidity_pct` to `[0, 100]`, `vibration_mm_s` to `[0, ∞)`, drains `battery_pct` (wrapping to `100` when `< 5`), rounds floats to 2 decimal places, and returns `preset.Event` with `Preset: "iot"`, `EventID: preset.FormatUUID(rng)`, `EventTime: now`, `IngestedAt: now`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./internal/preset/iot -v && go vet ./internal/preset/iot`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/preset/iot/iot.go internal/preset/iot/iot_test.go
git commit -m "feat: implement deterministic IoT preset with mean-reverting random walk"
```

---

### Task 4: [Phase 1] Basic Chaos Middleware (Pipeline, Duplicate, Null)

**Files:**
- Create: `internal/chaos/pipeline.go`
- Create: `internal/chaos/duplicate.go`
- Create: `internal/chaos/corrupt.go`
- Test: `internal/chaos/chaos_test.go`

**Interfaces:**
- Consumes: `preset.Event`, `config.ChaosConfig`.
- Produces:
  - `const DefaultDupBufferSize = 1024`
  - `type StatsDelta struct { Duplicates, Late, Nulls, Malformed int64 }`
  - `type Rule interface { Name() string; Apply(ev preset.Event, rng *rand.Rand, now time.Time) ([]preset.Event, StatsDelta) }`
  - `type Pipeline struct { ... }`
  - `func NewPipeline(rules ...Rule) *Pipeline`
  - `func (p *Pipeline) Apply(ev preset.Event, rng *rand.Rand, now time.Time) ([]preset.Event, StatsDelta)`
  - `func NewDuplicateRule(rate float64, bufferSize int) *DuplicateRule`
  - `func NewNullRule(rate float64, targetFields []string) *NullRule`
  - `func NewFromConfig(cfg config.ChaosConfig, criticalFields []string) *Pipeline`

- [ ] **Step 1: Write failing tests in `internal/chaos/chaos_test.go`**

- `TestDuplicateRule_StatisticalRate100k`: feed 100,000 events with `NewDuplicateRule(0.05, DefaultDupBufferSize)` and `rand.New(rand.NewPCG(42, 0))`; assert observed duplicate rate `float64(totalDups) / 100000` is in `[0.045, 0.055]`, every emitted duplicate matches an earlier `EventID`, and mutating a duplicate's `Fields` does not mutate the original.
- `TestDuplicateRule_RingBufferBounded`: feed 2,000 events with `bufferSize = 8`; verify internal buffer length never exceeds 8.
- `TestNullRule_StatisticalRateAndIsolation`: feed 100,000 events with `NewNullRule(0.05, []string{"temperature_c", "humidity_pct"})`; assert observed null rate is in `[0.045, 0.055]` and only targeted fields are set to `nil`.
- `TestPipeline_EmptyAndChained`: empty pipeline returns `[ev]` and zero `StatsDelta`; chained `Duplicate` + `Null` accumulates both deltas.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/chaos -v`
Expected: FAIL with missing package `internal/chaos`.

- [ ] **Step 3: Implement `pipeline.go`, `duplicate.go`, and `corrupt.go`**

- `pipeline.go`: `Pipeline` runs each `Rule` in sequence over the current slice of events, accumulating `StatsDelta`. `NewFromConfig` registers `NewDuplicateRule(cfg.DuplicateRate, DefaultDupBufferSize)` when `DuplicateRate > 0` and `NewNullRule(cfg.NullRate, criticalFields)` when `NullRate > 0`.
- `duplicate.go`: fixed-size ring buffer (`[]preset.Event` with `pos` and `full` or `len(buf) == cap`); on `Apply`, if `len(r.buf) > 0 && rng.Float64() < r.rate`, emit `[ev, r.buf[rng.IntN(len(r.buf))].Clone()]` with `StatsDelta{Duplicates: 1}`; then store `ev.Clone()` in ring buffer overwriting oldest when full.
- `corrupt.go`: `NullRule` checks `rng.Float64() < r.rate`, picks one field from `targetFields` (or sorted keys of `ev.Fields` if empty), clones `ev`, sets that field to `nil`, and returns `StatsDelta{Nulls: 1}`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./internal/chaos -v && go vet ./internal/chaos`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/chaos/pipeline.go internal/chaos/duplicate.go internal/chaos/corrupt.go internal/chaos/chaos_test.go
git commit -m "feat: implement chaos pipeline with duplicate ring buffer and null injection"
```

---

### Task 5: [Phase 1] Local File Sinks (NDJSON and CSV with Gzip/Zstd)

**Files:**
- Modify: `go.mod`, `go.sum` (add `github.com/klauspost/compress`)
- Create: `internal/sink/file/compress.go`
- Create: `internal/sink/file/ndjson.go`
- Create: `internal/sink/file/csv.go`
- Test: `internal/sink/file/file_test.go`

**Interfaces:**
- Consumes: `preset.Event`, `sink.Sink`, `sink.ByteCounter`, `encoding/json/v2`, `compress/gzip`, `github.com/klauspost/compress/zstd`.
- Produces:
  - `func NewNDJSONSink(path string, compression string) (*NDJSONSink, error)`
  - `func NewCSVSink(path string, columns []string, compression string) (*CSVSink, error)`
  - Both implement `sink.Sink` (`Write`, `Flush`, `Close`) and `sink.ByteCounter` (`BytesWritten() int64`).

- [ ] **Step 1: Install `github.com/klauspost/compress`**

Run: `go get github.com/klauspost/compress@latest`
Expected: exits 0 and adds `github.com/klauspost/compress` to `go.mod`.

- [ ] **Step 2: Write failing tests in `internal/sink/file/file_test.go`**

- `TestNDJSONSink_DeterministicAndRoundtrip`: writes 2 events, flushes, closes, verifies `BytesWritten() > 0`, reads lines back via `encoding/json/v2` and asserts identical key order across runs.
- `TestNDJSONSink_CompressionGzipAndZstd`: writes 50 events with `"gzip"` and `"zstd"`, decompresses with stdlib `compress/gzip` and `klauspost/compress/zstd`, asserts 50 lines.
- `TestNDJSONSink_RawMalformedPassthrough`: writes an event with `RawPayload: []byte("{broken")`, asserts output line is verbatim `"{broken\n"`.
- `TestCSVSink_ColumnsNullsAndCompression`: writes header + 2 events (one with a `nil` field), verifies `""` for nil and `RFC3339Nano` for timestamps, plus gzip/zstd variants.
- `TestFileSinks_CreateMissingParentDirs`: writes to `filepath.Join(t.TempDir(), "nested", "dir", "iot.ndjson")` and `iot.csv`; asserts both succeed without prior `MkdirAll` (Review Focus #2).
- `TestFileSinks_FlushAndCloseErrorPropagation`: writing after `Close()` returns a non-nil error.

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./internal/sink/file -v`
Expected: FAIL with missing package `internal/sink/file`.

- [ ] **Step 4: Implement `compress.go`, `ndjson.go`, and `csv.go`**

- `compress.go`: `countingWriter` wrapping `*os.File` with `atomic.Int64`; `openCompressedWriter(path, compression string)` calls `os.MkdirAll(filepath.Dir(path), 0o755)`, creates file, wraps in `none` (passthrough) / `gzip.NewWriter` / `zstd.NewWriter`, then `bufio.NewWriterSize(..., 64*1024)`. Closing flushes `bufio.Writer`, closes compressor, then closes file, returning the first error (`errors.Join` or first non-nil).
- `ndjson.go`: if `len(ev.RawPayload) > 0`, write raw payload + `\n`; else `json.MarshalWrite(s.bw, ev.FlatMap(), json.Deterministic(true))` + `\n`.
- `csv.go`: writes `columns` header on creation; for each event, if `len(ev.RawPayload) > 0`, flushes `csv.Writer` and writes raw payload + `\n`; else formats each column (`nil` -> `""`, `time.Time` -> `Format(time.RFC3339Nano)`, `fmt.Sprint` otherwise).

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test -race ./internal/sink/file -v && go vet ./internal/sink/file`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum internal/sink/file/compress.go internal/sink/file/ndjson.go internal/sink/file/csv.go internal/sink/file/file_test.go
git commit -m "feat: add buffered NDJSON and CSV file sinks with gzip and zstd compression"
```

---

### Task 6: [Phase 1] Block-Partitioned Batch Engine

**Files:**
- Create: `internal/engine/runner.go`
- Test: `internal/engine/engine_test.go`

**Interfaces:**
- Consumes: `config.Config`, `preset.Generator`, `preset.Event`, `chaos.Pipeline`, `sink.Sink`, `sink.ByteCounter`, `engine.NewBlockRNG`, `engine.Metrics`.
- Produces:
  - `const DefaultBlockSize = 10_000`
  - `type GeneratorFactory func(id uint64) preset.Generator`
  - `type ChaosFactory func(id uint64) *chaos.Pipeline`
  - `type BatchRunner struct { ... }`
  - `func NewBatchRunner(cfg config.Config, genFactory GeneratorFactory, chaosFactory ChaosFactory, out sink.Sink, metrics *Metrics) *BatchRunner`
  - `func (r *BatchRunner) Run(ctx context.Context) error`

- [ ] **Step 1: Write failing tests in `internal/engine/engine_test.go`**

- `TestBatchRunner_DeterminismWorkers1Vs4`: run 25,000 IoT events with `Seed: 42`, `DuplicateRate: 0.03`, `NullRate: 0.01`, once with `Workers: 1` and once with `Workers: 4`; collect into in-memory sink, compute SHA-256 of raw order AND SHA-256 after sorting by `(BlockID, Seq)` using `json.Deterministic(true)`; assert both hashes match identically.
- `TestBatchRunner_EdgeRowCounts`: test `Rows: 1` and `Rows: 10_001` with `Workers: 1` vs `Workers: 8` (more workers than blocks); assert exact generated counts and identical SHA-256 (Review Focus #3).
- `TestBatchRunner_CancellationAndSinkError`: (a) cancel `ctx` mid-run and verify `Run` returns `context.Canceled`, invokes `Flush()` and `Close()`, and exits promptly; (b) failing sink returns the sink's error and still invokes `Flush()` and `Close()` (Review Focus #4).
- `TestCoreDecoupling_NoUIOrCLIImports`: run `go list -f '{{join .Imports "\n"}}' ../../internal/engine/... ../../internal/preset/... ../../internal/chaos/... ../../internal/sink/...` and assert no import begins with `github.com/sian-io/datagen/internal/tui`, `github.com/sian-io/datagen/internal/cli`, `github.com/spf13/cobra`, or `charm.land/`.
- `TestBatchRunner_Throughput100kUnder2s`: run 100,000 IoT events into `file.NewNDJSONSink` in `t.TempDir()`, assert elapsed `< 2s`.
- `BenchmarkBatchRunnerIoT100k`: benchmark 100,000 IoT events into a discard sink with `b.ReportAllocs()`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/engine -v`
Expected: FAIL with undefined `NewBatchRunner`, `DefaultBlockSize`.

- [ ] **Step 3: Implement `internal/engine/runner.go`**

- Compute `blockSize = DefaultBlockSize`, `numBlocks = (cfg.Rows + blockSize - 1) / blockSize`, and `workers = min(max(cfg.Workers, 1), int(numBlocks))`.
- Dispatch `blockID`s `0..numBlocks-1` over a job channel to `workers` goroutines.
- Each worker creates `rng := NewBlockRNG(cfg.Seed, blockID)`, `gen := r.genFactory(blockID)`, and `pipe := r.chaosFactory(blockID)`, iterates `local := 0..count-1` with `globalIdx = blockID*blockSize + local` and `now = cfg.StartTime.Add(time.Duration(globalIdx) * time.Second)`, runs `pipe.Apply(ev, rng, now)`, and sends `blockResult{blockID, events, delta}` to a results channel.
- A writer loop buffers out-of-order `blockResult`s in a `map[uint64]blockResult` and drains strictly in order `nextBlock = 0, 1, ...`, calling `out.Write(ev)` and updating `metrics` (`AddEvents`, `AddDuplicates`, `AddLate`, `AddNulls`, `AddMalformed`, and `SetBytes(bc.BytesWritten())` if `out` implements `sink.ByteCounter`).
- Always call `out.Flush()` and `out.Close()` before returning; preserve the first non-nil error.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./internal/engine -v && go vet ./internal/engine`
Expected: PASS (all determinism, edge count, cancellation, decoupling, and `< 2s` throughput tests green).

- [ ] **Step 5: Commit**

```bash
git add internal/engine/runner.go internal/engine/engine_test.go
git commit -m "feat: implement deterministic block-partitioned batch engine"
```

---

### Task 7: [Phase 1] Headless CLI (`datagen run`) & Phase 1 Gate

**Files:**
- Modify: `go.mod`, `go.sum` (add `github.com/spf13/cobra`)
- Create: `internal/cli/root.go`
- Create: `internal/cli/run.go`
- Create: `internal/cli/root_test.go`
- Create: `cmd/datagen/main.go`

**Interfaces:**
- Consumes: `config.Config`, `preset/iot`, `chaos.NewFromConfig`, `sink/file`, `engine.BatchRunner`, `engine.Metrics`.
- Produces:
  - `func cli.NewRootCmd() *cobra.Command`
  - `func cli.Execute() error`
  - `func cli.RunJob(ctx context.Context, cfg config.Config, metrics *engine.Metrics) error`

- [ ] **Step 1: Install `github.com/spf13/cobra`**

Run: `go get github.com/spf13/cobra@latest`
Expected: exits 0 and adds `github.com/spf13/cobra` to `go.mod`.

- [ ] **Step 2: Write failing tests in `internal/cli/root_test.go`**

- `TestRunCmd_FlagParsingAndSeedZero`: executes `NewRootCmd()` with `run --mode batch --preset iot --rows 10 --format ndjson --output <tmp> --seed 0`; asserts exit nil and file contains 10 deterministic lines matching a second run with `--seed 0`.
- `TestRunCmd_Phase1EndToEnd100kUnder2s`: executes `run --mode batch --preset iot --rows 100000 --format ndjson --output <tmp>/iot.ndjson --seed 42`; asserts exit nil, elapsed `< 2s`, 100,000 valid JSON lines, and identical SHA-256 on repeat run.

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./internal/cli -v`
Expected: FAIL with missing package `internal/cli`.

- [ ] **Step 4: Implement `internal/cli/root.go`, `internal/cli/run.go`, and `cmd/datagen/main.go`**

- `root.go`: defines `NewRootCmd()` (`Use: "datagen"`) with `run` subcommand exposing Phase 1 flags: `--mode`, `--preset`, `--rows`, `--format`, `--compression`, `--output`, `--seed`, `--workers`, `--start-time`, `--iot-devices`, `--chaos-dup-rate`, `--chaos-null-rate`. Uses `cmd.Flags().Changed("seed")` to set `cfg.SeedSet = true` and `cmd.Flags().Changed("start-time")` to set `cfg.StartTimeSet = true`. Bare `datagen` prints help text until Task 11 wires the TUI.
- `run.go`: `RunJob(ctx, cfg, metrics)` calls `cfg.ResolveDefaults()` and `cfg.Validate()`, builds `genFactory` (`iot`), `chaosFactory` (`chaos.NewFromConfig`), opens file sink (`ndjson` or `csv`), and executes `engine.NewBatchRunner(...).Run(ctx)`.
- `cmd/datagen/main.go`: calls `cli.Execute()`, printing errors to `os.Stderr` and exiting `1`.

- [ ] **Step 5: Run Phase 1 Verification Gate**

Run: `go vet ./... && go test -race ./... && make build && ./bin/datagen run --mode batch --preset iot --rows 100000 --format ndjson --output ./tmp/iot.ndjson --seed 42 && wc -l ./tmp/iot.ndjson && rm -rf ./tmp`
Expected: vet clean, all tests pass, binary builds with `CGO_ENABLED=0`, 100,000 lines written in `< 2s`.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum internal/cli/root.go internal/cli/run.go internal/cli/root_test.go cmd/datagen/main.go
git commit -m "feat: add Cobra CLI for Phase 1 batch MVP"
```

---

### Task 8: [Phase 2] E-commerce Preset & Advanced Chaos (Late + Malformed)

**Files:**
- Create: `internal/preset/ecommerce/ecommerce.go`
- Create: `internal/preset/ecommerce/ecommerce_test.go`
- Create: `internal/chaos/late.go`
- Modify: `internal/chaos/corrupt.go`
- Modify: `internal/chaos/pipeline.go`
- Modify: `internal/chaos/chaos_test.go`
- Modify: `internal/cli/root.go`
- Modify: `internal/cli/run.go`

**Interfaces:**
- Consumes: `preset.Event`, `preset.Generator`, `preset.FormatUUID`, `chaos.Rule`, `config.ChaosConfig`.
- Produces:
  - `func ecommerce.New(userCount, productCount int, seed uint64) *Generator` (implements `preset.Generator`).
  - Columns: `[]string{"event_id", "event_type", "event_time", "ingested_at", "user_id", "session_id", "order_id", "product_id", "category", "quantity", "unit_price", "total_amount"}`.
  - CriticalFields: `[]string{"user_id", "product_id", "total_amount"}`.
  - `func chaos.NewLateRule(rate float64, maxDelay time.Duration) *LateRule`
  - `func chaos.NewMalformedRule(rate float64) *MalformedRule`
  - `chaos.NewFromConfig` updated to chain `Late` -> `Duplicate` -> `Null` -> `Malformed`.

- [ ] **Step 1: Write failing tests for `ecommerce`, `LateRule`, and `MalformedRule`**

In `internal/preset/ecommerce/ecommerce_test.go`:
- `TestEcommerceGenerator_FunnelAndReferentialConsistency`: generate 5,000 events; verify every session progresses strictly within `page_view` -> `add_to_cart` -> `checkout_started` -> `purchase_completed`, keeps constant `user_id`/`session_id`/`product_id`, sets `order_id` starting at `checkout_started` and preserves it on `purchase_completed`, and satisfies `total_amount == math.Round(float64(quantity)*unit_price*100)/100`.
- `TestEcommerceGenerator_ZipfSkew`: generate 20,000 events over 200 products; verify top 20% of products account for noticeably more than 20% of selections (`> 45%`).
- `TestEcommerceGenerator_Deterministic`: two identical generators with same `seed` and `engine.NewBlockRNG` emit identical sequences.

In `internal/chaos/chaos_test.go`:
- `TestLateRule_DelaysEventTimePreservesIngestedAt`: 10,000 events with `rate = 0.2`, `maxDelay = 45 * time.Minute`; assert every late event has `IngestedAt.Sub(EventTime)` in `[1ms, 45m]`, `IngestedAt` unchanged, and observed rate in `[0.18, 0.22]`.
- `TestMalformedRule_TruncatedAndIncompatibleTypes`: 1,000 events with `rate = 0.5`; verify `ev.Malformed == true` on affected events, and both truncated JSON `RawPayload` (`!json.Valid`) and incompatible `"CORRUPT_TYPE"` field values appear.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/preset/ecommerce ./internal/chaos -v`
Expected: FAIL with missing package `ecommerce` and undefined `NewLateRule`/`NewMalformedRule`.

- [ ] **Step 3: Implement `ecommerce.go`, `late.go`, `MalformedRule`, and CLI wiring**

- `internal/preset/ecommerce/ecommerce.go`: build deterministic `users` (`user-00001`..) and `products` (`prod-0001`.. with deterministic `category` and `unit_price`) from `rand.New(rand.NewPCG(seed, 0xEC0))`. Maintain active session state machine progressing `page_view` -> `add_to_cart` (p=0.55) -> `checkout_started` (p=0.45) -> `purchase_completed` (p=0.70); select product for each new session using `rand.NewZipf(rng, 1.2, 1.0, uint64(len(g.products)-1))`.
- `internal/chaos/late.go`: if `rng.Float64() < r.rate && r.maxDelay > 0`, pick delay in `[1ms, maxDelay]`, subtract from `ev.EventTime`, leave `ev.IngestedAt` unchanged, return `StatsDelta{Late: 1}`.
- `internal/chaos/corrupt.go`: add `MalformedRule` alternating deterministically (via counter or `rng.IntN(2)`) between truncating a marshaled `ev.FlatMap()` JSON line into `ev.RawPayload` and replacing a numeric field with `"CORRUPT_TYPE"`; set `ev.Malformed = true`, return `StatsDelta{Malformed: 1}`.
- `internal/chaos/pipeline.go`: wire `Late` -> `Duplicate` -> `Null` -> `Malformed` in `NewFromConfig`.
- `internal/cli/root.go` & `internal/cli/run.go`: wire `ecommerce` preset factory and flags `--ecommerce-users`, `--ecommerce-products`, `--chaos-late-rate`, `--chaos-late-max-delay`, `--chaos-malformed-rate`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./internal/preset/ecommerce ./internal/chaos ./internal/cli -v && go vet ./...`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/preset/ecommerce/ecommerce.go internal/preset/ecommerce/ecommerce_test.go internal/chaos/late.go internal/chaos/corrupt.go internal/chaos/pipeline.go internal/chaos/chaos_test.go internal/cli/root.go internal/cli/run.go
git commit -m "feat: add ecommerce preset with Zipf catalog and late/malformed chaos rules"
```

---

### Task 9: [Phase 2] Typed Parquet Sink

**Files:**
- Modify: `go.mod`, `go.sum` (add `github.com/parquet-go/parquet-go`)
- Modify: `internal/preset/preset.go`
- Create: `internal/sink/file/parquet.go`
- Test: `internal/sink/file/parquet_test.go`
- Modify: `internal/cli/run.go`

**Interfaces:**
- Consumes: `preset.Event`, `sink.Sink`, `sink.ByteCounter`, `github.com/parquet-go/parquet-go`.
- Produces:
  - `type preset.IoTRecord struct { EventID string `parquet:"event_id"`; DeviceID *string `parquet:"device_id,optional"`; SensorType string `parquet:"sensor_type"`; EventTime string `parquet:"event_time"`; IngestedAt string `parquet:"ingested_at"`; TemperatureC *float64 `parquet:"temperature_c,optional"`; HumidityPct *float64 `parquet:"humidity_pct,optional"`; VibrationMmS *float64 `parquet:"vibration_mm_s,optional"`; BatteryPct float64 `parquet:"battery_pct"` }`
  - `type preset.EcommerceRecord struct { EventID, EventType, EventTime, IngestedAt string; UserID *string; SessionID string; OrderID *string; ProductID *string; Category string; Quantity int32; UnitPrice float64; TotalAmount *float64 }` (all with matching `parquet:"..."` tags and `,optional` on pointer fields)
  - `func preset.EventToIoTRecord(ev Event) IoTRecord`
  - `func preset.EventToEcommerceRecord(ev Event) EcommerceRecord`
  - `func file.NewParquetSink(path, presetName, compression string) (*ParquetSink, error)` (implements `sink.Sink` and `sink.ByteCounter`).

- [ ] **Step 1: Install `github.com/parquet-go/parquet-go`**

Run: `go get github.com/parquet-go/parquet-go@latest`
Expected: exits 0 and adds `github.com/parquet-go/parquet-go` to `go.mod`.

- [ ] **Step 2: Write failing tests in `internal/sink/file/parquet_test.go`**

- `TestParquetSink_IoTRoundtripSnappyAndZstd`: write 100 IoT events (including one with `temperature_c: nil`) using `"snappy"` and `"zstd"`; read back via `parquet.ReadFile[preset.IoTRecord](path)`; assert 100 rows, matching values, and `row.TemperatureC == nil` for the null row.
- `TestParquetSink_EcommerceRoundtripWithNulls`: write 100 E-commerce events (including `order_id: nil` and `total_amount: nil`); read back via `parquet.ReadFile[preset.EcommerceRecord](path)`; assert exact row count and nil pointers preserved.
- `TestParquetSink_MalformedTypeSafeNoPanic`: convert an event where `temperature_c` is `"CORRUPT_TYPE"` via `EventToIoTRecord`; assert no panic and `TemperatureC == nil`.

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./internal/sink/file -run Parquet -v`
Expected: FAIL with undefined `IoTRecord`, `EcommerceRecord`, `NewParquetSink`.

- [ ] **Step 4: Implement Parquet records, converters, `parquet.go`, and CLI wiring**

- Add `IoTRecord`, `EcommerceRecord`, `EventToIoTRecord`, `EventToEcommerceRecord` to `internal/preset/preset.go` using safe comma-ok type assertions (`string`, `float64`, `int`, `int32`, `int64`) so mismatched types return `nil`/zero without panicking.
- Implement `internal/sink/file/parquet.go`: auto-create parent dir via `os.MkdirAll`, wrap file in `countingWriter`, select codec (`&parquet.Snappy`, `&parquet.Zstd`, or `&parquet.Uncompressed`), instantiate `parquet.NewGenericWriter[preset.IoTRecord]` or `[preset.EcommerceRecord]`, batch rows (e.g., 1,024 per `Write` call), flush/close cleanly on `Flush()`/`Close()`.
- Wire `format == "parquet"` in `internal/cli/run.go`.

- [ ] **Step 5: Run tests to verify they pass**

Run: `CGO_ENABLED=0 go test -race ./internal/sink/file ./internal/preset -v && go vet ./...`
Expected: PASS with `CGO_ENABLED=0`.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum internal/preset/preset.go internal/sink/file/parquet.go internal/sink/file/parquet_test.go internal/cli/run.go
git commit -m "feat: add pure-Go typed Parquet sink for IoT and E-commerce presets"
```

---

### Task 10: [Phase 2] YAML Configuration Loader & CLI Flag Precedence

**Files:**
- Modify: `go.mod`, `go.sum` (add `gopkg.in/yaml.v3`)
- Create: `internal/config/yaml.go`
- Test: `internal/config/yaml_test.go`
- Modify: `internal/cli/root.go`
- Modify: `internal/cli/root_test.go`

**Interfaces:**
- Consumes: `config.Config`, `config.DefaultConfig`, `gopkg.in/yaml.v3`.
- Produces: `func config.LoadYAML(path string) (config.Config, error)`.

- [ ] **Step 1: Install `gopkg.in/yaml.v3`**

Run: `go get gopkg.in/yaml.v3@latest`
Expected: exits 0 and adds `gopkg.in/yaml.v3` to `go.mod`.

- [ ] **Step 2: Write failing tests in `internal/config/yaml_test.go` and `internal/cli/root_test.go`**

In `internal/config/yaml_test.go`:
- `TestLoadYAML_ReadmeExample`: parse the exact YAML snippet from `README.md` (`mode: batch`, `preset: ecommerce`, `rows: 500000`, `seed: 42`, `workers: 8`, `output: {format: parquet, compression: snappy, target: ./data/ecommerce_raw.parquet}`, `chaos: {duplicate_rate: 0.02, late_rate: 0.05, late_max_delay: 30m, null_rate: 0.01}`); assert every field matches.
- `TestLoadYAML_RejectsUnknownFields`: YAML containing `unknown_key: true` returns a non-nil error.
- `TestLoadYAML_ExplicitSeedZero`: YAML containing `seed: 0` sets `cfg.Seed == 0` and `cfg.SeedSet == true`.

In `internal/cli/root_test.go`:
- `TestRunCmd_YAMLWithCLIZeroOverride`: YAML sets `chaos.duplicate_rate: 0.25` and `seed: 99`; invoke `datagen run --config <yaml> --chaos-dup-rate 0 --seed 0 --output <tmp>`; assert output has 0 duplicates and matches a direct `--seed 0` run (Review Focus #1).
- `TestRunCmd_ConfigEndToEnd`: YAML configures `ecommerce` + `parquet` + `snappy`; run `datagen run --config <yaml>`; verify output `.parquet` reads cleanly via `parquet.ReadFile[preset.EcommerceRecord]`.

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./internal/config ./internal/cli -v`
Expected: FAIL with undefined `LoadYAML` and unknown flag `--config`.

- [ ] **Step 4: Implement `internal/config/yaml.go` and `--config` merging in `internal/cli/root.go`**

- `yaml.go`: define pointer-field DTO structs (`yamlConfig`, `yamlOutput`, `yamlChaos`), decode via `yaml.NewDecoder` with `dec.KnownFields(true)`, overlay non-nil fields onto `DefaultConfig()`, parse durations (`time.ParseDuration`) and RFC3339 `start_time`, set `SeedSet = true` when `dto.Seed != nil`, set `StartTimeSet = true` when `dto.StartTime != nil`.
- `root.go`: add `--config` flag to `datagen run`. When non-empty, load `cfg, err = config.LoadYAML(cfgPath)`; then apply only CLI flags for which `cmd.Flags().Changed(name)` is true so explicit zero values (`0`, `0.0`, `""`) override YAML values.

- [ ] **Step 5: Run tests to verify they pass**

Run: `go test -race ./internal/config ./internal/cli -v && go vet ./...`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum internal/config/yaml.go internal/config/yaml_test.go internal/cli/root.go internal/cli/root_test.go
git commit -m "feat: add YAML config loader with strict schema and CLI flag override precedence"
```

---

### Task 11: [Phase 2] Charm v2 Interactive TUI & Phase 2 Gate

**Files:**
- Modify: `go.mod`, `go.sum` (add `charm.land/huh/v2`, `charm.land/bubbletea/v2`, `charm.land/lipgloss/v2`)
- Create: `internal/tui/cli_export.go`
- Create: `internal/tui/wizard.go`
- Create: `internal/tui/dashboard.go`
- Test: `internal/tui/tui_test.go`
- Modify: `internal/cli/root.go`
- Modify: `internal/cli/root_test.go`

**Interfaces:**
- Consumes: `config.Config`, `engine.Metrics`, `engine.MetricsSnapshot`, `charm.land/huh/v2`, `charm.land/bubbletea/v2`, `charm.land/lipgloss/v2`.
- Produces:
  - `type tui.StreamControl interface { TogglePause() bool; IsPaused() bool; TriggerSpike(dur time.Duration); InSpike() bool }`
  - `type tui.RunFunc func(ctx context.Context, cfg config.Config, metrics *engine.Metrics, setCtrl func(StreamControl)) error`
  - `func tui.ExportCLI(cfg config.Config) string`
  - `func tui.NewWizardForm(cfg *config.Config) *huh.Form`
  - `type tui.DashboardModel struct { ... }` (implements Bubble Tea v2 `tea.Model`: `Init() tea.Cmd`, `Update(tea.Msg) (tea.Model, tea.Cmd)`, `View() tea.View`)
  - `func tui.NewDashboardModel(cfg config.Config, metrics *engine.Metrics, cancel context.CancelFunc) DashboardModel`
  - `func tui.RunInteractive(ctx context.Context, runFn RunFunc, out io.Writer) error`

- [ ] **Step 1: Install Charm v2 dependencies**

Run: `go get charm.land/huh/v2@latest charm.land/bubbletea/v2@latest charm.land/lipgloss/v2@latest`
Expected: exits 0 and adds the three `charm.land/*/v2` modules to `go.mod`.

- [ ] **Step 2: Write failing tests in `internal/tui/tui_test.go` and `internal/cli/root_test.go`**

In `internal/tui/tui_test.go`:
- `TestExportCLI_RoundtripAndShellQuoting`: builds a config with `Target: "./my data/iot readings.parquet"`, `Seed: 42`, `DuplicateRate: 0.02`, `NullRate: 0.01`, `LateRate: 0.05`, `LateMaxDelay: 45 * time.Minute`; asserts `ExportCLI(cfg)` single-quotes the path with spaces and always includes `--seed 42` (Review Focus #5).
- `TestDashboardModel_TickCompleteAndCancel`: sends a tick message and checks rendered `View().Content` contains event count and `events/s`; sends `tea.KeyPressMsg` for `"q"` and asserts `cancel` was invoked and `tea.Quit` command returned.
- `TestCoreDecoupling_NoCharmImports`: verifies `internal/engine`, `internal/preset`, `internal/chaos`, `internal/sink` do not import `charm.land/*`.

In `internal/cli/root_test.go`:
- `TestRootCmd_NonTTYReturnsClearError`: runs bare `NewRootCmd()` with non-TTY stdin and asserts returned error mentions `datagen run` (Review Focus #5).

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./internal/tui ./internal/cli -v`
Expected: FAIL with missing package `internal/tui`.

- [ ] **Step 4: Implement `cli_export.go`, `wizard.go`, `dashboard.go`, and wire bare `datagen` in `internal/cli/root.go`**

- `cli_export.go`: builds `datagen run` command flags deterministically from `cfg`, always emitting `--seed`, using single-quote shell escaping when a value contains whitespace or shell metacharacters.
- `wizard.go`: `huh.NewForm` grouped for mode/preset, volume/rate/duration/seed, chaos rates/delays, and output format/compression/target.
- `dashboard.go`: Bubble Tea v2 model (`View() tea.View` via `tea.NewView(...)`, `tea.KeyPressMsg`), polling `metrics.Snapshot(time.Now())` on a 100ms tick, displaying progress bar/count, `events/s`, `MB/s`, and chaos counters (`duplicates`, `late`, `nulls`, `malformed`). `q` / `ctrl+c` cancels context; reserves `SetStreamControl(StreamControl)` and `p`/`s` keybinding hooks for Task 12.
- `internal/cli/root.go`: when bare `datagen` runs, check `os.Stdin.Stat()` mode for `os.ModeCharDevice`; if non-TTY return error `"interactive TUI requires a TTY; use 'datagen run' for headless mode"`; otherwise invoke `tui.RunInteractive` and print `ExportCLI(cfg)` on completion.

- [ ] **Step 5: Run Phase 2 Verification Gate**

Run: `go vet ./... && go test -race ./... && CGO_ENABLED=0 go build ./cmd/datagen`
Expected: vet clean, all tests pass, static binary builds with zero errors.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum internal/tui/cli_export.go internal/tui/wizard.go internal/tui/dashboard.go internal/tui/tui_test.go internal/cli/root.go internal/cli/root_test.go
git commit -m "feat: add Charm v2 interactive wizard, live dashboard, and CLI export"
```

---

### Task 12: [Phase 3] Streaming Engine, Token Bucket, Spike Controller, and TUI Controls

**Files:**
- Create: `internal/engine/stream.go`
- Test: `internal/engine/stream_test.go`
- Modify: `internal/tui/dashboard.go`
- Modify: `internal/tui/tui_test.go`
- Modify: `internal/cli/root.go`
- Modify: `internal/cli/run.go`

**Interfaces:**
- Consumes: `config.Config`, `preset.Generator`, `chaos.Pipeline`, `sink.Sink`, `sink.ByteCounter`, `engine.NewWorkerRNG`, `engine.Metrics`.
- Produces:
  - `type engine.StreamController interface { TogglePause() bool; IsPaused() bool; TriggerSpike(dur time.Duration); InSpike() bool }` (matches `tui.StreamControl` structurally).
  - `type engine.StreamRunner struct { ... }` (implements `StreamController`).
  - `func engine.NewStreamRunner(cfg config.Config, genFactory GeneratorFactory, chaosFactory ChaosFactory, out sink.Sink, metrics *Metrics) *StreamRunner`
  - `func (s *StreamRunner) Run(ctx context.Context) error`

- [ ] **Step 1: Write failing tests in `internal/engine/stream_test.go` and `internal/tui/tui_test.go`**

In `internal/engine/stream_test.go`:
- `TestStreamRunner_RateAccuracyWithin5Percent`: `Rate: 500`, `Duration: 1 * time.Second`; assert emitted event count (excluding duplicates) is in `[475, 525]`.
- `TestStreamRunner_ScheduledAndManualSpike`: `Rate: 100`, `SpikeEvery: 300ms`, `SpikeMult: 4`, `SpikeDur: 150ms` emits significantly more events than baseline; calling `TriggerSpike(150ms)` sets `InSpike() == true` and raises emission rate.
- `TestStreamRunner_PauseAndResume`: `TogglePause()` pauses emission (`IsPaused() == true`, event count stops increasing); second `TogglePause()` resumes.
- `TestStreamRunner_GracefulShutdownFlushesSink`: cancel `ctx` mid-stream; assert `Run` returns cleanly, `Flush()` and `Close()` were both called exactly once (Review Focus #4).

In `internal/tui/tui_test.go`:
- `TestDashboardModel_StreamKeybindingsPAndS`: attach fake `StreamControl`; send `tea.KeyPressMsg` for `"p"` and `"s"`, assert `TogglePause()` and `TriggerSpike(...)` were invoked.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/engine ./internal/tui -v`
Expected: FAIL with undefined `NewStreamRunner`, `StreamController`.

- [ ] **Step 3: Implement `internal/engine/stream.go`, update `dashboard.go` and CLI**

- `stream.go`: pure-Go token bucket pacing at `cfg.Rate` events/s, multiplying effective rate by `cfg.Chaos.SpikeMult` (default `3.0` for manual spikes if `<= 1`) during scheduled `[k*SpikeEvery, k*SpikeEvery+SpikeDur)` windows or until `manualSpikeUntil`. Use `atomic.Bool` for paused state and `atomic.Int64` (UnixNano) for `manualSpikeUntil`. Each worker gets `NewWorkerRNG(cfg.Seed, workerID)`, serializes writes through a mutex or single writer channel, and exits cleanly when `ctx.Done()` or `Duration` expires, always calling `out.Flush()` and `out.Close()`.
- `dashboard.go`: wire `p` (toggle pause) and `s` (trigger spike, default 10s or `cfg.Chaos.SpikeDur`) when `StreamControl != nil`, displaying `[PAUSED]` / `[SPIKE]` status badges.
- `cli/root.go` & `cli/run.go`: expose `--rate`, `--duration`, `--chaos-spike-every`, `--chaos-spike-mult`, `--chaos-spike-dur`, wrap root run context with `signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)`, and dispatch `StreamRunner` when `cfg.Mode == "stream"`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./internal/engine ./internal/tui ./internal/cli -v && go vet ./...`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/engine/stream.go internal/engine/stream_test.go internal/tui/dashboard.go internal/tui/tui_test.go internal/cli/root.go internal/cli/run.go
git commit -m "feat: add streaming engine with token bucket, spike chaos, and TUI pause/spike controls"
```

---

### Task 13: [Phase 3] Stdout and HTTP Micro-Batch Sinks

**Files:**
- Create: `internal/sink/stdout/stdout.go`
- Test: `internal/sink/stdout/stdout_test.go`
- Create: `internal/sink/http/http.go`
- Test: `internal/sink/http/http_test.go`
- Modify: `internal/cli/root.go`
- Modify: `internal/cli/run.go`

**Interfaces:**
- Consumes: `preset.Event`, `sink.Sink`, `sink.ByteCounter`, `encoding/json/v2`, `net/http`.
- Produces:
  - `func stdout.New(w io.Writer) *StdoutSink` (defaults to `os.Stdout` when `w == nil`).
  - `type http.Options struct { URL string; BatchSize int; Timeout time.Duration; Headers map[string]string; Client *stdhttp.Client }`
  - `func http.New(opts Options) (*HTTPSink, error)`
  - Both implement `sink.Sink` and `sink.ByteCounter`.

- [ ] **Step 1: Write failing tests in `stdout_test.go` and `http_test.go`**

- `TestStdoutSink_DeterministicNDJSONAndMalformed`: writes normal and raw malformed events to `bytes.Buffer`; verifies valid deterministic NDJSON line, raw malformed line, and `BytesWritten()`.
- `TestHTTPSink_MicroBatchingHeadersAndPartialFlush`: against `httptest.NewServer`, writes 5 events with `BatchSize: 2` and custom header `X-Api-Key: secret`; verifies 2 automatic POSTs of 2 lines each, then `Flush()` sends the remaining 1 line with matching header.
- `TestHTTPSink_Non2xxAndTimeoutErrors`: verifies HTTP 500 returns a non-nil error and slow server triggers timeout error.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./internal/sink/stdout ./internal/sink/http -v`
Expected: FAIL with missing packages `stdout` and `http`.

- [ ] **Step 3: Implement `stdout.go`, `http.go`, and wire flags in `cli`**

- `stdout.go`: mutex-guarded `io.Writer` using `json.MarshalWrite(..., json.Deterministic(true))` + `\n` (or raw payload + `\n`), tracking bytes with `atomic.Int64`.
- `http.go`: buffers NDJSON lines up to `BatchSize`, POSTs `Content-Type: application/x-ndjson` with configured headers and `http.Client{Timeout: opts.Timeout}` (unless `opts.Client` supplied), returns error on non-2xx status; `Flush()` sends remaining buffered lines; `Close()` calls `Flush()`.
- `cli/root.go` & `cli/run.go`: wire `--sink`, `--http-url` (sets `Output.Target`), `--http-batch-size`, `--http-timeout`, `--http-header` (`key=value`, repeatable).

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test -race ./internal/sink/stdout ./internal/sink/http ./internal/cli -v && go vet ./...`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/sink/stdout/stdout.go internal/sink/stdout/stdout_test.go internal/sink/http/http.go internal/sink/http/http_test.go internal/cli/root.go internal/cli/run.go
git commit -m "feat: add stdout and micro-batched HTTP network sinks"
```

---

### Task 14: [Phase 3] S3/MinIO and Kafka (`franz-go`) Sinks

**Files:**
- Modify: `go.mod`, `go.sum` (add `github.com/aws/aws-sdk-go-v2/config`, `github.com/aws/aws-sdk-go-v2/service/s3`, `github.com/twmb/franz-go/pkg/kgo`)
- Create: `internal/sink/s3/s3.go`
- Test: `internal/sink/s3/s3_test.go`
- Test: `internal/sink/s3/s3_integration_test.go` (`//go:build integration`)
- Create: `internal/sink/kafka/kafka.go`
- Test: `internal/sink/kafka/kafka_test.go`
- Test: `internal/sink/kafka/kafka_integration_test.go` (`//go:build integration`)
- Modify: `internal/cli/root.go`
- Modify: `internal/cli/run.go`

**Interfaces:**
- Consumes: `preset.Event`, `sink.Sink`, `sink.ByteCounter`, `sink/file`, `github.com/aws/aws-sdk-go-v2/config`, `github.com/aws/aws-sdk-go-v2/service/s3`, `github.com/twmb/franz-go/pkg/kgo`.
- Produces:
  - `func s3.ParseS3URI(uri string) (bucket, key string, err error)`
  - `type s3.Options struct { URI, Endpoint, Region, Format, Compression, Preset string; Columns []string; AccessKey, SecretKey string }`
  - `func s3.New(ctx context.Context, opts Options) (*S3Sink, error)`
  - `type kafka.Options struct { Brokers []string; Topic, KeyField string }`
  - `func kafka.MarshalRecord(ev preset.Event, keyField string) (key, value []byte, err error)`
  - `func kafka.New(opts Options) (*KafkaSink, error)`

- [ ] **Step 1: Install AWS SDK v2 S3 and `franz-go`**

Run: `go get github.com/aws/aws-sdk-go-v2/config@latest github.com/aws/aws-sdk-go-v2/service/s3@latest github.com/twmb/franz-go/pkg/kgo@latest`
Expected: exits 0 and updates `go.mod` / `go.sum`.

- [ ] **Step 2: Write failing unit tests (`s3_test.go`, `kafka_test.go`) and integration tests (`s3_integration_test.go`, `kafka_integration_test.go`)**

- `TestParseS3URI`: valid `s3://raw-zone/iot/readings.parquet`, rejects missing bucket, empty key, or non-`s3://` scheme.
- `TestS3Sink_PathStyleParquetUploadToMockServer`: uses real `aws-sdk-go-v2` S3 client pointed at `httptest.Server`, writes 20 IoT events in `parquet`/`snappy`, closes sink, verifies HTTP `PUT` path equals `/raw-zone/iot/readings.parquet` (path-style) and uploaded body reads back 20 rows via `parquet.NewGenericReader[preset.IoTRecord]`.
- `TestKafkaMarshalRecord_PartitionKeysAndMalformed`: verifies `key` extraction for `event_id`, `device_id`, `user_id`, deterministic JSON value, and raw malformed passthrough.
- `TestS3Sink_IntegrationMinIOParquet` (`//go:build integration`): uploads Parquet to `http://localhost:9000` (MinIO) and downloads/reads it back.
- `TestKafkaSink_IntegrationRedpanda` (`//go:build integration`): produces 10 events to `localhost:9092` (Redpanda) and consumes them back verifying partition key and count.

- [ ] **Step 3: Run unit tests to verify they fail**

Run: `go test ./internal/sink/s3 ./internal/sink/kafka -v`
Expected: FAIL with missing packages `s3` and `kafka`.

- [ ] **Step 4: Implement `s3.go`, `kafka.go`, and wire CLI flags**

- `s3.go`: stages events into a temp file using `sink/file` (`NewNDJSONSink`, `NewCSVSink`, or `NewParquetSink`), then on `Flush()`/`Close()` closes staging sink, opens temp file, uploads via `s3Client.PutObject` using `o.BaseEndpoint` and `o.UsePathStyle = true` when `opts.Endpoint != ""`, and removes temp file via `defer os.Remove(...)`.
- `kafka.go`: creates `kgo.Client` with `kgo.SeedBrokers(opts.Brokers...)`, `kgo.DefaultProduceTopic(opts.Topic)`; `Write` calls `MarshalRecord` and `client.Produce`; `Flush` calls `client.Flush(context.Background())`; `Close` flushes and calls `client.Close()`.
- `cli/root.go` & `cli/run.go`: wire `--s3-endpoint`, `--s3-region`, `--kafka-brokers`, `--kafka-topic`, `--kafka-key` and corresponding sink constructors.

- [ ] **Step 5: Run unit tests and verify pure-Go build**

Run: `CGO_ENABLED=0 go test -race ./internal/sink/s3 ./internal/sink/kafka ./internal/cli -v && go vet ./...`
Expected: PASS with `CGO_ENABLED=0`.

- [ ] **Step 6: Commit**

```bash
git add go.mod go.sum internal/sink/s3/ internal/sink/kafka/ internal/cli/root.go internal/cli/run.go
git commit -m "feat: add S3/MinIO and franz-go Kafka sinks with unit and integration tests"
```

---

### Task 15: [Phase 3] Docker Packaging, Integration Compose Stack, and Phase 3 Gate

**Files:**
- Create: `Dockerfile`
- Create: `docker-compose.test.yml`
- Modify: `Makefile`

**Interfaces:**
- Consumes: `./cmd/datagen`, `go.mod`, `go.sum`, integration tests from Task 14.
- Produces: static container image definition (`Dockerfile`), local MinIO + Redpanda test stack (`docker-compose.test.yml`), and `make test-integration` target.

- [ ] **Step 1: Create `Dockerfile`, `docker-compose.test.yml`, and update `Makefile`**

- `Dockerfile`: multi-stage build from `golang:1.27-alpine` (`CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/datagen ./cmd/datagen`) into `gcr.io/distroless/static-debian12` with `COPY --from=builder /out/datagen /datagen` and `ENTRYPOINT ["/datagen"]`.
- `docker-compose.test.yml`:
  - `minio`: `minio/minio:latest`, command `server /data --console-address ":9001"`, ports `9000:9000` and `9001:9001`, env `MINIO_ROOT_USER=minioadmin` / `MINIO_ROOT_PASSWORD=minioadmin`, healthcheck against `/minio/health/live`.
  - `redpanda`: `redpandadata/redpanda:latest`, single-node dev-container mode exposing `9092:9092`, healthcheck via `rpk cluster health`.
- `Makefile`: add `test-integration` target running `go test -tags=integration -race ./internal/sink/s3 ./internal/sink/kafka`.

- [ ] **Step 2: Run Phase 3 Verification Gate**

Run:
```bash
CGO_ENABLED=0 go build -o ./bin/datagen ./cmd/datagen && \
go vet ./... && \
go test -race ./... && \
make bench && \
lines=$(./bin/datagen run --mode stream --preset iot --rate 200 --duration 2s --sink stdout --seed 42 | wc -l) && \
echo "streamed lines: $lines" && \
test "$lines" -ge 380 -a "$lines" -le 420 && \
docker compose -f docker-compose.test.yml config >/dev/null
```
Expected: static binary compiles with `CGO_ENABLED=0`, `go vet` and `go test -race ./...` pass, streamed line count is in `[380, 420]`, and `docker-compose.test.yml` validates cleanly.

- [ ] **Step 3: Commit**

```bash
git add Dockerfile docker-compose.test.yml Makefile
git commit -m "chore: add multi-stage Dockerfile and MinIO/Redpanda integration compose stack"
```
