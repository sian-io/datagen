# Implementation Plan — `datagen`

This document serves as an incremental execution guide for the engineering agent. Each phase has a well-defined scope, target files, and acceptance criteria verifiable via `go test` and local execution.

**General Implementation Rules:**
1. **Pure Go (no CGO):** All dependencies (including Parquet and Kafka) must compile with `CGO_ENABLED=0`.
2. **Strict decoupling:** Packages under `internal/engine`, `internal/preset`, `internal/chaos`, and `internal/sink` must **never** import `internal/tui` or `internal/cli`.
3. **Determinism first:** Never use global `math/rand` or `time.Now()` directly inside generators; accept `*rand.Rand` (from `math/rand/v2`) and `now time.Time` as parameters. Use `encoding/json/v2` for JSON serialization, passing `json.Deterministic(true)` whenever marshaling maps or determinism-hashed records.
4. **Phase-gated validation:** Proceed to the next phase only after `go test ./...` and `go vet ./...` pass with zero errors.

---

## Phase 1 — Functional MVP (Core, IoT Preset, Basic Chaos, and Batch CLI)

**Goal:** Generate deterministic, high-throughput `NDJSON` and `CSV` files via CLI with basic chaos injection.

### Tasks
1. **Module bootstrap:**
   * Initialize `go.mod` (Go 1.27+), `Makefile` (`build`, `test`, `bench`, `lint`), and directory layout (`cmd/datagen`, `internal/...`).
2. **Configuration (`internal/config/config.go`):**
   * Define `Config`, `OutputConfig`, and `ChaosConfig` structs along with a `Validate() error` method.
   * Provide sensible defaults (`workers = runtime.NumCPU()`, random `seed` when omitted).
3. **Contracts & Deterministic PRNG (`internal/engine/rng.go`, `internal/preset/preset.go`, `internal/sink/sink.go`):**
   * Implement `NewBlockRNG(seed uint64, blockID uint64) *rand.Rand` using `rand.NewPCG(seed, blockID)`.
   * Define the `Generator`, `ChaosRule`, and `Sink` interfaces and the `Event` struct.
4. **`iot` Preset (`internal/preset/iot/`):**
   * Implement a configurable device fleet (`--iot-devices`, default 100) using a smooth mean-reverting random walk for `temperature_c`, `humidity_pct`, and `vibration_mm_s`.
5. **Basic Chaos Middleware (`internal/chaos/`):**
   * `pipeline.go`: Chains `[]ChaosRule`.
   * `duplicate.go`: Fixed-size ring buffer to re-emit events with the same `event_id` according to `DuplicateRate`.
   * `corrupt.go`: Injects `null` into critical fields according to `NullRate`.
6. **Batch Engine & Local Sinks (`internal/engine/runner.go`, `internal/engine/metrics.go`, `internal/sink/file/`):**
   * Worker pool partitioned into fixed blocks (e.g., 10,000 rows/block) to preserve determinism regardless of `--workers`.
   * `ndjson` (`encoding/json/v2` with `json.MarshalWrite`) and `csv` writers backed by `bufio.Writer` with optional `gzip`/`zstd` compression.
7. **CLI (`internal/cli/root.go`, `cmd/datagen/main.go`):**
   * `datagen run` command built with Cobra exposing flags for mode, preset, row count, format, output target, seed, and chaos options.

### Phase 1 Acceptance Criteria
* `datagen run --mode batch --preset iot --rows 100000 --format ndjson --output ./tmp/iot.ndjson --seed 42` completes in < 2s.
* **Determinism test (`engine_test.go`):** Running the same job with `--workers 1` and `--workers 4` produces the exact same record set (identical SHA-256 hash after sorting by block/index).
* **Statistical test (`chaos_test.go`):** 100,000 events with `duplicate_rate = 0.05` yield an observed duplicate rate between `4.5%` and `5.5%`.

---

## Phase 2 — E-commerce Preset, Parquet, Advanced Chaos, YAML, and TUI

**Goal:** Deliver the full interactive Charm experience, typed Parquet support, and a second realistic domain.

### Tasks
1. **`ecommerce` Preset (`internal/preset/ecommerce/`):**
   * Generate a deterministic product catalog and user pool from `seed`.
   * Implement Zipf distribution for product selection and a per-session state machine (`page_view` → `add_to_cart` → `checkout_started` → `purchase_completed`) with consistent `total_amount`.
2. **Advanced Chaos (`internal/chaos/late.go`, `internal/chaos/corrupt.go`):**
   * `late.go`: Controlled delay on `event_time` up to `LateMaxDelay` while keeping `ingested_at` current.
   * `corrupt.go`: `MalformedRate` option emitting truncated JSON lines or incompatible types for text-based formats.
3. **Parquet Sink (`internal/sink/file/parquet.go`):**
   * Integrate `github.com/parquet-go/parquet-go` with typed per-preset structs (`IoTRecord`, `EcommerceRecord`) and `snappy`/`zstd` codecs.
4. **YAML Loader (`internal/config/yaml.go`):**
   * Load `datagen.yaml` via `--config`, allowing individual fields to be overridden by CLI flags.
5. **Charm TUI (`internal/tui/`):**
   * `wizard.go` (`huh`): Guided flow to select mode, preset, volume/rate, chaos parameters, format/target, and seed.
   * `dashboard.go` (`bubbletea` + `lipgloss`): Consume real-time snapshots of `engine.Metrics` (progress, `events/s`, `MB/s`, chaos counters).
   * `cli_export.go`: On completion, print the `datagen run ...` command equivalent to the configuration chosen in the TUI.

### Phase 2 Acceptance Criteria
* Generated `.parquet` files for both presets can be read without errors by DuckDB/PyArrow or via `parquet-go` read tests.
* Running `datagen` with no arguments opens the TUI, generates the data, and prints the reproducible CLI command upon completion.
* `datagen run --config datagen.yaml` honors all settings defined in the file.

---

## Phase 3 — Streaming Mode, Network Sinks, and Packaging

**Goal:** Enable continuous ingestion for testing near real-time pipelines and direct integration with MinIO/S3 and Kafka.

### Tasks
1. **Streaming Engine (`internal/engine/stream.go`):**
   * Implement a token bucket for `--rate` (events/s), `--duration` control, and graceful shutdown (`SIGINT`/`SIGTERM`) with mandatory `Flush()`.
   * Implement **Spike** chaos (`--chaos-spike-every`, `--chaos-spike-mult`, `--chaos-spike-dur`) by dynamically modulating the rate limiter.
   * In the TUI (`dashboard.go`), enable `p` (pause/resume) and `s` (trigger manual spike) keybindings.
2. **Network Sinks (`internal/sink/`):**
   * `s3/`: Upload to S3/MinIO using `aws-sdk-go-v2` with support for `--s3-endpoint` and path-style addressing.
   * `stdout/`: Direct NDJSON emission to `os.Stdout`.
   * `http/`: HTTP client with micro-batching (`--http-batch-size`), configurable timeout, and custom headers.
   * `kafka/`: Producer using `github.com/twmb/franz-go` with configurable partition keys (`event_id`, `device_id`, or `user_id`).
3. **Packaging & Integration Tests:**
   * Create a multi-stage `Dockerfile` (`golang:1.27-alpine` → `gcr.io/distroless/static-debian12`).
   * Create `docker-compose.test.yml` (MinIO + Redpanda) to validate network sinks locally.

### Phase 3 Acceptance Criteria
* `CGO_ENABLED=0 go build ./cmd/datagen` compiles a single static binary.
* Streaming to `stdout` maintains the configured rate within ±5% and exits cleanly on `Ctrl+C`.
* Integration tests verify Parquet writes to MinIO and message publishing to a Kafka (Redpanda) topic.
