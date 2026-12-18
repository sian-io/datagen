# Go Study Roadmap for `datagen`

This guide organizes fundamental and intermediate Go concepts in the most intuitive order for engineers who have never written Go before and want to understand, build, and maintain `datagen`.

Every module connects language mechanics directly to the architectural decisions documented in [`docs/PLAN.md`](../PLAN.md) and the ADRs:
- [ADR 001 — Decoupled Core with Charm TUI and Headless CLI](../adr/adr_001_decoupled_core_tui_and_headless_cli.md)
- [ADR 002 — Concurrent Determinism via Block-Partitioned PRNG](../adr/adr_002_deterministic_partitioned_prng.md)
- [ADR 003 — Opinionated Domain Presets and Chaos Injection Middleware](../adr/adr_003_domain_presets_and_chaos_middleware.md)

---

## Learning Path Overview

```mermaid
flowchart TD
    M01["01. Environment, Modules, and Packages"] --> M02["02. Fundamentals, Types, and Functions"]
    M02 --> M03["03. Slices, Maps, and Pointers"]
    M03 --> M04["04. Structs, Methods, and Struct Tags"]
    M04 --> M05["05. Error Handling"]
    M05 --> M06["06. Interfaces and Decoupling"]
    M06 --> M07["07. I/O, Formats, Time, and PRNG"]
    M07 --> M08["08. Concurrency, Context, and Signals"]
    M08 --> M09["09. Testing, Determinism, and Benchmarks"]
    M09 --> M10["10. Ecosystem: CLI, TUI, Network, and Build"]
```

---

## Study Order

### Part 1 — Language Foundations
Essential building blocks for reading and writing any `.go` file in the repository.

| Module | Document | Key Concepts | Where It Appears in `datagen` |
| :--- | :--- | :--- | :--- |
| 01 | [Environment, Modules, and Packages](./01-environment-modules-and-packages.md) | `go.mod`, `cmd/` vs `internal/`, visibility, toolchain, static binaries (`CGO_ENABLED=0`) | Repository layout, decoupling rule in `PLAN.md`, `Makefile` |
| 02 | [Fundamentals, Types, and Functions](./02-fundamentals-types-and-functions.md) | Variables, static typing, zero values, `for`/`if`/`switch`, multiple returns, `defer` | Entire codebase, `seed uint64`, `float64` chaos rates, safe resource cleanup |
| 03 | [Slices, Maps, and Pointers](./03-slices-maps-and-pointers.md) | Arrays vs slices, `len`/`cap`/`make`/`append`, ring buffer, maps, pointers and `nil` | `[]Event`, `[]ChaosRule`, ring buffer in `duplicate.go`, `*rand.Rand`, nullable fields |

### Part 2 — Modeling and Architecture in Go
How Go models data, errors, and abstractions without classes or exceptions.

| Module | Document | Key Concepts | Where It Appears in `datagen` |
| :--- | :--- | :--- | :--- |
| 04 | [Structs, Methods, and Struct Tags](./04-structs-methods-and-tags.md) | Structs, receivers (value vs pointer), composition, constructors, `json`/`yaml`/`parquet` tags | `internal/config`, `Event`, `IoTRecord`, `EcommerceRecord`, `datagen.yaml` |
| 05 | [Error Handling](./05-error-handling.md) | Errors as values, `if err != nil`, wrapping (`%w`), `errors.Is`/`errors.As`, avoiding `panic` | `Config.Validate()`, YAML loading, file and network sink write errors |
| 06 | [Interfaces and Decoupling](./06-interfaces-and-decoupling.md) | Implicit interfaces, small contract composition, dependency injection | `Generator`, `ChaosRule`, `Sink`, isolation between core, CLI, and TUI (ADR 001 & ADR 003) |

### Part 3 — Performance, Concurrency, and Quality
The pillars that enable generating millions of deterministic records safely and efficiently.

| Module | Document | Key Concepts | Where It Appears in `datagen` |
| :--- | :--- | :--- | :--- |
| 07 | [I/O, Formats, Time, and PRNG](./07-io-formats-time-and-prng.md) | `io.Writer`/`io.Closer`, `bufio.Writer`, `gzip`/`zstd`, NDJSON/CSV/Parquet, `time`, `math/rand/v2` (PCG) | `internal/engine/rng.go`, `internal/sink/file/`, `internal/preset/iot/`, `late.go` |
| 08 | [Concurrency, Context, and Signals](./08-concurrency-context-and-signals.md) | Goroutines, channels, `select`, `sync.WaitGroup`, block-partitioned worker pool, `sync/atomic`, `context`, `SIGINT`/`SIGTERM`, `-race` | `internal/engine/runner.go`, `stream.go`, `metrics.go`, ADR 002 |
| 09 | [Testing, Determinism, and Benchmarks](./09-testing-determinism-and-benchmarks.md) | `testing`, table-driven tests, determinism tests (SHA-256), statistical tests, benchmarks (`-benchmem`), `go vet` | `engine_test.go`, `chaos_test.go`, `make test`, `make bench` |

### Part 4 — `datagen` Ecosystem
External libraries and packaging that connect the core engine to end users and infrastructure.

| Module | Document | Key Concepts | Where It Appears in `datagen` |
| :--- | :--- | :--- | :--- |
| 10 | [Ecosystem: CLI, TUI, Network, and Build](./10-ecosystem-cli-tui-network-and-build.md) | Cobra, Charm (Huh, Bubble Tea, Lip Gloss), token bucket, pure-Go HTTP/S3/Kafka, multi-stage Docker | `internal/cli/`, `internal/tui/`, `internal/sink/{s3,http,kafka,stdout}`, `Dockerfile` |

---

## Studying Alongside the Implementation Phases

You do not need to finish all 10 modules before writing your first line of Go. Follow the cycle **Read → Exercise → Implement → Study → Verify** step by step, interleaving the guides with [`docs/PLAN.md`](../PLAN.md). Do every hands-on exercise in a temporary directory outside the repository (e.g., `/tmp/go-study-XX`), then apply what you learned to the repo. Only move to the next phase after `go test -race ./...` and `go vet ./...` pass.

### Phase 1 — Functional MVP (Core, IoT Preset, Basic Chaos, and Batch CLI)

1. **Bootstrap the repository**
   - **Read:** [Module 01](./01-environment-modules-and-packages.md) and [Module 10 (§5 `Makefile`)](./10-ecosystem-cli-tui-network-and-build.md#5-makefile-and-multi-stage-dockerfile).
   - **Exercise:** Complete Module 01's Hands-On Exercise (`internal/greeting`, visibility compiler error, `CGO_ENABLED=0 go build`).
   - **Implement:** Phase 1, Task 1 — `go.mod` (Go 1.27+), `Makefile` (`build`, `test`, `bench`, `lint`), and directory layout (`cmd/datagen`, `internal/...`).
   - **Study:** Check why `internal/` prevents core packages from being imported outside the module and how the `Makefile` targets invoke `go`.
   - **Verify:** `go vet ./...`.

2. **Build core syntax fluency**
   - **Read:** [Module 02](./02-fundamentals-types-and-functions.md).
   - **Exercise:** Complete Module 02's Hands-On Exercise (`calcBlocks` ceiling division and LIFO `defer`).
   - **Implement:** No repo files yet; these patterns feed directly into `runner.go` (block math) and file sinks (`defer` cleanup).
   - **Study:** Review your exercise output to confirm explicit type conversions, zero values, and `defer` execution order.

3. **Master slices, ring buffers, and pointers**
   - **Read:** [Module 03](./03-slices-maps-and-pointers.md).
   - **Exercise:** Complete Module 03's Hands-On Exercise (`cloneAndCorrupt`, capacity-3 ring buffer, `nullifyIf`).
   - **Implement:** No repo files yet; these patterns feed directly into `duplicate.go` (ring buffer), `corrupt.go` (nullable pointers), and `*rand.Rand`.
   - **Study:** Confirm why cloning avoids mutating shared backing arrays and why map iteration order is nondeterministic.

4. **Model configuration structs**
   - **Read:** [Module 04](./04-structs-methods-and-tags.md).
   - **Exercise:** Complete Module 04's Hands-On Exercise (`IoTRecord`, `*float64` nil encoding, `json:"-"`).
   - **Implement:** Phase 1, Task 2 (part 1) — define `Config`, `OutputConfig`, `ChaosConfig`, and default initialization in `internal/config/config.go` (`workers = runtime.NumCPU()`, random `seed` when omitted).
   - **Study:** Check which fields use pointer vs value types and how defaults interact with Go zero values.
   - **Verify:** `go build ./... && go vet ./...`.

5. **Add configuration validation**
   - **Read:** [Module 05](./05-error-handling.md).
   - **Exercise:** Complete Module 05's Hands-On Exercise (`ErrInvalidRate`, `%w`, `errors.Join`, `errors.Is`).
   - **Implement:** Phase 1, Task 2 (part 2) — add `Validate() error` to `internal/config/config.go`.
   - **Study:** Trace how invalid fields are wrapped and joined so callers can inspect errors with `errors.Is` rather than string matching.
   - **Verify:** `go build ./... && go vet ./...`.

6. **Define decoupled contracts and chaos pipeline**
   - **Read:** [Module 06](./06-interfaces-and-decoupling.md).
   - **Exercise:** Complete Module 06's Hands-On Exercise (`Event`, `ChaosRule`, `DuplicateEven`, `DropNegative`, `Pipeline`, compile-time interface assertion).
   - **Implement:** Phase 1, Task 3 (contracts) and Task 5 (`pipeline.go`) — define `Event`, `Generator`, `ChaosRule`, and `Sink` in `internal/preset/preset.go` and `internal/sink/sink.go`, then chain `[]ChaosRule` in `internal/chaos/pipeline.go`.
   - **Study:** Confirm none of `internal/preset`, `internal/chaos`, or `internal/sink` imports `internal/cli` or `internal/tui`, and check why interfaces stay small and implicit.
   - **Verify:** `go build ./... && go vet ./...`.

7. **Implement deterministic PRNG, `iot` preset, basic chaos, and local file sinks**
   - **Read:** [Module 07](./07-io-formats-time-and-prng.md) (§1, §2 NDJSON/CSV, §3, §4; revisit YAML/Parquet in Phase 2).
   - **Exercise:** Complete Module 07's Hands-On Exercise (`NewBlockRNG`, random walk via `bufio.Writer`, `sha256sum` checks across runs and `blockID`s).
   - **Implement:**
     - Phase 1, Task 3 (remaining) — `internal/engine/rng.go` (`NewBlockRNG(seed, blockID)` with `rand.NewPCG`).
     - Phase 1, Task 4 — `internal/preset/iot/` (mean-reverting random walk for `temperature_c`, `humidity_pct`, `vibration_mm_s`).
     - Phase 1, Task 5 (remaining) — `internal/chaos/duplicate.go` (ring buffer from Step 3) and `internal/chaos/corrupt.go` (`NullRate`).
     - Phase 1, Task 6 (sinks) — `internal/sink/file/` (`ndjson` via `encoding/json/v2` and `csv` backed by `bufio.Writer` with optional `gzip`/`zstd`).
   - **Study:** Verify no generator calls global `math/rand` or `time.Now()`, and check `Flush()`/`Close()` ordering (inner wrapper before outer file).
   - **Verify:** `go build ./... && go vet ./...`.

8. **Implement the block-partitioned batch engine and metrics**
   - **Read:** [Module 08](./08-concurrency-context-and-signals.md) (§1–5 and §7; revisit §6 in Phase 3).
   - **Exercise:** Complete Module 08's Hands-On Exercise steps 1–2 (4-worker pool into `atomic.Int64`, identical sum for `workers = 1` and `workers = 4`).
   - **Implement:** Phase 1, Task 6 (engine) — `internal/engine/metrics.go` (`sync/atomic` counters) and `internal/engine/runner.go` (fixed-size block worker pool).
   - **Study:** Trace one block from `NewBlockRNG(seed, blockID)` through generator, chaos pipeline, and sink to see why output is independent of `--workers`.
   - **Verify:** `go build ./... && go vet ./...`.

9. **Verify determinism, chaos accuracy, and throughput**
   - **Read:** [Module 09](./09-testing-determinism-and-benchmarks.md) (§1–5; revisit integration test tags in Phase 3).
   - **Exercise:** Complete Module 09's Hands-On Exercise (`ApplyNullChaos`, table-driven test, statistical test, `BenchmarkApplyNullChaos` with `-benchmem`).
   - **Implement:** Phase 1 acceptance tests — `engine_test.go` (SHA-256 identical across `--workers 1` and `--workers 4`) and `chaos_test.go` (100,000 events at `duplicate_rate = 0.05` within `4.5%`–`5.5%`), plus basic benchmarks via `make bench`.
   - **Study:** Read the `-benchmem` output (`B/op`, `allocs/op`) and check hot paths inside the preset and sinks.
   - **Verify:** `go test -v -race ./... && go vet ./...`.

10. **Wire up the Cobra CLI and close Phase 1**
    - **Read:** [Module 10 (§1 Headless CLI)](./10-ecosystem-cli-tui-network-and-build.md#1-headless-cli-with-spf13cobra-phase-1).
    - **Implement:** Phase 1, Task 7 — `internal/cli/root.go` and `cmd/datagen/main.go` (`datagen run`).
    - **Study:** Trace how CLI flags populate `config.Config` and call the engine without leaking Cobra types into `internal/engine`, `internal/preset`, `internal/chaos`, or `internal/sink`.
    - **Verify:** Run the Phase 1 acceptance command (`datagen run --mode batch --preset iot --rows 100000 --format ndjson --output ./tmp/iot.ndjson --seed 42` completes in `< 2s`), plus `go test -race ./... && go vet ./...`.

### Phase 2 — E-commerce Preset, Parquet, Advanced Chaos, YAML, and TUI

11. **Add the `ecommerce` preset and advanced chaos**
    - **Revisit:** [Module 07 (§3 Time and §4 PRNG)](./07-io-formats-time-and-prng.md#3-time-and-durations-time) and [Module 04](./04-structs-methods-and-tags.md).
    - **Implement:** Phase 2, Task 1 (`internal/preset/ecommerce/` — deterministic catalog/user pool, Zipf selection, per-session state machine) and Task 2 (`internal/chaos/late.go`, `MalformedRate` in `internal/chaos/corrupt.go`), plus tests following Module 09 patterns.
    - **Study:** Confirm no map iteration leaks into generated order, verify `event_time` lags while `ingested_at` stays current, and check how `MalformedRate` stays confined to text formats.
    - **Verify:** `go test -race ./... && go vet ./...`.

12. **Add typed Parquet output and YAML config loading**
    - **Revisit:** [Module 04 (§5 Struct Tags)](./04-structs-methods-and-tags.md#5-struct-tags-json-yaml-parquet) and [Module 07 (§2 YAML & Parquet)](./07-io-formats-time-and-prng.md#2-serialization-ndjson-csv-yaml-and-parquet).
    - **Implement:** Phase 2, Task 3 (`internal/sink/file/parquet.go` with `IoTRecord`/`EcommerceRecord` and `snappy`/`zstd`) and Task 4 (`internal/config/yaml.go` for `--config datagen.yaml` with CLI flag overrides).
    - **Study:** Compare `json`, `yaml`, and `parquet` tags across both record structs and trace CLI-over-YAML precedence in `internal/config` and `internal/cli`.
    - **Verify:** Parquet read tests (or DuckDB/PyArrow read check), `datagen run --config datagen.yaml`, `go test -race ./...`, and `go vet ./...`.

13. **Build the interactive Charm TUI and close Phase 2**
    - **Read:** [Module 10 (§2 Charm Ecosystem)](./10-ecosystem-cli-tui-network-and-build.md#2-interactive-tui-with-the-charm-ecosystem-phase-2).
    - **Implement:** Phase 2, Task 5 — `internal/tui/wizard.go` (`huh`), `internal/tui/dashboard.go` (`bubbletea` + `lipgloss`), and `internal/tui/cli_export.go`.
    - **Study:** Trace the Elm loop (`Init` / `Update` / `View`) and verify the dashboard reads `engine.Metrics` snapshots without blocking workers or leaking Bubble Tea into the core.
    - **Verify:** Run bare `datagen` to confirm the TUI generates data and prints the equivalent `datagen run ...` command, then run `go test -race ./... && go vet ./...`.

### Phase 3 — Streaming Mode, Network Sinks, and Packaging

14. **Build the streaming engine, `stdout` sink, and graceful shutdown**
    - **Revisit:** [Module 08 (§6 `context.Context` and Signals)](./08-concurrency-context-and-signals.md#6-contextcontext-and-graceful-shutdown-sigintsigterm) and read [Module 10 (§3 Rate Limiting and Spikes)](./10-ecosystem-cli-tui-network-and-build.md#3-rate-limiting-token-bucket-and-volume-spikes-phase-3).
    - **Exercise:** Complete Module 08's Hands-On Exercise step 3 (`signal.NotifyContext` + `time.NewTicker` clean exit with `"flush complete"`).
    - **Implement:** Phase 3, Task 1 (`internal/engine/stream.go` token bucket, `--duration`, `SIGINT`/`SIGTERM` + `Flush()`, Spike chaos; `p` and `s` keybindings in `internal/tui/dashboard.go`) and the `stdout/` item from Task 2 (`internal/sink/stdout/`).
    - **Study:** Trace cancellation from `signal.NotifyContext` down to the writer `Flush()`, and verify how pause/resume and spikes modulate the token bucket without data races.
    - **Verify:** Stream to `stdout` at a target `--rate` (confirm within ±5% and clean `Ctrl+C` exit), then run `go test -race ./... && go vet ./...`.

15. **Add pure-Go network sinks**
    - **Read:** [Module 10 (§4 Pure-Go Network Sinks)](./10-ecosystem-cli-tui-network-and-build.md#4-pure-go-network-sinks-phase-3).
    - **Implement:** Remaining Phase 3, Task 2 sinks in complexity order: `internal/sink/http/` (micro-batching, timeout, headers), `internal/sink/s3/` (`aws-sdk-go-v2`, `--s3-endpoint`, path-style), and `internal/sink/kafka/` (`franz-go`, partition keys).
    - **Study:** Inspect error handling, retries/timeouts, and `Flush()`/`Close()` semantics in each sink; confirm zero CGO dependencies are introduced.
    - **Verify:** `CGO_ENABLED=0 go build ./cmd/datagen && go test -race ./... && go vet ./...`.

16. **Containerize and run integration tests**
    - **Revisit:** [Module 09 (§5 Separating Integration Tests)](./09-testing-determinism-and-benchmarks.md#5-essential-verification-commands) and read [Module 10 (§5 Multi-Stage `Dockerfile`)](./10-ecosystem-cli-tui-network-and-build.md#5-makefile-and-multi-stage-dockerfile).
    - **Implement:** Phase 3, Task 3 — multi-stage `Dockerfile`, `docker-compose.test.yml` (MinIO + Redpanda), and integration tests for S3 Parquet writes and Kafka publishing.
    - **Study:** Review the `Dockerfile` build stages (`golang:1.27-alpine` → `gcr.io/distroless/static-debian12`) and how integration tests stay isolated from fast unit tests.
    - **Verify:** `CGO_ENABLED=0 go build ./cmd/datagen`, MinIO and Redpanda integration tests against `docker-compose.test.yml`, `go test -race ./...`, and `go vet ./...`. Finish with the [Readiness Checklist](./10-ecosystem-cli-tui-network-and-build.md#readiness-checklist-for-building-datagen) as a self-check.

---

## Environment Prerequisite

Verify that Go 1.27+ is installed:

```bash
go version
```

All code snippets in these guides can be tested in a temporary directory with `go mod init example` and `go run main.go`, or directly in the [Go Playground](https://go.dev/play/) when no disk or network I/O is required.

Official references linked throughout these guides: [Go Documentation](https://go.dev/doc/) and [The Go Programming Language Specification](https://go.dev/ref/spec).

---

## Next Step

Start with [Module 01 — Environment, Modules, and Packages](./01-environment-modules-and-packages.md).
