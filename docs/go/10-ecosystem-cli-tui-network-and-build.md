# 10 — Ecosystem: CLI, TUI, Network, and Build

## Goal and Connection to `datagen`

Modules 01–09 cover the Go language and standard library. This final module explains the external libraries and packaging patterns used across Phases 1, 2, and 3 of [`docs/PLAN.md`](../PLAN.md):

- **Headless CLI** with `spf13/cobra` (`internal/cli/`, Phase 1).
- **Interactive TUI** with the Charm stack — `huh`, `bubbletea`, and `lipgloss` (`internal/tui/`, Phase 2).
- **Streaming, Rate Limiting, and Network Sinks** — token bucket, `net/http`, `aws-sdk-go-v2` (S3/MinIO), and `franz-go` (pure-Go Kafka) (Phase 3).
- **Packaging** via `Makefile` and multi-stage `Dockerfile` (Phases 1 and 3).

---

## 1. Headless CLI with `spf13/cobra` (Phase 1)

`cobra` is the industry-standard Go library for subcommand-based CLIs (used by Docker, `kubectl`, and GitHub CLI `gh`).

In `datagen` ([ADR 001](../adr/adr_001_decoupled_core_tui_and_headless_cli.md)):
- `datagen` (root command with no subcommand) launches the interactive TUI.
- `datagen run --mode batch ...` executes the core engine headlessly.

Core structure in `internal/cli/root.go`:

```go
package cli

import (
	"github.com/spf13/cobra"
	"github.com/your-username/datagen/internal/config"
)

func NewRootCmd() *cobra.Command {
	rootCmd := &cobra.Command{
		Use:   "datagen",
		Short: "Synthetic data generator with interactive TUI and headless CLI",
		RunE: func(cmd *cobra.Command, args []string) error {
			// No subcommand: launch interactive TUI (Phase 2)
			return nil
		},
	}

	rootCmd.AddCommand(newRunCmd())
	return rootCmd
}

func newRunCmd() *cobra.Command {
	cfg := config.DefaultConfig()
	var configFile string

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run data generation in headless mode",
		RunE: func(cmd *cobra.Command, args []string) error {
			// 1. If --config is set, load YAML
			// 2. Apply only explicitly provided CLI flags (cmd.Flags().Changed("rows"))
			// 3. Call cfg.Validate() and invoke internal/engine
			return nil
		},
	}

	cmd.Flags().StringVar(&configFile, "config", "", "path to datagen.yaml")
	cmd.Flags().StringVar(&cfg.Mode, "mode", cfg.Mode, "execution mode (batch|stream)")
	cmd.Flags().StringVar(&cfg.Preset, "preset", cfg.Preset, "domain preset (iot|ecommerce)")
	cmd.Flags().Int64Var(&cfg.Rows, "rows", cfg.Rows, "number of rows in batch mode")
	cmd.Flags().Uint64Var(&cfg.Seed, "seed", cfg.Seed, "deterministic PRNG seed")
	return cmd
}
```

**Key tip for YAML + CLI flag precedence (Phase 2):** check `cmd.Flags().Changed("seed")` so default flag values do not accidentally overwrite values loaded from `datagen.yaml`.

---

## 2. Interactive TUI with the Charm Ecosystem (Phase 2)

`internal/tui/` combines three Charm libraries:

1. **`huh`** (`internal/tui/wizard.go`): guided terminal forms (select lists, numeric inputs, confirmations) bound directly to pointers on `config.Config`.
2. **`lipgloss`**: declarative terminal styling, borders, colors, and layout composition.
3. **`bubbletea`** (`internal/tui/dashboard.go`): reactive terminal application framework built on the **Elm Architecture**.

### How Bubble Tea Works (Elm Architecture)

Instead of imperative `fmt.Println` calls scattered across the code, every Bubble Tea view is a `Model` struct implementing three methods:

```go
type Model interface {
	Init() tea.Cmd                           // initial command (e.g., start 100ms tick)
	Update(msg tea.Msg) (tea.Model, tea.Cmd) // handles events (key press, tick, job completion)
	View() string                            // renders the complete terminal frame as a string
}
```

In `datagen` ([ADR 001](../adr/adr_001_decoupled_core_tui_and_headless_cli.md)):
1. The core `engine` runs in a background goroutine.
2. Every ~100ms, `Update` receives a `tickMsg` and reads `metrics.Snapshot()` (atomic, lock-free).
3. Keybindings such as `p` (pause/resume) and `s` (manual spike in Phase 3) arrive as `tea.KeyMsg` in `Update` and signal the engine via channel or `atomic.Bool`.
4. Upon completion, `internal/tui/cli_export.go` formats and prints the exact equivalent `datagen run ... --seed <seed>` command so users can paste it directly into a `Makefile` or CI pipeline.

---

## 3. Rate Limiting (Token Bucket) and Volume Spikes (Phase 3)

In `--mode stream`, `datagen` paces emission to `--rate` (events/s) and temporarily multiplies throughput during configured spikes (`--chaos-spike-every`, `--chaos-spike-mult`, `--chaos-spike-dur`).

Go's official supplementary package `golang.org/x/time/rate` provides a production-ready **Token Bucket**:

```go
limiter := rate.NewLimiter(rate.Limit(baseRate), burst)

for {
	// Blocks until a token is available or ctx is cancelled (Ctrl+C / --duration)
	if err := limiter.Wait(ctx); err != nil {
		return nil // clean shutdown
	}
	// generate and emit the next event
}
```

To trigger a **volume spike** (e.g., `4x` for `15s` every `2m`), dynamically adjust the limiter with `limiter.SetLimit(rate.Limit(baseRate * spikeMult))` (concurrency-safe) and restore `limiter.SetLimit(rate.Limit(baseRate))` when the spike window ends.

---

## 4. Pure-Go Network Sinks (Phase 3)

Every network sink implements the same `Sink` interface from Module 06 and strictly honors `CGO_ENABLED=0` (see [C? Go? Cgo!](https://go.dev/blog/cgo)):

### `stdout` (`internal/sink/stdout/`)
Writes NDJSON directly to `os.Stdout` through `bufio.Writer` with regular flushing so downstream pipe consumers (`datagen run ... | jq`) receive events promptly.

### `http` (`internal/sink/http/`)
Built on the standard `net/http` package:
- Reuse a single `*http.Client` instance to preserve TCP keep-alive connection pooling.
- Set an explicit request timeout (`&http.Client{Timeout: 10 * time.Second}`).
- Accumulate micro-batches up to `--http-batch-size` before issuing `http.NewRequestWithContext(ctx, http.MethodPost, url, body)`.
- Always close and drain `resp.Body` (`defer resp.Body.Close()`) to avoid leaking file descriptors and breaking connection reuse.

### `s3` / MinIO (`internal/sink/s3/`)
Uses `github.com/aws/aws-sdk-go-v2`:
- Supports custom endpoints (`--s3-endpoint http://localhost:9000`) with `UsePathStyle = true` (required for local MinIO setups using `http://localhost:9000/bucket/key`).
- Uses `manager.NewUploader` for streaming multipart uploads of large Parquet/NDJSON outputs.

### `kafka` (`internal/sink/kafka/`)
Uses `github.com/twmb/franz-go` (100% pure-Go Kafka client — unlike `confluent-kafka-go`, which requires C `librdkafka` and violates `CGO_ENABLED=0`).
- Publishes `kgo.Record{Topic: topic, Key: []byte(partitionKey), Value: payload}` keyed by `event_id`, `device_id`, or `user_id` to preserve per-entity partition ordering.
- Calls `client.Flush(ctx)` before `client.Close()` on graceful shutdown.

---

## 5. `Makefile` and Multi-Stage `Dockerfile`

### `Makefile` (Phase 1)
Standardizes common developer workflows:

```makefile
build:
	CGO_ENABLED=0 go build -o ./bin/datagen ./cmd/datagen

test:
	go test -race ./...

bench:
	go test -bench=. -benchmem ./...

lint:
	go vet ./...
```

### Multi-Stage `Dockerfile` (Phase 3)
Compiles the static binary in the builder stage (`golang:1.27-alpine`) and copies **only the binary** into a minimal distroless runtime image (`gcr.io/distroless/static-debian12`):

```dockerfile
FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/datagen ./cmd/datagen

FROM gcr.io/distroless/static-debian12
COPY --from=builder /out/datagen /usr/local/bin/datagen
ENTRYPOINT ["/usr/local/bin/datagen"]
```

`-trimpath -ldflags="-s -w"` strips build-host paths and debug symbol tables, producing a small, clean static executable. See [Managing dependencies](https://go.dev/doc/modules/managing-dependencies) for module download and verification details.

---

## Common Pitfalls for Beginners

- **Importing `internal/tui` inside `internal/engine`:** violates [ADR 001](../adr/adr_001_decoupled_core_tui_and_headless_cli.md). Communication always flows from the TUI polling `engine.Metrics` and passing configs/signals into the engine.
- **Forgetting `defer resp.Body.Close()` in the HTTP sink:** leaks sockets and disables HTTP keep-alive reuse.
- **Adding a CGO dependency (e.g., `confluent-kafka-go`):** breaks `CGO_ENABLED=0 go build` and the distroless Docker build. Always verify new dependencies compile with `CGO_ENABLED=0`.

---

## Readiness Checklist for Building `datagen`

Before starting Phase 1 in [`docs/PLAN.md`](../PLAN.md), verify you can clearly explain:

- [ ] How `internal/` enforces package boundaries and why `CGO_ENABLED=0` matters (Module 01)
- [ ] How zero values, multiple returns, and `defer` work (Module 02)
- [ ] Why pre-allocating slices (`make([]T, 0, cap)`) matters and why `map` iteration breaks determinism (Module 03)
- [ ] When to use pointer receivers (`*T`) vs value receivers (`T`), and how `json`/`yaml`/`parquet` tags work (Module 04)
- [ ] How to wrap and inspect errors with `%w`, `errors.Is`, and `errors.As` (Module 05)
- [ ] How `Generator`, `ChaosRule`, and `Sink` decouple the core without DI frameworks (Module 06)
- [ ] Why `bufio.Writer` is layered over file/compression writers and how `math/rand/v2` (`NewPCG(seed, blockID)`) guarantees determinism (Module 07)
- [ ] How the block-partitioned worker pool, `sync/atomic`, `context.Context`, and `signal.NotifyContext` work together (Module 08)
- [ ] How to write SHA-256 determinism tests, statistical chaos tests, `-race` checks, and `-benchmem` benchmarks (Module 09)
- [ ] How Cobra, Charm, token bucket rate limiting, and pure-Go network sinks integrate with the core engine (Module 10)

---

**Navigation:** [Previous: 09 — Testing, Determinism, and Benchmarks](./09-testing-determinism-and-benchmarks.md) | [Back to Roadmap](./README.md)
