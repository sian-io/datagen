# 08 — Concurrency, Context, and Signals

## Goal and Connection to `datagen`

Concurrency is Go's signature strength and the core driver of `datagen`'s throughput. This module covers how to build:

- The **block-partitioned Worker Pool** in `internal/engine/runner.go` ([ADR 002](../adr/adr_002_deterministic_partitioned_prng.md)) producing identical record sets regardless of `--workers`.
- Lock-free real-time metric reads (`engine.Metrics`) from the TUI dashboard via `sync/atomic` ([ADR 001](../adr/adr_001_decoupled_core_tui_and_headless_cli.md)).
- `--duration` bounds, cooperative cancellation, and **graceful shutdown** (`SIGINT`/`SIGTERM`) with guaranteed `Flush()` in streaming mode (`internal/engine/stream.go`, Phase 3).

---

## 1. Goroutines: Lightweight Concurrent Execution

A **goroutine** is a function executing concurrently under the Go runtime scheduler. Unlike OS threads (typically ~1 MB stack each), goroutines start around 2 KB and are multiplexed across CPU cores automatically ([Spec: Go statements](https://go.dev/ref/spec#Go_statements), [Effective Go: Goroutines](https://go.dev/doc/effective_go#goroutines)).

Launch a goroutine by prefixing a function call with `go`:

```go
go processBlock(blockID)
```

**Important:** when `main()` returns, the entire process exits immediately — even if background goroutines are still running. You must explicitly coordinate completion.

---

## 2. `sync.WaitGroup`: Waiting for Goroutines to Finish

`sync.WaitGroup` tracks a set of active goroutines until they all complete:

```go
var wg sync.WaitGroup

for w := range numWorkers {
	wg.Add(1)
	go func(workerID int) {
		defer wg.Done()
		// perform worker task
		_ = workerID
	}(w)
}

wg.Wait() // blocks until every wg.Done() has been called
```

Always pass `*sync.WaitGroup` (pointer) across function boundaries — never copy a `WaitGroup` by value. See [The Go Memory Model: Synchronization](https://go.dev/ref/mem#synchronization).

---

## 3. Channels (`chan`) and `select`

Channels are typed conduits for safe communication between goroutines ([Spec: Channel types](https://go.dev/ref/spec#Channel_types), [Effective Go: Share by communicating](https://go.dev/doc/effective_go#sharing)):

```go
jobs := make(chan uint64, 16) // buffered channel with capacity 16

// Send a value
jobs <- blockID

// Receive a value
id := <-jobs

// Close the channel (ONLY by the sender, never by a receiver)
close(jobs)

// Consume values until the channel is closed
for id := range jobs {
	// process block id
}
```

### `select`: Multiplexing Channel Operations

`select` waits until one of its channel cases is ready (similar to a concurrency-aware `switch`; see [Spec: Select statements](https://go.dev/ref/spec#Select_statements)):

```go
select {
case <-ctx.Done():
	// cancellation triggered (Ctrl+C or --duration elapsed)
	return ctx.Err()
case job, ok := <-jobs:
	if !ok {
		return nil // channel closed; no more work
	}
	process(job)
}
```

---

## 4. Block-Partitioned Worker Pool in `datagen` (ADR 002)

Here is how goroutines, channels, and `NewBlockRNG` fit together in `internal/engine/runner.go`:

```text
Block Producer (blockID 0..N-1)
        │
        ▼ (chan uint64)
┌───────┴────────────────────────┐
│ Worker 0   Worker 1   Worker K │  Each worker creates NewBlockRNG(seed, blockID)
│ (generate + apply ChaosRule)   │  Zero mutex contention on PRNG
└───────┬────────────────────────┘
        ▼ (chan []Event)
  Single Sink Writer (avoids lock contention on bufio.Writer)
```

Simplified skeleton:

```go
func RunBlocks(ctx context.Context, seed uint64, totalBlocks uint64, workers int, sink Sink) error {
	jobs := make(chan uint64, workers*2)
	results := make(chan []Event, workers*2)

	// 1. Spawn worker goroutines
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for blockID := range jobs {
				rng := NewBlockRNG(seed, blockID)
				batch := generateBlock(blockID, rng) // isolated and deterministic
				select {
				case results <- batch:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	// 2. Feed block IDs and close jobs when done
	go func() {
		defer close(jobs)
		for b := uint64(0); b < totalBlocks; b++ {
			select {
			case jobs <- b:
			case <-ctx.Done():
				return
			}
		}
	}()

	// 3. Close results once all workers exit
	go func() {
		wg.Wait()
		close(results)
	}()

	// 4. Single consumer writes batches to Sink
	for batch := range results {
		for _, ev := range batch {
			if err := sink.Write(ev); err != nil {
				return err
			}
		}
	}
	return sink.Flush()
}
```

Why does output remain deterministic even when workers complete blocks out of order?
Because every block `b` derives its own isolated `rand.NewPCG(seed, b)` and produces the exact same events regardless of which worker processed `b` or how many workers are running. For timeout and cancellation patterns with `select`, see [Go Concurrency Patterns: Timing out, moving on](https://go.dev/blog/concurrency-timeouts).

---

## 5. `sync/atomic` for `engine.Metrics` (ADR 001)

While workers generate events at full speed, the Bubble Tea dashboard samples live counters (events generated, bytes written, chaos injections) roughly every 100ms.

Protecting counters with a global `sync.Mutex` on every event would create contention. [ADR 001](../adr/adr_001_decoupled_core_tui_and_headless_cli.md) solves this with **atomic operations** (`sync/atomic`; see [The Go Memory Model: Atomic Values](https://go.dev/ref/mem#atomic)):

```go
package engine

import "sync/atomic"

type Metrics struct {
	EventsGenerated atomic.Int64
	BytesWritten    atomic.Int64
	Duplicates      atomic.Int64
	LateEvents      atomic.Int64
	NullFields      atomic.Int64
}

type MetricsSnapshot struct {
	EventsGenerated int64
	BytesWritten    int64
	Duplicates      int64
	LateEvents      int64
	NullFields      int64
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		EventsGenerated: m.EventsGenerated.Load(),
		BytesWritten:    m.BytesWritten.Load(),
		Duplicates:      m.Duplicates.Load(),
		LateEvents:      m.LateEvents.Load(),
		NullFields:      m.NullFields.Load(),
	}
}
```

Workers update counters via `metrics.EventsGenerated.Add(int64(len(batch)))` (batching updates per block reduces cache-line bouncing even further), and the TUI calls `metrics.Snapshot()` without ever stalling workers.

---

## 6. `context.Context` and Graceful Shutdown (`SIGINT`/`SIGTERM`)

[`context.Context`](https://pkg.go.dev/context#Context) is Go's standard mechanism for propagating cancellation and deadlines across goroutines and network calls (HTTP, S3, Kafka). By convention, `ctx context.Context` is always the **first parameter** of a function.

In Phase 3 (`internal/engine/stream.go`), `datagen` must stop cleanly when:
1. `--duration` expires (`context.WithTimeout`).
2. The user presses `Ctrl+C` (`SIGINT`) or an orchestrator sends `SIGTERM` (`signal.NotifyContext`).

```go
// Automatically cancels ctx on Ctrl+C (SIGINT) or SIGTERM
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()

// Layer --duration timeout on top of the signal context
if cfg.Duration > 0 {
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
	defer cancel()
}

// On cancellation, the streaming loop exits cleanly and calls sink.Flush()
```

---

## 7. Data Race Detector (`go test -race`)

A **data race** occurs when two or more goroutines access the same memory location concurrently without synchronization (`channel`, `sync.Mutex`, or `sync/atomic`) and at least one access is a write ([The Go Memory Model](https://go.dev/ref/mem)).

Go ships with an industrial-strength [Data Race Detector](https://go.dev/doc/articles/race_detector) built directly into the toolchain:

```bash
go test -race ./...
```

Always run concurrent tests with `-race`. Any unprotected shared access in `Metrics`, `Sink`, or preset state is flagged with exact file paths and stack traces.

---

## Common Pitfalls for Beginners

- **Sharing `*rand.Rand` across goroutines:** `*rand.Rand` is **not** concurrency-safe. Give each block or worker its own instance.
- **Goroutine leaks on early return:** if a consumer exits on error and stops draining `results`, workers blocked on `results <- batch` will leak forever unless paired with `case <-ctx.Done():` inside `select`.
- **Closing a channel twice or sending to a closed channel:** both trigger a runtime `panic`. Only the producer closes a channel, and only once.
- **Forgetting `defer cancel()` after `context.WithTimeout`:** retains internal timer resources until the deadline elapses.

---

## Hands-On Exercise

1. Build a small worker pool with `workers = 4` processing `blockID` `0` through `19`, using `NewBlockRNG(42, blockID)` to sum 1,000 `rng.IntN(100)` values per block into an `atomic.Int64`.
2. Run with `workers = 1` and `workers = 4` and verify that the final sum is identical.
3. Write a small program using `signal.NotifyContext` and `time.NewTicker(500 * time.Millisecond)` that prints a counter until `Ctrl+C`, then prints `"flush complete"` and exits cleanly.

---

**Navigation:** [Previous: 07 — I/O, Formats, Time, and PRNG](./07-io-formats-time-and-prng.md) | [Roadmap](./README.md) | [Next: 09 — Testing, Determinism, and Benchmarks](./09-testing-determinism-and-benchmarks.md)
