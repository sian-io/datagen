# 07 — I/O, Formats, Time, and PRNG

## Goal and Connection to `datagen`

With core language syntax and interfaces in place, this module introduces the [standard library](https://pkg.go.dev/std) packages (and pure-Go companions) that do the heavy lifting in `datagen`:

- `io` and `bufio`: high-throughput NDJSON and CSV output with optional `gzip`/`zstd` compression (`internal/sink/file/`, Phase 1).
- `encoding/json/v2`, `encoding/csv`, YAML, and typed Parquet (Phases 1 and 2).
- `time`: `event_time`/`ingested_at` timestamps, controlled delays in `late.go`, and daily sinusoidal cycles in the `iot` preset.
- `math/rand/v2`: deterministic `rand.NewPCG(seed, blockID)` required by [ADR 002](../adr/adr_002_deterministic_partitioned_prng.md) and `rand.NewZipf` for the E-commerce product catalog.

---

## 1. Composing I/O Streams (`io.Writer`, `bufio.Writer`, and Compression)

Go's I/O ecosystem centers on two minimal interfaces in package `io`:

```go
type Reader interface {
	Read(p []byte) (n int, err error)
}

type Writer interface {
	Write(p []byte) (n int, err error)
}
```

Because virtually every stream type implements `io.Writer` — `os.File`, `os.Stdout`, `bytes.Buffer`, `gzip.Writer`, `bufio.Writer`, `http.ResponseWriter` — layers compose cleanly ([Effective Go: Generality](https://go.dev/doc/effective_go#generality)):

```text
json.MarshalWrite / csv.Writer ──► bufio.Writer ──► gzip.Writer (optional) ──► os.File
```

### Why `bufio.Writer` Is Mandatory in `datagen`

Every direct call to `file.Write(...)` triggers an OS system call (*syscall*). Issuing 1,000,000 syscalls to write 1,000,000 NDJSON lines severely limits throughput.

`bufio.Writer` batches writes in memory (e.g., 64 KB or 256 KB) and flushes large chunks in far fewer syscalls — essential for meeting Phase 1's performance target (100,000 rows in `< 2s`):

```go
package file

import (
	"bufio"
	"compress/gzip"
	"encoding/json/v2"
	"io"
	"os"
)

type NDJSONWriter struct {
	file   *os.File
	gz     *gzip.Writer // nil when uncompressed
	buf    *bufio.Writer
	target io.Writer
}

func NewNDJSONWriter(path string, useGzip bool) (*NDJSONWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	var w io.Writer = f
	var gz *gzip.Writer
	if useGzip {
		gz = gzip.NewWriter(f)
		w = gz
	}

	buf := bufio.NewWriterSize(w, 256*1024) // 256 KB buffer
	return &NDJSONWriter{file: f, gz: gz, buf: buf, target: buf}, nil
}

func (n *NDJSONWriter) WriteRecord(v any) error {
	if err := json.MarshalWrite(n.buf, v); err != nil {
		return err
	}
	return n.buf.WriteByte('\n') // MarshalWrite does not append a trailing newline
}

// Always flush and close from inner layer to outer layer (buf -> gz -> file)
func (n *NDJSONWriter) Close() error {
	if err := n.buf.Flush(); err != nil {
		_ = n.file.Close()
		return err
	}
	if n.gz != nil {
		if err := n.gz.Close(); err != nil {
			_ = n.file.Close()
			return err
		}
	}
	return n.file.Close()
}
```

**Critical detail:** always tear down layers in reverse construction order (`buf.Flush()` → `gz.Close()` → `file.Close()`). Closing the file before flushing the buffer or writing the gzip trailer produces truncated or corrupt files.

For pure-Go **zstd** compression (zero CGO), use `github.com/klauspost/compress/zstd`, which follows the exact same `io.WriteCloser` pattern.

---

## 2. Serialization: NDJSON, CSV, YAML, and Parquet

### NDJSON (`encoding/json/v2`)
NDJSON (Newline-Delimited JSON) writes one JSON object per line separated by `\n`. `encoding/json/v2` provides `json.MarshalWrite(buf, rec)` to stream directly into `bufio.Writer` without an intermediate `[]byte` allocation (it does not append `\n`), alongside `json.Marshal(rec)` for byte slices.

Key `encoding/json/v2` defaults relevant to `datagen`:
- Invalid UTF-8 in strings and duplicate JSON object keys return errors instead of being silently accepted.
- `nil` slices and maps marshal as `[]` and `{}` rather than `null` (pointers still marshal as `null` when `nil`).
- Map key ordering is **not** deterministic by default — pass `json.Deterministic(true)` whenever marshaling maps on deterministic paths.

References: [Tutorial: Working with JSON](https://go.dev/doc/tutorial/json), [`encoding/json/v2`](https://pkg.go.dev/encoding/json/v2), and [encoding/json/v2 Migration Guide](https://go.dev/doc/jsonv2-migration).

### CSV (`encoding/csv`)
`csv.NewWriter(buf)` manages internal buffering, writes headers and rows as `[]string`, and requires calling `w.Flush()` followed by `w.Error()` at completion:

```go
cw := csv.NewWriter(buf)
_ = cw.Write([]string{"event_id", "device_id", "temperature_c"})
_ = cw.Write([]string{rec.EventID, rec.DeviceID, strconv.FormatFloat(temp, 'f', 2, 64)})
cw.Flush()
if err := cw.Error(); err != nil {
	return err
}
```

Prefer `strconv.FormatFloat` over `fmt.Sprintf` on hot paths: `strconv` allocates less and runs significantly faster.

### YAML (`gopkg.in/yaml.v3`)
In Phase 2 (`internal/config/yaml.go`), `datagen.yaml` is loaded via `os.ReadFile` and `yaml.Unmarshal(data, &cfg)`. To allow CLI flags to override YAML fields cleanly, load defaults first, unmarshal YAML over defaults, and then apply only flags explicitly set on the command line.

### Typed Parquet (`github.com/parquet-go/parquet-go`)
Parquet is a strongly typed columnar format (Phase 2). Unlike JSON/CSV, you instantiate a generic typed writer bound to the preset's record struct:

```go
writer := parquet.NewGenericWriter[IoTRecord](
	file,
	parquet.Compression(&parquet.Zstd),
)
_, err := writer.Write(batchOfIoTRecords)
// ...
err = writer.Close() // writes the Parquet footer; mandatory
```

The `[IoTRecord]` syntax uses **Go Generics** (Go 1.18+; see [Tutorial: Getting started with generics](https://go.dev/doc/tutorial/generics) and [Spec: Type parameter declarations](https://go.dev/ref/spec#Type_parameter_declarations)), allowing `parquet-go` to derive the Parquet schema from `IoTRecord` with pure Go and zero CGO.

---

## 3. Time and Durations (`time`)

Package `time` powers event timestamps, late-arriving data chaos (`late.go`), and streaming rate control:

```go
now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

// Durations are strongly typed (time.Duration)
maxDelay := 45 * time.Minute
delay := time.Duration(rng.Int64N(int64(maxDelay)))

// Delay event_time while keeping ingested_at current (internal/chaos/late.go)
eventTime := now.Add(-delay)
ingestedAt := now

// Formatting uses Go's reference time: "Mon Jan 2 15:04:05 MST 2006"
// Prefer standard layout constants like time.RFC3339 or time.RFC3339Nano
iso := eventTime.Format(time.RFC3339Nano)
```

**Determinism rule (`PLAN.md`):** never call `time.Now()` inside `internal/preset/` or `internal/chaos/`. Always accept `now time.Time` as an explicit parameter (anchored to `--start-time` or deterministic block timestamps).

---

## 4. Deterministic Randomness with `math/rand/v2`

Go 1.22 introduced `math/rand/v2` (replacing the legacy `math/rand` API). [ADR 002](../adr/adr_002_deterministic_partitioned_prng.md) specifies `rand.NewPCG(seed, blockID)`:

```go
package engine

import "math/rand/v2"

// NewBlockRNG creates an isolated, deterministic PRNG for a specific block.
func NewBlockRNG(seed, blockID uint64) *rand.Rand {
	src := rand.NewPCG(seed, blockID)
	return rand.New(src)
}
```

Key `*rand.Rand` methods used in `datagen`:
- `rng.Float64()`: uniform float in `[0.0, 1.0)` — drives chaos probabilities (`if rng.Float64() < dupRate { ... }`).
- `rng.IntN(n)`: uniform integer in `[0, n)` — selects devices or ring-buffer slots.
- `rng.NormFloat64()`: standard normal distribution (mean 0, stddev 1) — drives smooth sensor **random walks** in the `iot` preset.
- `rand.NewZipf(rng, s, v, imax)`: Zipf power-law distribution — models realistic skewed product popularity in the `ecommerce` preset.

---

## Common Pitfalls for Beginners

- **Forgetting `buf.Flush()` or `writer.Close()`:** leaves output files empty or truncated without raising an error during `Write()`.
- **Importing `encoding/json` (v1) instead of `encoding/json/v2`:** v1 lacks `json.MarshalWrite` and uses looser legacy defaults. When marshaling maps with v2 on deterministic paths, pass `json.Deterministic(true)`.
- **Importing `math/rand` (v1) instead of `math/rand/v2`:** v1 lacks `rand.NewPCG` and uses different method names (`Intn` vs `IntN`).
- **Calling package-level `rand.Float64()` instead of `rng.Float64()`:** immediately breaks determinism and introduces contention across goroutines.
- **Wrong `time.Format` layout strings:** `"YYYY-MM-DD"` does not work in Go; layouts must use the reference date `2006-01-02` or standard constants like `time.RFC3339`.

---

## Hands-On Exercise

1. Write `NewBlockRNG(seed, blockID uint64) *rand.Rand` using `math/rand/v2`.
2. Generate 5 simulated temperature readings using a random walk (`temp += rng.NormFloat64() * 0.3`) for `seed = 42, blockID = 0` and write them to `/tmp/iot_sample.ndjson` via `bufio.Writer`.
3. Run the program twice and compare both files with `sha256sum`: the digests must be identical.
4. Repeat with `blockID = 1` and verify that the sequence differs from block 0 while remaining 100% reproducible.

---

**Navigation:** [Previous: 06 — Interfaces and Decoupling](./06-interfaces-and-decoupling.md) | [Roadmap](./README.md) | [Next: 08 — Concurrency, Context, and Signals](./08-concurrency-context-and-signals.md)
