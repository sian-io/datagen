# 09 — Testing, Determinism, and Benchmarks

## Goal and Connection to `datagen`

Testing and benchmarking are built directly into Go's standard library (`testing`) and toolchain — no third-party test runner is required. Rule 4 of [`docs/PLAN.md`](../PLAN.md) requires `go test ./...` and `go vet ./...` to pass with zero errors before advancing phases, covering four verification categories:

- **Unit tests** (`Config.Validate()`, chaos rules, domain presets).
- **Determinism tests (`engine_test.go`)**: verifying `--workers 1` and `--workers 4` produce identical SHA-256 digests.
- **Statistical tests (`chaos_test.go`)**: confirming observed fault injection rates over large samples (100,000 events).
- **Benchmarks (`make bench`)**: measuring throughput (`events/s`) and heap allocations per operation.

---

## 1. Test File Structure (`*_test.go`)

Any file ending in `_test.go` is compiled exclusively by `go test` and never included in production binaries ([`go` command: Test packages](https://pkg.go.dev/cmd/go#hdr-Test_packages)).

```go
package config

import "testing"

func TestConfigValidate(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should be valid, got error: %v", err)
	}
}
```

`t.Error`/`t.Errorf` vs `t.Fatal`/`t.Fatalf`:
- `t.Errorf(...)`: marks the test failed and **continues** running the rest of the test function.
- `t.Fatalf(...)`: marks the test failed and **stops** the current test immediately (use when continuing would panic, such as after a failed file open).

### Table-Driven Tests (Idiomatic Go Pattern)

Rather than duplicating nearly identical test functions, Go tests typically iterate over a slice of test cases using `t.Run`:

```go
func TestValidateRates(t *testing.T) {
	tests := []struct {
		name    string
		dupRate float64
		wantErr bool
	}{
		{name: "zero is valid", dupRate: 0.0, wantErr: false},
		{name: "5% is valid", dupRate: 0.05, wantErr: false},
		{name: "negative is invalid", dupRate: -0.01, wantErr: true},
		{name: "greater than 1 is invalid", dupRate: 1.2, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.Chaos.DuplicateRate = tc.dupRate

			err := cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}
```

For temporary test files (NDJSON, CSV, Parquet), always use `t.TempDir()`: Go creates an isolated directory per test and automatically cleans it up when the test finishes.

---

## 2. Determinism Testing with SHA-256 (`engine_test.go`)

Phase 1 of [`docs/PLAN.md`](../PLAN.md) defines a key acceptance criterion:
> Running the same job with `--workers 1` and `--workers 4` produces the exact same record set (identical SHA-256 hash after sorting by block/index).

Here is the standard pattern using `slices.SortFunc` and `crypto/sha256`:

```go
func hashRecords(records []Record) [32]byte {
	// Sort by deterministic key (BlockID, Index) before hashing,
	// since concurrent workers may finish blocks in any order.
	sorted := slices.Clone(records)
	slices.SortFunc(sorted, func(a, b Record) int {
		if a.BlockID != b.BlockID {
			return cmp.Compare(a.BlockID, b.BlockID)
		}
		return cmp.Compare(a.Index, b.Index)
	})

	h := sha256.New()
	for _, r := range sorted {
		// Deterministic(true) guarantees sorted map keys under encoding/json/v2.
		b, _ := json.Marshal(r, json.Deterministic(true))
		h.Write(b)
		h.Write([]byte{'\n'})
	}
	return [32]byte(h.Sum(nil))
}

func TestDeterminismAcrossWorkerCounts(t *testing.T) {
	run1 := runWithWorkers(t, 42, 1)
	run4 := runWithWorkers(t, 42, 4)

	h1 := hashRecords(run1)
	h4 := hashRecords(run4)
	if h1 != h4 {
		t.Fatalf("hash mismatch between 1 and 4 workers: %x != %x", h1, h4)
	}
}
```

Fixed-size arrays like `[32]byte` are directly comparable in Go with `==` and `!=`.

---

## 3. Statistical Tests for Chaos Middleware (`chaos_test.go`)

Because chaos rules are probabilistic (`duplicate_rate = 0.05`), tests assert that the observed ratio falls within a statistical tolerance band using a fixed seed (Phase 1: between `4.5%` and `5.5%` over 100,000 events):

```go
func TestDuplicateRateStatistical(t *testing.T) {
	const total = 100_000
	rng := rand.New(rand.NewPCG(42, 0))
	rule := NewDuplicateRule(0.05, 64)

	duplicates := 0
	for i := range total {
		ev := Event{EventID: fmt.Sprintf("evt-%d", i)}
		out := rule.Apply(ev, rng)
		if len(out) > 1 {
			duplicates += len(out) - 1
		}
	}

	rate := float64(duplicates) / float64(total)
	if rate < 0.045 || rate > 0.055 {
		t.Fatalf("observed duplicate rate %.4f outside expected range [0.045, 0.055]", rate)
	}
}
```

Using a fixed seed (`42`) ensures the test is **100% deterministic** and never flaky in CI.

---

## 4. Benchmarks and Memory Allocation Profiling

Benchmarks live alongside tests in `*_test.go` and begin with `Benchmark`:

```go
func BenchmarkIoTGenerate(b *testing.B) {
	rng := rand.New(rand.NewPCG(42, 0))
	gen := NewIoTGenerator(100)
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	b.ReportAllocs()
	b.ResetTimer() // exclude setup time from measurement

	for i := 0; i < b.N; i++ {
		_ = gen.Next(rng, now)
	}
}
```

*(In Go 1.24+, `for b.Loop()` is also available as an ergonomic alternative to `for i := 0; i < b.N; i++`.)*

Run benchmarks with allocation statistics:

```bash
go test -bench=. -benchmem ./...
```

Reading benchmark output:

```text
BenchmarkIoTGenerate-8   5000000   220 ns/op   128 B/op   2 allocs/op
```

- `220 ns/op`: average latency per event (~4.5M events/sec per core).
- `128 B/op`: heap bytes allocated per operation.
- `2 allocs/op`: heap allocations per operation — reducing `allocs/op` is usually the single highest-leverage optimization in Go (see [A Guide to the Go Garbage Collector](https://go.dev/doc/gc-guide)).

For deeper CPU and memory profiling, see [Diagnostics: Profiling](https://go.dev/doc/diagnostics#profiling) and [Profiling Go Programs](https://go.dev/blog/pprof).

---

## 5. Essential Verification Commands

Full flag reference: [`go` command: Testing flags](https://pkg.go.dev/cmd/go#hdr-Testing_flags).

```bash
go test -v ./...                    # verbose test output
go test -race ./...                 # run with data race detector enabled
go test -run TestDeterminism ./...  # run tests matching regex
go test -bench=. -benchmem ./...    # run benchmarks with allocation stats
go vet ./...                        # static analysis required at every phase gate
```

### Separating Integration Tests (Phase 3: MinIO and Redpanda)

For tests requiring `docker-compose.test.yml`, guard them with `testing.Short()` or [build constraints](https://pkg.go.dev/cmd/go#hdr-Build_constraints) (`//go:build integration`):

```go
func TestS3UploadIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in -short mode")
	}
	// ...
}
```

This allows `go test -short ./...` to run fast local unit tests while full CI runs include MinIO and Kafka.

---

## Common Pitfalls for Beginners

- **Non-deterministic seeds in tests:** leads to flaky tests that pass locally and fail randomly in CI.
- **Omitting `b.ResetTimer()` in benchmarks:** skews per-op measurements with expensive fixture setup (such as building a 10,000-item catalog).
- **Skipping `go test -race`:** concurrency bugs often hide on single runs and surface only under load or higher core counts.

---

## Hands-On Exercise

1. Write a helper `ApplyNullChaos(rate float64, rng *rand.Rand) bool` returning `true` when `rng.Float64() < rate`.
2. In `chaos_test.go`, add:
   - A table-driven test verifying boundary conditions (`rate = 0` never triggers; `rate = 1` always triggers).
   - A statistical test over 100,000 iterations at `rate = 0.05` asserting the observed rate falls within `[0.045, 0.055]`.
   - `BenchmarkApplyNullChaos` measured with `go test -bench=. -benchmem`.
3. Verify everything passes cleanly under `go test -v -race ./...` and `go vet ./...`.

---

**Navigation:** [Previous: 08 — Concurrency, Context, and Signals](./08-concurrency-context-and-signals.md) | [Roadmap](./README.md) | [Next: 10 — Ecosystem: CLI, TUI, Network, and Build](./10-ecosystem-cli-tui-network-and-build.md)
