## ADR 002: Concurrent Determinism via Block-Partitioned PRNG

* **Status:** Proposed
* **Date:** 2026-12-16

### Context

To compare different versions of a data pipeline or reproduce deduplication and watermark bugs, `datagen` must produce the exact same dataset and injected faults whenever executed with the same `--seed`. However, generating millions of records in seconds requires running multiple goroutines in parallel. Sharing a single pseudorandom number generator (PRNG) across goroutines introduces mutex contention and breaks determinism due to non-deterministic Go runtime goroutine scheduling.

### Alternatives Considered

1. **Global or shared PRNG protected by `sync.Mutex`:** Simple, but creates a severe bottleneck under high concurrency and produces different outputs on each run depending on which goroutine acquires the lock first.
2. **Single-threaded generation:** Trivially guarantees determinism, but underutilizes multi-core CPUs and makes generating datasets with tens of millions of rows slow.
3. **Logical partitioning into fixed blocks with a per-block isolated PRNG (`math/rand/v2` PCG):** Splits the workload into deterministic units where each block derives its own seed from `(seed, blockID)`.

### Decision

Use `math/rand/v2` (`rand.NewPCG`) with **per-block isolation** in Batch mode and **per-worker isolation** in Streaming mode:

* In **Batch** mode, the total record count is partitioned into fixed-size blocks (e.g., 10,000 events per block). Each block $i$ instantiates its own PRNG with `rand.NewPCG(seed, uint64(i))` and applies domain and chaos rules independently.
* In **Streaming** mode, each worker receives a PRNG derived from `(seed, workerID)`, and timestamps can be anchored to a fixed `--start-time` for time-series reproducibility.
* Direct use of global `math/rand` or `time.Now()` inside presets and chaos rules is prohibited.

### Consequences

* **Positive:** Zero lock contention during random number generation; linear scalability with CPU core count; the same `--seed` produces the exact same records even when changing `--workers 1` to `--workers 8`.
* **Negative:** In Batch mode, the chaos duplicate ring buffer operates within block boundaries (it will not duplicate an event from block 1 into block 50), which is acceptable and realistic for most ingestion pipelines.
