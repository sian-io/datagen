# `datagen`

[![CI](https://github.com/sian-io/datagen/actions/workflows/ci.yml/badge.svg)](https://github.com/sian-io/datagen/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A synthetic data generator in Go featuring an **interactive TUI** and a **headless CLI**, designed to test data pipelines and architectures with statistical realism, determinism, and configurable fault injection (chaos engineering).

<p align="center">
  <img src="docs/assets/stream-demo.gif" alt="datagen live streaming TUI dashboard with chaos telemetry and volume spike" width="900">
</p>

---

## Why `datagen`?

When building data engineering projects (lakehouses, streaming pipelines, Medallion architectures), creating realistic test datasets often consumes valuable time and distracts from core data processing. `datagen` solves this by providing:

* **TUI-decoupled core:** Configure interactively in the terminal (Charm: Bubble Tea, Huh, and Lip Gloss) or run automated jobs via CLI flags and YAML in `Makefiles`, CI pipelines, and containers.
* **Realistic domain presets:** Coherent **E-commerce** events (session funnels with consistent IDs and Zipf distribution) and **IoT** telemetry (time-series data with gradual random walks).
* **Configurable chaos injection:** Simulate duplicates, late-arriving data, unexpected null fields, malformed payloads, and sudden volume spikes to validate idempotency, watermarks, and Dead-Letter Queues (DLQ).
* **Batch and streaming in a single binary:** Generate millions of rows in `NDJSON`, `CSV`, or `Parquet` (local filesystem or S3/MinIO) or emit continuous event streams to `stdout`, `HTTP`, or `Kafka`.
* **Determinism via `--seed`:** The same seed reproduces the exact same dataset and injected faults, regardless of worker count.

---

## Architecture

```mermaid
flowchart TD
    TUI["TUI (Huh + Bubble Tea)"] --> Config["Config"]
    CLI["CLI / YAML (Cobra)"] --> Config
    Config --> Engine["Core Engine (Worker Pool + Per-Block PCG)"]
    Engine --> Presets["Domain Presets (ecommerce, iot)"]
    Presets --> Chaos["Chaos Middleware (dup, late, null, corrupt, spike)"]
    Chaos --> Batch["Batch Sinks (NDJSON, CSV, Parquet → Local, S3, MinIO)"]
    Chaos --> Stream["Streaming Sinks (stdout, HTTP micro-batch, Kafka)"]
```

---

## Installation & Build

Prerequisites: **Go 1.27+** (required for `encoding/json/v2`).

```bash
git clone https://github.com/your-username/datagen.git
cd datagen
make build
```

The compiled binary will be available at `./bin/datagen`.

---

## Quick Start

### 1. Interactive Mode (TUI)

Run without subcommands to launch the interactive wizard and live metrics dashboard:

```bash
datagen
```

Upon completion, the TUI prints the exact equivalent CLI command (including the `--seed` used) for easy reproduction in scripts and `Makefiles`.

### 2. Batch Mode (Parquet on MinIO/S3 with Chaos)

```bash
datagen run \
  --mode batch \
  --preset iot \
  --rows 1000000 \
  --format parquet \
  --compression zstd \
  --output s3://raw-zone/iot/readings.parquet \
  --s3-endpoint http://localhost:9000 \
  --seed 20261216 \
  --chaos-dup-rate 0.02 \
  --chaos-late-rate 0.05 \
  --chaos-late-max-delay 45m \
  --chaos-null-rate 0.01
```

### 3. Streaming Mode (Kafka with Volume Spikes)

```bash
datagen run \
  --mode stream \
  --preset ecommerce \
  --rate 500 \
  --duration 10m \
  --sink kafka \
  --kafka-brokers localhost:9092 \
  --kafka-topic ecommerce.events.raw \
  --seed 42 \
  --chaos-dup-rate 0.03 \
  --chaos-spike-every 2m \
  --chaos-spike-mult 4 \
  --chaos-spike-dur 15s
```

### 4. Declarative Configuration (`datagen.yaml`)

```yaml
mode: batch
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
```

```bash
datagen run --config datagen.yaml
```

---

## Available Presets

| Preset | Description | Key Fields |
| :--- | :--- | :--- |
| `ecommerce` | Session funnel (`page_view` → `add_to_cart` → `checkout_started` → `purchase_completed`) with a Zipf-distributed catalog and referential consistency. | `event_id`, `event_type`, `event_time`, `user_id`, `session_id`, `order_id`, `product_id`, `total_amount` |
| `iot` | Sensor fleet emitting time-series data with a smooth random walk and daily sinusoidal cycle. | `event_id`, `device_id`, `sensor_type`, `event_time`, `temperature_c`, `humidity_pct`, `vibration_mm_s`, `battery_pct` |

---

## Documentation

* [`CONTRIBUTING.md`](CONTRIBUTING.md) — Branch protection (`main` requires pull requests from feature branches), Conventional Commits, and required CI checks (`Vet, Test, and Build` and `Integration Tests (MinIO & Redpanda)`).
* [`docs/PLAN.md`](docs/PLAN.md) — Phased implementation plan and acceptance criteria.
* [`docs/adr/adr_001_decoupled_core_tui_and_headless_cli.md`](docs/adr/adr_001_decoupled_core_tui_and_headless_cli.md) — Decoupled core with Charm TUI and headless CLI.
* [`docs/adr/adr_002_deterministic_partitioned_prng.md`](docs/adr/adr_002_deterministic_partitioned_prng.md) — Concurrent determinism via block-partitioned PRNG.
* [`docs/adr/adr_003_domain_presets_and_chaos_middleware.md`](docs/adr/adr_003_domain_presets_and_chaos_middleware.md) — Domain presets and chaos injection pipeline.

---

## Testing & Benchmarks

```bash
make ci                # Lint (go vet), race-enabled tests, and static binary build
make test              # Unit tests, determinism (golden tests), and chaos statistical tests
make test-integration  # S3/MinIO and Kafka/Redpanda integration tests (requires docker-compose.test.yml)
make bench             # Throughput (events/s) and memory allocation benchmarks
```

To start and tear down the integration test services locally:

```bash
docker compose -f docker-compose.test.yml up -d --wait
make test-integration
docker compose -f docker-compose.test.yml down -v
```
