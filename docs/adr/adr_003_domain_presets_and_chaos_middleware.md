## ADR 003: Opinionated Domain Presets and Chaos Injection Middleware

* **Status:** Proposed
* **Date:** 2026-12-16

### Context

Fully generic synthetic data generators driven by arbitrary schemas (e.g., JSON Schema / Faker) often produce statistically unrealistic data—unrelated IDs across events, prices disconnected from items, or sensor readings jumping randomly between extremes. Moreover, overly "clean" synthetic data fails to test the most critical production pipeline mechanisms: deduplication, late-arriving data windows, and Dead-Letter Queue (DLQ) routing.

### Alternatives Considered

1. **Generic YAML/JSON schema-driven generator:** Flexible for arbitrary tables, but requires verbose user configuration and produces independent columns lacking business or temporal coherence.
2. **Ad-hoc Python scripts per project:** Quick to start, but slow at high volumes and frequently rewritten from scratch for every new repository.
3. **Opinionated domain presets + decoupled Chaos Middleware:** Provides a focused set of realistically modeled domains (E-commerce and IoT) paired with a cross-cutting fault injection pipeline.

### Decision

Adopt **opinionated domain presets** (`ecommerce` with a Zipf-distributed catalog and session state machine; `iot` with a sensor fleet and smooth random walks) implementing a common `Generator` interface.

Separate all imperfection logic into a **Chaos Middleware** (`[]ChaosRule`) placed between the `Generator` and the `Sink`. Each rule takes an `Event` and returns `[]Event` (allowing events to be dropped, corrupted, delayed in `event_time`, or multiplied via duplication). Volume spikes are implemented by modulating the streaming engine's rate limiter.

### Consequences

* **Positive:** Ready-to-use datasets that showcase realistic aggregations, joins, funnels, and time series without complex configuration; the same chaos rules work automatically across any current or future preset.
* **Negative:** Users requiring a completely custom schema outside existing domains will need to add a new Go preset rather than merely editing a schema file.
