# 06 — Interfaces and Decoupling

## Goal and Connection to `datagen`

Interfaces are the primary mechanism that makes `datagen` extensible and testable. Understanding Go interfaces unlocks the design of `internal/preset`, `internal/chaos`, `internal/sink`, and `internal/engine`.

This module covers the core contracts defined in [`docs/PLAN.md`](../PLAN.md), [ADR 001](../adr/adr_001_decoupled_core_tui_and_headless_cli.md), and [ADR 003](../adr/adr_003_domain_presets_and_chaos_middleware.md):

- `Generator`: produces domain-specific events (`iot`, `ecommerce`).
- `ChaosRule`: maps a single `Event` to `[]Event` (duplicate, delay, corrupt, or drop).
- `Sink`: writes events to any target (`ndjson`, `csv`, `parquet`, `stdout`, `s3`, `http`, `kafka`).

---

## 1. Implicit Interfaces (Static Structural Typing)

In Java or TypeScript, types declare conformance explicitly (`class IoTGenerator implements Generator`).
In Go, **there is no `implements` keyword**. A type satisfies an interface automatically as soon as it implements all required methods — checked statically at compile time ([Spec: Interface types](https://go.dev/ref/spec#Interface_types), [Spec: Implementing an interface](https://go.dev/ref/spec#Implementing_an_interface)).

```go
package sink

type Event struct {
	EventID string
	Payload []byte
}

// Contract implemented by every output target (file, stdout, HTTP, Kafka)
type Sink interface {
	Write(event Event) error
	Flush() error
	Close() error
}
```

Any struct providing `Write(Event) error`, `Flush() error`, and `Close() error` automatically satisfies `Sink`:

```go
type MemorySink struct {
	Events []Event
}

func (m *MemorySink) Write(e Event) error {
	m.Events = append(m.Events, e)
	return nil
}

func (m *MemorySink) Flush() error { return nil }
func (m *MemorySink) Close() error { return nil }
```

`MemorySink` never mentions `Sink`, yet can be passed anywhere a `Sink` is expected. This makes in-memory test doubles trivial for unit-testing `internal/engine` without disk I/O or Kafka.

### Compile-Time Interface Assertion

To verify at compile time that a type stays compliant across refactors, use the standard blank assignment idiom ([Effective Go: Interface checks](https://go.dev/doc/effective_go#blank_implements)):

```go
var _ Sink = (*MemorySink)(nil)
```

If `Sink` changes and `MemorySink` falls out of sync, the compiler rejects the build immediately on that line.

---

## 2. The Three Core Contracts in `datagen`

[ADR 003](../adr/adr_003_domain_presets_and_chaos_middleware.md) connects `Generator`, `ChaosRule`, and `Sink` into a clean pipeline:

```go
// 1. Domain preset: accepts *rand.Rand and now to preserve determinism
type Generator interface {
	Next(rng *rand.Rand, now time.Time) Event
}

// 2. Chaos rule: transforms 1 event into 0, 1, or N events
type ChaosRule interface {
	Apply(event Event, rng *rand.Rand) []Event
}

// 3. Output destination
type Sink interface {
	Write(event Event) error
	Flush() error
	Close() error
}
```

### Chaining `[]ChaosRule` in a Pipeline (`internal/chaos/pipeline.go`)

Because every fault injector satisfies `ChaosRule`, the middleware chains any number of rules without knowing their concrete types:

```go
type Pipeline struct {
	rules []ChaosRule
}

func NewPipeline(rules ...ChaosRule) *Pipeline {
	return &Pipeline{rules: rules}
}

func (p *Pipeline) Apply(event Event, rng *rand.Rand) []Event {
	current := []Event{event}
	for _, rule := range p.rules {
		next := make([]Event, 0, len(current))
		for _, ev := range current {
			out := rule.Apply(ev, rng)
			next = append(next, out...)
		}
		current = next
		if len(current) == 0 {
			break // event dropped
		}
	}
	return current
}
```

Notice how composable this design is:
- A no-op pass returns `[]Event{event}`.
- `DuplicateRule` returns `[]Event{event, duplicate}`.
- A drop rule returns `nil` (empty slice).
- `Pipeline` itself satisfies `ChaosRule`.

---

## 3. Dependency Injection Without Frameworks

Go favors explicit constructor/function parameter injection over reflection-based DI containers:

```go
// The engine depends only on interfaces, never on concrete presets or sinks
func RunBatch(cfg config.Config, gen Generator, chaos ChaosRule, out Sink) error {
	// ...
}
```

Direct benefits for `datagen`:
1. **True decoupling (ADR 001):** `internal/engine` does not care whether `Sink` writes local NDJSON, Parquet to S3, or appends to a test slice.
2. **Fast unit tests:** test the entire engine in milliseconds with `MemorySink`.
3. **Determinism enforcement (`PLAN.md`):** passing `*rand.Rand` and `now time.Time` explicitly into `Next` and `Apply` eliminates hidden dependencies on global RNG state or `time.Now()`.

---

## 4. `any` (Empty Interface) and Type Assertions

The empty interface (`interface{}`, aliased as `any` since Go 1.18) accepts **any** type.

Avoid overusing `any`, as it bypasses static type checking. When you genuinely need to inspect the concrete type inside an interface (for example, unpacking `Event.Data any` before writing typed Parquet records), use a safe [type assertion](https://go.dev/ref/spec#Type_assertions) or [type switch](https://go.dev/ref/spec#Type_switches):

```go
// Safe type assertion ("comma ok" prevents panics)
iotRec, ok := event.Data.(IoTRecord)
if !ok {
	return fmt.Errorf("expected IoTRecord, got %T", event.Data)
}

// Type switch (clean dispatch across multiple presets)
switch rec := event.Data.(type) {
case IoTRecord:
	// write IoT schema
case EcommerceRecord:
	// write E-commerce schema
default:
	return fmt.Errorf("unsupported record type: %T", rec)
}
```

---

## 5. Idiomatic Interface Guidelines

- **"The bigger the interface, the weaker the abstraction"** (classic Go proverb). Keep interfaces small (1–3 methods; see [Effective Go: Interfaces](https://go.dev/doc/effective_go#interfaces)).
- **Accept interfaces, return structs:** functions should take `Sink`, while constructors like `NewNDJSONSink(...)` can return `*NDJSONSink` (see [Effective Go: Generality](https://go.dev/doc/effective_go#generality)).
- **Define interfaces near the consumer** when possible to keep dependency graphs clean.

---

## Common Pitfalls for Beginners

- **Pointer vs value method sets:** if `Write` has a pointer receiver `(m *MemorySink)`, then `*MemorySink` implements `Sink`, whereas `MemorySink` (non-pointer value) does **not** ([Spec: Method sets](https://go.dev/ref/spec#Method_sets)). Pass `&MemorySink{}`.
- **Unchecked type assertions:** `v := x.(IoTRecord)` panics if `x` holds another type. Always use `v, ok := x.(IoTRecord)`.
- **Premature interfaces:** do not create an interface for every struct. Introduce an interface when there are multiple real implementations (`Generator`, `ChaosRule`, `Sink`) or a concrete testing seam.

---

## Hands-On Exercise

1. Define `Event` (`ID string`, `Value int`) and interface `ChaosRule` with `Apply(e Event) []Event`.
2. Implement two concrete rules:
   - `DuplicateEven`: duplicates events whose `Value` is even.
   - `DropNegative`: drops events with `Value < 0` (returns `nil`).
3. Implement `Pipeline` chaining `[]ChaosRule` and run values `(-1, 1, 2, 3, 4)` through both rules.
4. Add `var _ ChaosRule = (*Pipeline)(nil)` to verify interface conformance at compile time.

---

**Navigation:** [Previous: 05 — Error Handling](./05-error-handling.md) | [Roadmap](./README.md) | [Next: 07 — I/O, Formats, Time, and PRNG](./07-io-formats-time-and-prng.md)
