# 04 — Structs, Methods, and Struct Tags

## Goal and Connection to `datagen`

Go has no `class` keyword and no type inheritance. Data modeling and behavior are built from **structs**, **methods**, and **composition**. In `datagen`, you use these features to:

- Define `Config`, `OutputConfig`, and `ChaosConfig` along with `Validate() error` (`internal/config/config.go`).
- Model `Event` and strongly typed records such as `IoTRecord` and `EcommerceRecord` (`internal/preset/`, `internal/sink/file/parquet.go`).
- Map Go struct fields directly to JSON (`ndjson`), YAML (`datagen.yaml`), and Parquet schemas via **struct tags**.

---

## 1. Defining and Instantiating Structs

A `struct` groups related fields into a single composite type ([Spec: Struct types](https://go.dev/ref/spec#Struct_types)):

```go
package config

import "time"

type OutputConfig struct {
	Format      string `yaml:"format"`
	Compression string `yaml:"compression"`
	Target      string `yaml:"target"`
}

type ChaosConfig struct {
	DuplicateRate float64       `yaml:"duplicate_rate"`
	LateRate      float64       `yaml:"late_rate"`
	LateMaxDelay  time.Duration `yaml:"late_max_delay"`
	NullRate      float64       `yaml:"null_rate"`
}

type Config struct {
	Mode    string       `yaml:"mode"`
	Preset  string       `yaml:"preset"`
	Rows    int64        `yaml:"rows"`
	Seed    uint64       `yaml:"seed"`
	Workers int          `yaml:"workers"`
	Output  OutputConfig `yaml:"output"`
	Chaos   ChaosConfig  `yaml:"chaos"`
}
```

Always instantiate structs with named fields (omitted fields receive their zero values):

```go
cfg := Config{
	Mode:    "batch",
	Preset:  "iot",
	Rows:    100_000,
	Seed:    42,
	Workers: 4,
	Output: OutputConfig{
		Format: "ndjson",
		Target: "./tmp/iot.ndjson",
	},
}
```

---

## 2. Idiomatic Constructors (`New...`)

Go does not have special constructor syntax. By convention, packages provide `NewXxx(...)` or `DefaultXxx()` functions that return a properly initialized struct ([Effective Go: Constructors and composite literals](https://go.dev/doc/effective_go#composite_literals)):

```go
package config

import "runtime"

func DefaultConfig() Config {
	return Config{
		Mode:    "batch",
		Preset:  "iot",
		Rows:    100_000,
		Workers: runtime.NumCPU(),
		Output: OutputConfig{
			Format: "ndjson",
		},
	}
}
```

---

## 3. Methods: Value Receivers vs Pointer Receivers

A method is a function with a **receiver** parameter declared before the method name ([Spec: Method declarations](https://go.dev/ref/spec#Method_declarations)):

```go
// Value receiver: receives a copy of c (cannot mutate the caller's struct)
func (c Config) IsBatch() bool {
	return c.Mode == "batch"
}

// Pointer receiver: receives the address of c (can mutate c in place)
func (c *Config) ApplyDefaults() {
	if c.Workers <= 0 {
		c.Workers = runtime.NumCPU()
	}
}
```

### Choosing Between Pointer Receiver (`*T`) and Value Receiver (`T`)

Use a **pointer receiver** (`*T`) when:
1. The method mutates receiver state (e.g., `ApplyDefaults()`, advancing a ring buffer in `DuplicateRule`, updating IoT sensor state).
2. The struct is large enough that copying it on every call is undesirable.
3. The struct contains non-copyable synchronization primitives (e.g., `sync.Mutex` or `atomic.Int64`, as in `engine.Metrics`).

Use a **value receiver** (`T`) for small, immutable value types (e.g., `time.Time` or pure read-only helpers on small structs). When in doubt, keep receiver types consistent across all methods of a given struct (preferring pointer receivers if any method mutates state). See [Effective Go: Pointers vs. Values](https://go.dev/doc/effective_go#pointers_vs_values).

---

## 4. Composition (Struct Embedding) Instead of Inheritance

Go achieves code reuse by embedding one struct inside another without naming the field ([Effective Go: Embedding](https://go.dev/doc/effective_go#embedding)):

```go
type BaseEvent struct {
	EventID    string    `json:"event_id"`
	EventTime  time.Time `json:"event_time"`
	IngestedAt time.Time `json:"ingested_at"`
}

type IoTRecord struct {
	BaseEvent // promoted fields are directly accessible on IoTRecord
	DeviceID     string   `json:"device_id" parquet:"device_id"`
	SensorType   string   `json:"sensor_type" parquet:"sensor_type"`
	TemperatureC *float64 `json:"temperature_c" parquet:"temperature_c,optional"`
	HumidityPct  *float64 `json:"humidity_pct" parquet:"humidity_pct,optional"`
}
```

With embedding, you can access `rec.EventID` directly (or explicitly via `rec.BaseEvent.EventID`), avoiding rigid class hierarchies.

---

## 5. Struct Tags (`json`, `yaml`, `parquet`)

Struct tags are raw string literals enclosed in backticks (`` `...` ``) attached to struct fields ([Spec: Struct types](https://go.dev/ref/spec#Struct_types)). They do not change memory layout, but serialization libraries read them via reflection ([The Laws of Reflection](https://go.dev/blog/laws-of-reflection)). See [`encoding/json/v2`](https://pkg.go.dev/encoding/json/v2) for the full `json` tag specification.

A single field in `datagen` can declare tags for multiple formats simultaneously:

```go
type EcommerceRecord struct {
	EventID     string    `json:"event_id"            parquet:"event_id"`
	EventType   string    `json:"event_type"          parquet:"event_type"`
	EventTime   time.Time `json:"event_time"          parquet:"event_time"`
	UserID      string    `json:"user_id"             parquet:"user_id"`
	SessionID   string    `json:"session_id"          parquet:"session_id"`
	OrderID     *string   `json:"order_id,omitempty"  parquet:"order_id,optional"`
	ProductID   string    `json:"product_id"          parquet:"product_id"`
	TotalAmount *float64  `json:"total_amount"        parquet:"total_amount,optional"`
}
```

Common tag options:
- `json:"event_id"`: maps `EventID` to snake_case `event_id` in JSON.
- `json:"order_id,omitempty"`: omits the key when the value would encode as JSON `null`, `""`, `{}`, or `[]` (useful for `*string` when `nil` or empty).
- `json:"event_time,omitzero"`: omits the key when the Go value is zero (or `IsZero()` returns `true`, such as `time.Time{}`).
- `json:"-"`: excludes the field from serialization entirely (useful for internal metadata such as `BlockID` or `Index` used only when sorting determinism test outputs).
- `yaml:"duplicate_rate"`: maps directly to keys in `datagen.yaml`.
- `parquet:"temperature_c,optional"`: defines the Parquet column name and marks it nullable in `parquet-go`.

---

## Common Pitfalls for Beginners

- **Unexported field with struct tags:** `deviceID string \`json:"device_id"\`` triggers a **runtime error** in `encoding/json/v2` (unexported fields may only use `json:"-"`), and is silently ignored by YAML and `parquet-go`. Every serialized field must be exported (start with an uppercase letter).
- **Malformed tag spacing:** write `` `json:"event_id"` `` with no space after the colon. Writing `` `json: "event_id"` `` silently breaks parsing (`go vet` catches this).
- **Mutating inside a value receiver:** setting `c.Workers = 4` inside `func (c Config) ...` mutates a local copy that is discarded on return.

---

## Hands-On Exercise

1. Define an `IoTRecord` struct with `EventID string`, `DeviceID string`, `EventTime time.Time`, `TemperatureC *float64`, and an internal `BlockID uint64` field tagged `json:"-"`.
2. Instantiate two records: one with `TemperatureC` pointing to `24.5`, and another with `TemperatureC = nil`.
3. Serialize both using `json.Marshal` (from `encoding/json/v2`) and print the output. Confirm that `nil` encodes as `null` and `BlockID` is omitted.

---

**Navigation:** [Previous: 03 — Slices, Maps, and Pointers](./03-slices-maps-and-pointers.md) | [Roadmap](./README.md) | [Next: 05 — Error Handling](./05-error-handling.md)
