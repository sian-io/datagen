# 03 — Slices, Maps, and Pointers

## Goal and Connection to `datagen`

Generating millions of records per second without excessive memory churn requires understanding how Go represents collections and passes values. In `datagen`, these concepts appear directly in:

- `[]Event` and `[]ChaosRule`: chaos rule outputs and middleware chaining ([ADR 003](../adr/adr_003_domain_presets_and_chaos_middleware.md)).
- Fixed-size ring buffer in `internal/chaos/duplicate.go` (Phase 1).
- Product catalogs and device/session state tables (`iot` and `ecommerce`).
- Pointers such as `*rand.Rand` (mutable PRNG state) and `*float64` (nullable fields for `internal/chaos/corrupt.go`).

---

## 1. Arrays vs Slices

### Arrays Have Fixed Size (Part of the Type)

```go
var fixed [3]string // [3]string and [4]string are distinct types
```

Arrays are rarely used directly because their size is fixed at compile time and passing them to functions copies every element ([Spec: Array types](https://go.dev/ref/spec#Array_types)).

### Slices Are the Idiomatic Sequence Type

A **slice** (`[]T`) is a lightweight 3-word header (pointer to backing array, `len`, and `cap`) referencing a contiguous segment of an underlying array ([Spec: Slice types](https://go.dev/ref/spec#Slice_types), [Go Slices: usage and internals](https://go.dev/blog/slices-intro)):

```go
// Literal initialization
formats := []string{"ndjson", "csv", "parquet"}

// Appending elements
formats = append(formats, "stdout")

// Pre-allocating capacity with make(type, len, cap)
events := make([]string, 0, 10_000) // len=0, cap=10,000
```

Why does `make([]T, 0, cap)` matter in `datagen`?
Whenever `append` exceeds a slice's capacity (`len == cap`), Go allocates a larger backing array (typically 2x) and copies all existing elements ([Spec: Appending to and copying slices](https://go.dev/ref/spec#Appending_and_copying_slices)). Because each batch block has a known size (e.g., 10,000 rows), pre-allocating `cap = 10_000` eliminates repeated reallocations and lowers Garbage Collector overhead.

### Iterating with `for range`

```go
for idx, format := range formats {
	fmt.Println(idx, format)
}

// Ignore the index:
for _, format := range formats {
	fmt.Println(format)
}
```

### Real `datagen` Pattern: Fixed-Size Ring Buffer (`duplicate.go`)

In Phase 1 of [`docs/PLAN.md`](../PLAN.md), the duplicate chaos rule maintains a bounded ring buffer to re-emit recent events with the same `event_id`:

```go
buf := make([]string, 0, 64)
maxSize := 64
nextIdx := 0

addToRing := func(eventID string) {
	if len(buf) < maxSize {
		buf = append(buf, eventID)
		return
	}
	buf[nextIdx] = eventID
	nextIdx = (nextIdx + 1) % maxSize
}
```

With a single fixed-capacity slice (`64`), memory usage stays constant whether you generate 1,000 or 10,000,000 rows.

---

## 2. Maps (Hash Tables)

Maps associate keys with values (`map[K]V`), equivalent to Python's `dict` or Java's `HashMap` ([Spec: Map types](https://go.dev/ref/spec#Map_types), [Effective Go: Maps](https://go.dev/doc/effective_go#maps)).

```go
// Initialize with make (writing to a nil map panics!)
deviceTemp := make(map[string]float64)
deviceTemp["dev-001"] = 22.5

// Map literal
counts := map[string]int{
	"page_view":   100,
	"add_to_cart": 25,
}
```

### Checking Key Existence ("comma ok" Idiom)

Reading a missing key never errors — it returns the value type's **zero value**. To distinguish "missing key" from "present with value `0`", use the two-value lookup:

```go
temp, ok := deviceTemp["dev-999"]
if !ok {
	fmt.Println("device not registered yet")
}
```

### Deletion and Iteration Order

```go
delete(deviceTemp, "dev-001")
```

**Critical rule for `datagen`:** Go intentionally **randomizes map iteration order** (`for k, v := range m`; see [Spec: For statements with range clause](https://go.dev/ref/spec#For_range)). Never iterate over a `map` to emit events or select items when determinism is required ([ADR 002](../adr/adr_002_deterministic_partitioned_prng.md)). For deterministic ordering, store items in an indexed slice (`[]T`).

---

## 3. Pointers (`*T`, `&x`, `*p`)

In Go, **all arguments are passed by value** (copied). Modifying a parameter inside a function does not modify the caller's variable unless a pointer is passed.

Pointers pass the **memory address** of a value so another function can read or mutate the original without copying it ([Spec: Pointer types](https://go.dev/ref/spec#Pointer_types), [Spec: Address operators](https://go.dev/ref/spec#Address_operators)):

- `&x` takes the address (pointer) of `x`.
- `*T` is the type "pointer to `T`".
- `*p` dereferences `p` to access the underlying value.
- Go has **no pointer arithmetic** (unlike C/C++), preventing entire classes of memory bugs.

```go
func applyDiscount(price *float64, pct float64) {
	*price = *price * (1 - pct)
}

func main() {
	amount := 100.0
	applyDiscount(&amount, 0.10)
	// amount is now 90.0
}
```

### Two Core Uses of Pointers in `datagen`

1. **Sharing mutable state explicitly:**
   `NewBlockRNG` returns `*rand.Rand`. Every call to `rng.Float64()` mutates the PRNG's internal state. Passing `rand.Rand` by value would copy the state and yield the same number over and over.
2. **Representing optional / `null` fields (JSON and Parquet):**
   A plain `float64` always holds a number (at minimum `0.0`). To allow `internal/chaos/corrupt.go` to inject `null` into `temperature_c`, the field is typed as `*float64`:
   - `&v` serializes as `23.4`
   - `nil` serializes as `null`

```go
temp := 23.4
var tempPtr *float64 = &temp // non-null: 23.4
tempPtr = nil                // null: serializes as JSON/Parquet null
```

Always guard dereferences with `if ptr != nil` to avoid a runtime `panic` (`nil pointer dereference`).

---

## Common Pitfalls for Beginners

- **Writing to a `nil` map:** `var m map[string]int; m["a"] = 1` panics at runtime. Always initialize with `make(map[string]int)` or `map[string]int{}`.
- **Aliasing backing arrays across slices:** `sub := orig[0:5]` shares memory with `orig`; mutating `sub[0]` mutates `orig[0]`. Copy explicitly (e.g., `slices.Clone`) when duplicating or mutating an event in chaos middleware.
- **Iterating over maps in deterministic paths:** map order varies across runs. Use indexed slices instead.
- **Ignoring the return value of `append`:** always assign back (`s = append(s, item)`).

---

## Hands-On Exercise

1. Write `cloneAndCorrupt(values []float64, idx int) []float64` that clones the input slice (using `make` + `copy` or `slices.Clone`) and sets element `idx` to `0`, verifying the original slice remains unchanged.
2. Implement a capacity-3 ring buffer, push `"e1"`, `"e2"`, `"e3"`, `"e4"`, `"e5"`, and print the buffer state after each insertion.
3. Write `nullifyIf(val *float64, shouldNull bool) *float64` that returns `nil` when `shouldNull` is `true` and `val` otherwise, safely printing the result after checking `!= nil`.

---

**Navigation:** [Previous: 02 — Fundamentals, Types, and Functions](./02-fundamentals-types-and-functions.md) | [Roadmap](./README.md) | [Next: 04 — Structs, Methods, and Struct Tags](./04-structs-methods-and-tags.md)
