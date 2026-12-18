# 02 — Fundamentals, Types, and Functions

## Goal and Connection to `datagen`

This module covers everyday Go syntax: variables, numeric and temporal types, control flow, functions with multiple return values, and `defer`. In `datagen`, these fundamentals appear everywhere: `seed` as `uint64`, chaos rates as `float64`, block-generation loops, and `defer` to guarantee clean file closure and buffer flushing.

---

## 1. Variables, Constants, and Static Typing

Go is statically typed (a variable's type never changes after declaration), with concise type inference inside functions ([Spec: Short variable declarations](https://go.dev/ref/spec#Short_variable_declarations)).

Two primary ways to declare variables:

```go
// 1. Explicit declaration (valid at package level and inside functions)
var rows int64 = 100000
var preset string // omitted initializer receives the type's zero value

// 2. Short variable declaration with inference (valid ONLY inside functions)
seed := uint64(42)
dupRate := 0.02
mode := "batch"
```

Constants use `const` and are evaluated at compile time ([Spec: Constants](https://go.dev/ref/spec#Constants)):

```go
const (
	DefaultBlockSize = 10_000 // underscores improve readability of large literals
	DefaultDevices   = 100
)
```

### Unused Local Variables Are Compile-Time Errors

Declaring a local variable without using it fails compilation. To explicitly discard a return value (such as a loop index), assign it to the [blank identifier](https://go.dev/ref/spec#Blank_identifier) `_`.

---

## 2. Core Primitive Types Used in `datagen`

| Type | Typical Use in `datagen` | Notes |
| :--- | :--- | :--- |
| `int` | General counters, slice indices, `--workers` | Platform-sized (64-bit on modern systems) |
| `int64` | Total row count (`--rows`), metric counters | Explicit signed 64-bit integer |
| `uint64` | `seed` and `blockID` in PRNG (`rand.NewPCG`) | Unsigned 64-bit integer |
| `float64` | Chaos rates (`0.02`), `temperature_c`, `total_amount` | Default floating-point type in Go |
| `string` | `event_id`, `preset`, `format`, file paths | Immutable, UTF-8 encoded |
| `bool` | Control flags (e.g., paused state, compression enabled) | `true` or `false` |
| `byte` | Alias for `uint8`; write buffers and raw payloads | `[]byte` represents binary or mutable text data |

### Conversions Are Always Explicit

Go performs no implicit numeric conversions, even between `int`, `int64`, and `uint64` ([Spec: Numeric types](https://go.dev/ref/spec#Numeric_types), [Spec: Conversions](https://go.dev/ref/spec#Conversions)):

```go
blockIndex := 3
var blockID uint64 = uint64(blockIndex) // explicit conversion required
```

---

## 3. Zero Values

Go has no uninitialized variables containing garbage memory. Every variable declared without an explicit initializer starts at its **zero value** ([Spec: The zero value](https://go.dev/ref/spec#The_zero_value)):

| Type | Zero Value |
| :--- | :--- |
| Numbers (`int`, `uint64`, `float64`) | `0` |
| `bool` | `false` |
| `string` | `""` (empty string) |
| Pointers, slices, maps, interfaces, functions | `nil` |

This is particularly clean in `datagen`: an empty `ChaosConfig{}` automatically has `DuplicateRate`, `LateRate`, and `NullRate` set to `0.0` (disabled) without boilerplate initialization.

---

## 4. Control Flow

Go keeps control-flow syntax minimal: no parentheses around conditions in `if`, `for`, or `switch`, and curly braces `{}` are always required ([Effective Go: Control structures](https://go.dev/doc/effective_go#control-structures)).

### `if` (and `if` with a Short Statement)

```go
if workers <= 0 {
	workers = 1
}

// Short statement: `err` is scoped strictly to the if/else block
if err := cfg.Validate(); err != nil {
	return err
}
```

### `for` — Go's Only Loop Construct

Go has no `while` or `do-while` keywords; `for` covers every loop form ([Spec: For statements](https://go.dev/ref/spec#For_statements)):

```go
// 1. Classic three-clause loop (e.g., generating 10,000 events in a block)
for i := 0; i < blockSize; i++ {
	// ...
}

// 2. Integer range loop (Go 1.22+):
for i := range blockSize {
	_ = i
}

// 3. Condition-only ("while" style)
for running {
	// ...
}

// 4. Infinite loop (common in worker loops and streaming mode)
for {
	if done {
		break
	}
}
```

### `switch`

In Go, cases do **not** fall through by default (no `break` needed at the end of each `case`; see [Spec: Switch statements](https://go.dev/ref/spec#Switch_statements)):

```go
switch format {
case "ndjson", "jsonl":
	// comma-separated values share a single case
case "csv":
	// ...
case "parquet":
	// ...
default:
	// unsupported format
}
```

---

## 5. Functions and Multiple Return Values

Types appear **after** parameter names ([Go's Declaration Syntax](https://go.dev/blog/declaration-syntax)), and functions may return multiple values — the foundation of Go's error-handling model ([Effective Go: Multiple return values](https://go.dev/doc/effective_go#multiple-returns)):

```go
func parseRate(eventsPerSec int) (int, error) {
	if eventsPerSec <= 0 {
		return 0, fmt.Errorf("rate must be positive, got %d", eventsPerSec)
	}
	return eventsPerSec, nil
}
```

Consecutive parameters of the same type can share a single type declaration:

```go
func calcBlocks(totalRows, blockSize int64) int64 {
	if totalRows == 0 {
		return 0
	}
	return (totalRows + blockSize - 1) / blockSize
}
```

---

## 6. `defer`: Guaranteed Cleanup on Function Exit

`defer` schedules a function call to execute **immediately before the enclosing function returns**, regardless of which `return` path is taken ([Spec: Defer statements](https://go.dev/ref/spec#Defer_statements), [Defer, Panic, and Recover](https://go.dev/blog/defer-panic-and-recover)).

```go
func writeReport(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close() // guaranteed to run even if an error occurs below

	// ... write to file ...
	return nil
}
```

Key properties of `defer`:
- Multiple `defer` calls execute in **LIFO** order (last-in, first-out).
- Arguments to a deferred call are evaluated **when `defer` is registered**, not when the function exits.
- For write paths where closing or flushing can return a meaningful error (such as `bufio.Writer` or `gzip.Writer`), Module 07 shows how to check errors explicitly during `Close()`.

---

## Common Pitfalls for Beginners

- **Using `:=` at package scope:** only `var` and `const` are valid outside functions.
- **Accidental variable shadowing with `:=`:** writing `err := ...` inside an inner `if` block creates a new `err` that shadows an outer `err`.
- **Converting negative signed integers to `uint64`:** always validate `n >= 0` before calling `uint64(n)`.

---

## Hands-On Exercise

Write a small `main.go` program that:

1. Defines `calcBlocks(totalRows, blockSize int64) (int64, error)`, returning an error if `totalRows < 0` or `blockSize <= 0`, and otherwise returning the ceiling division count of blocks.
2. Tests the function with `(100_000, 10_000)` (expects `10`) and `(100_005, 10_000)` (expects `11`).
3. Includes a helper function with two `defer fmt.Println(...)` statements to verify LIFO execution order.

---

**Navigation:** [Previous: 01 — Environment, Modules, and Packages](./01-environment-modules-and-packages.md) | [Roadmap](./README.md) | [Next: 03 — Slices, Maps, and Pointers](./03-slices-maps-and-pointers.md)
