# 05 — Error Handling

## Goal and Connection to `datagen`

One of Go's defining design choices compared to Python, Java, or TypeScript is that **there is no `try/catch`**. Errors are ordinary values returned by functions. In `datagen`, you apply this pattern across:

- `Config.Validate() error` (`internal/config/config.go`).
- Reading and unmarshaling `datagen.yaml` (`internal/config/yaml.go`).
- Disk, S3, HTTP, and Kafka write failures in sinks (`internal/sink/`).
- Propagating errors from concurrent worker pools (`internal/engine/`).

---

## 1. Errors Are Values (`error`)

In Go's standard library, `error` is a built-in single-method interface ([Spec: Errors](https://go.dev/ref/spec#Errors), [Error handling and Go](https://go.dev/blog/error-handling-and-go)):

```go
type error interface {
	Error() string
}
```

By convention, when a function can fail, `error` is always the **last return value**. On success, it returns `nil`.

```go
func (c Config) Validate() error {
	if c.Mode != "batch" && c.Mode != "stream" {
		return fmt.Errorf("invalid mode %q: expected 'batch' or 'stream'", c.Mode)
	}
	if c.Mode == "batch" && c.Rows <= 0 {
		return errors.New("rows must be greater than zero in batch mode")
	}
	if c.Chaos.DuplicateRate < 0 || c.Chaos.DuplicateRate > 1 {
		return fmt.Errorf("duplicate_rate out of range [0,1]: %v", c.Chaos.DuplicateRate)
	}
	return nil
}
```

Notice the **early return (guard clause)** style: handle each failure and return immediately. This keeps the happy path aligned to the left margin without deeply nested `if/else` blocks.

---

## 2. The `if err != nil` Pattern

Callers check errors explicitly right after invoking a fallible function:

```go
cfg, err := config.LoadYAML("datagen.yaml")
if err != nil {
	return fmt.Errorf("load config: %w", err)
}
if err := cfg.Validate(); err != nil {
	return fmt.Errorf("validate config: %w", err)
}
```

While explicit at first glance, this makes every failure path visible in the control flow — no hidden exception can jump across five stack frames unexpectedly. See [Effective Go: Errors](https://go.dev/doc/effective_go#errors).

---

## 3. Wrapping (`%w`), `errors.Is`, and `errors.As`

As an error bubbles up layers (e.g., `sink/file` → `engine` → `cli`), add context using `fmt.Errorf` with the `%w` verb:

```go
f, err := os.Open(path)
if err != nil {
	return fmt.Errorf("open config file %s: %w", path, err)
}
```

The resulting error string is human-readable (`open config file datagen.yaml: no such file or directory`) while preserving the wrapped cause for programmatic inspection:

### Sentinel Errors and `errors.Is`

```go
var ErrInvalidPreset = errors.New("unknown preset")

func NewPreset(name string) error {
	if name != "iot" && name != "ecommerce" {
		return fmt.Errorf("preset %q: %w", name, ErrInvalidPreset)
	}
	return nil
}

// In another package or test:
err := NewPreset("finance")
if errors.Is(err, ErrInvalidPreset) {
	// matches even through multiple %w wrapping layers
}
```

### Custom Error Types and `errors.As`

When an error must carry structured metadata (such as an HTTP status code from the HTTP sink), define a custom struct implementing `Error() string` and extract it with `errors.As`:

```go
type HTTPStatusError struct {
	StatusCode int
	Endpoint   string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("endpoint %s returned HTTP %d", e.Endpoint, e.StatusCode)
}

// Inspection:
var httpErr *HTTPStatusError
if errors.As(err, &httpErr) {
	fmt.Println("status:", httpErr.StatusCode)
}
```

### Aggregating Multiple Errors (`errors.Join`)

Available since Go 1.20+, `errors.Join` combines multiple errors into one (useful in `Config.Validate()` or when closing multiple resources during `Flush`/`Close`):

```go
var errs []error
if c.Rows <= 0 {
	errs = append(errs, errors.New("rows must be > 0"))
}
if c.Workers <= 0 {
	errs = append(errs, errors.New("workers must be > 0"))
}
return errors.Join(errs...) // returns nil if errs is empty
```

---

## 4. `error` vs `panic`

Go provides `panic("...")`, which immediately aborts normal execution and unwinds the stack ([Spec: Handling panics](https://go.dev/ref/spec#Handling_panics), [Defer, Panic, and Recover](https://go.dev/blog/defer-panic-and-recover)).

**Rule of thumb in Go:**
- **Always return `error`** for any expected or recoverable failure (missing file, invalid flag, network outage, malformed YAML, user input errors).
- Reserve `panic` strictly for truly unreachable programmer invariants or static initialization helpers (such as `regexp.MustCompile`).

In `datagen`, invalid user input (via CLI flags, YAML, or TUI) must never trigger a `panic`.

---

## Common Pitfalls for Beginners

- **Discarding errors with `_`:** writing `f, _ := os.Create(path)` hides disk/permission failures and causes a `nil pointer dereference` lines later.
- **Using `%v` instead of `%w` when wrapping:** `%v` formats the text but breaks the `errors.Is` / `errors.As` chain.
- **Comparing wrapped errors with `==`:** `err == os.ErrNotExist` fails once wrapped with `%w`. Always use `errors.Is(err, os.ErrNotExist)`.
- **Capitalizing or punctuating error strings:** Go convention keeps error messages lowercase with no trailing punctuation because they are frequently composed via `fmt.Errorf("context: %w", err)`.

---

## Hands-On Exercise

1. Define a sentinel error `ErrInvalidRate = errors.New("rate out of range [0, 1]")`.
2. Write `validateChaos(dupRate, lateRate, nullRate float64) error` that checks all three rates, wraps `ErrInvalidRate` with the offending field name via `%w`, and joins all errors using `errors.Join`.
3. Call `validateChaos(1.5, -0.1, 0.02)` from `main()` and verify that `errors.Is(err, ErrInvalidRate)` returns `true` and that the printed error reports both invalid fields.

---

**Navigation:** [Previous: 04 — Structs, Methods, and Struct Tags](./04-structs-methods-and-tags.md) | [Roadmap](./README.md) | [Next: 06 — Interfaces and Decoupling](./06-interfaces-and-decoupling.md)
