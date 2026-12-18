# 01 — Environment, Modules, and Packages

## Goal and Connection to `datagen`

Before writing domain logic, you need to understand how Go organizes source files, manages dependencies, and compiles binaries. In `datagen`, these mechanics directly govern:

- The directory layout (`cmd/datagen` and `internal/...`) specified in Phase 1 of [`docs/PLAN.md`](../PLAN.md).
- The strict decoupling boundary in [ADR 001](../adr/adr_001_decoupled_core_tui_and_headless_cli.md) (core packages never import CLI or TUI packages).
- Single static binary builds with zero C dependencies (`CGO_ENABLED=0`).

---

## 1. How Go Compiles and Runs Code

Go is a **compiled**, **statically typed** language. Unlike Python or Node.js, there is no runtime interpreter required on the target host: `go build` produces a standalone native executable. See [How to Write Go Code](https://go.dev/doc/code) for the official toolchain walkthrough.

Essential commands from the standard Go toolchain:

| Command | Purpose |
| :--- | :--- |
| `go mod init <module>` | Initializes a new module (`go.mod`). |
| `go mod tidy` | Downloads imported dependencies and prunes unused ones. |
| `go run ./cmd/datagen` | Compiles to a temporary location and runs immediately (convenient during development). |
| `go build -o ./bin/datagen ./cmd/datagen` | Compiles an executable binary to the specified path. |
| `go test ./...` | Runs all tests across all packages in the module. |
| `go vet ./...` | Official static analyzer that catches common mistakes (e.g., mismatched `fmt.Printf` verbs, copied locks). |
| `gofmt -w .` | Formats all `.go` files according to the canonical Go style. |

### What Does `CGO_ENABLED=0` Mean?

By default, Go can link against C libraries via CGO (for example, legacy C-based Kafka or Parquet bindings). However, CGO requires a C compiler toolchain at build time and produces binaries dynamically linked against the host `libc` (see [C? Go? Cgo!](https://go.dev/blog/cgo)).

Rule 1 of [`docs/PLAN.md`](../PLAN.md) mandates **Pure Go (`CGO_ENABLED=0`)**:

```bash
CGO_ENABLED=0 go build -o ./bin/datagen ./cmd/datagen
```

With `CGO_ENABLED=0`, the compiled binary is fully self-contained and runs inside minimal container images such as `gcr.io/distroless/static-debian12` (Phase 3).

---

## 2. Modules (`go.mod` and `go.sum`)

A **module** is Go's unit of dependency management and versioning (comparable to `pyproject.toml` or `package.json`). It lives in `go.mod` at the repository root:

```text
module github.com/your-username/datagen

go 1.27

require (
    github.com/spf13/cobra v1.8.1
)
```

- `module ...`: defines the import path prefix for all internal packages in this repository.
- `go 1.27`: minimum Go language version (required for `encoding/json/v2`, introduced in Go 1.27, and `math/rand/v2`, introduced in Go 1.22).
- `go.sum`: automatically maintained cryptographic checksums for all dependencies to guarantee reproducible builds (analogous to `package-lock.json` or `uv.lock`).

Reference: [Go Modules Reference](https://go.dev/ref/mod) and [`go.mod` file reference](https://go.dev/doc/modules/gomod-ref).

---

## 3. Packages and Imports

In Go, **every directory is a package** (`package`). Every `.go` file begins with a package declaration ([Spec: Packages](https://go.dev/ref/spec#Packages)):

```go
package config
```

Core rules:
1. All `.go` files in the same directory must declare the **same** package name (except external test packages using `package config_test`).
2. An executable entry point must declare `package main` and define `func main()`.
3. Unused imports are **compile-time errors**, not warnings.
4. Circular imports (package A imports B while B imports A) are **forbidden by the compiler**.

Minimal `main.go`:

```go
package main

import "fmt"

func main() {
	fmt.Println("datagen ready")
}
```

Importing an internal package uses the full module path from `go.mod`:

```go
import (
	"fmt"

	"github.com/your-username/datagen/internal/config"
)
```

---

## 4. Visibility: Uppercase vs Lowercase

Go has no `public`, `private`, or `protected` keywords. Visibility is determined strictly by the **first letter** of an identifier (function, struct, field, constant, or variable) — see [Spec: Exported identifiers](https://go.dev/ref/spec#Exported_identifiers):

- **Starts with an UPPERCASE letter:** exported (accessible from other packages).
- **Starts with a lowercase letter:** unexported / package-private (accessible only within the same package directory).

```go
package engine

// NewBlockRNG is exported (other packages can call engine.NewBlockRNG).
func NewBlockRNG(seed uint64, blockID uint64) { /* ... */ }

// defaultBlockSize is unexported (visible only inside package engine).
const defaultBlockSize = 10_000
```

This rule also applies to struct fields. If a field starts with a lowercase letter, reflection-based libraries like `encoding/json/v2`, YAML, and `parquet-go` **cannot read or populate it** (and `encoding/json/v2` rejects `json` tags on unexported fields other than `json:"-"`).

---

## 5. Project Layout: `cmd/` and `internal/`

`datagen` follows the standard Go repository layout (see [Organizing a Go module](https://go.dev/doc/modules/layout)):

```text
datagen/
├── go.mod
├── go.sum
├── Makefile
├── cmd/
│   └── datagen/
│       └── main.go          # Thin entry point (delegates to cli/tui)
└── internal/
    ├── config/              # Configuration structs, validation, YAML loader
    ├── engine/              # Worker pool, streaming engine, PRNG, metrics
    ├── preset/              # Domain generators (iot, ecommerce)
    ├── chaos/               # Fault injection middleware
    ├── sink/                # Output targets (file, stdout, s3, http, kafka)
    ├── cli/                 # Commands and flags (Cobra)
    └── tui/                 # Interactive terminal UI (Charm)
```

### Why Is `internal/` Special?

`internal/` is not merely a naming convention — **it is enforced by the Go compiler** ([`go` command: Internal packages](https://pkg.go.dev/cmd/go#hdr-Internal_packages)). Any package under `internal/` can only be imported by code rooted at the parent of the `internal/` directory (i.e., within `datagen` itself). External modules cannot depend on your private implementation details.

In addition, Rule 2 of [`docs/PLAN.md`](../PLAN.md) enforces a one-way internal dependency graph:

```text
cmd/datagen ──► internal/cli ──┐
                               ├──► internal/config ◄── internal/engine
cmd/datagen ──► internal/tui ──┘                        ├──► internal/preset
                                                        ├──► internal/chaos
                                                        └──► internal/sink
```

Dependencies flow in one direction only: `cli` and `tui` depend on `engine` and `config`, while `engine`, `preset`, `chaos`, and `sink` **never** import `cli` or `tui`.

---

## Common Pitfalls for Beginners

- **Mismatched directory and package names:** although technically allowed, always match them (`internal/chaos` → `package chaos`).
- **Putting application logic in `package main`:** makes unit testing and decoupling difficult. Keep `cmd/datagen/main.go` minimal.
- **Forgetting to capitalize exported symbols:** if `internal/cli` cannot see `config.validate()`, check whether it should be `Validate()`.

---

## Hands-On Exercise

In a temporary directory outside the repository (e.g., `/tmp/go-study-01`):

1. Initialize a module: `go mod init study/mod01`.
2. Create `internal/greeting/greeting.go` containing:
   - an exported function `Message(name string) string`
   - an unexported helper `format(name string) string`
3. Create `cmd/app/main.go` importing `study/mod01/internal/greeting` and printing `greeting.Message("datagen")`.
4. Attempt to call `greeting.format("datagen")` from `main.go` and inspect the compiler error.
5. Run `go run ./cmd/app`, `go vet ./...`, and `CGO_ENABLED=0 go build -o ./app ./cmd/app`.

---

**Navigation:** [Roadmap](./README.md) | [Next: 02 — Fundamentals, Types, and Functions](./02-fundamentals-types-and-functions.md)
