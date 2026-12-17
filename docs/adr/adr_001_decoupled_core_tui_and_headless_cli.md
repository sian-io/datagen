## ADR 001: Decoupled Core with Charm TUI and Headless CLI

* **Status:** Proposed
* **Date:** 2026-12-16

### Context

`datagen` must support two distinct usage patterns in data engineering workflows: (1) local interactive exploration, where a responsive terminal UI makes it easy to configure presets and observe chaos metrics live; and (2) non-interactive (headless) automation inside `Makefiles`, Docker containers, and CI/CD pipelines. Coupling generation logic to the terminal UI would make the binary hard to test and unusable in automated scripts.

### Alternatives Considered

1. **Traditional CLI only (Cobra + flags):** Easy to automate, but lacks ergonomics when interactively experimenting with combinations of chaos rules, presets, and streaming rates.
2. **Interactive TUI only:** Great exploratory experience, but impossible to embed cleanly into `Makefiles` or automated backfill jobs without brittle workarounds.
3. **Independent core (`internal/engine`) with TUI (Charm) and CLI (Cobra) adapters sharing the same `Config` contract:** Supports both workflows in a single binary, with the TUI able to export the equivalent CLI command upon completion.

### Decision

Isolate all generation, chaos, telemetry, and sink writing logic under `internal/engine`, `internal/preset`, `internal/chaos`, and `internal/sink`. Build the CLI with `spf13/cobra` (`datagen run`) and the TUI with the Charm ecosystem (`huh` for the configuration wizard, `bubbletea` for the real-time metrics loop, and `lipgloss` for styling).

No UI dependencies may be imported by the core. Communication between the engine and the TUI happens exclusively through an input `Config` struct and atomic snapshot reads of `engine.Metrics` during execution. Upon completing an interactive run, the TUI prints the exact equivalent CLI command (including the `--seed` used).

### Consequences

* **Positive:** A single binary serves both manual exploration and automation; unit tests and benchmarks exercise the core directly without simulating a TTY; users can prototype in the TUI and copy-paste the generated command directly into a `Makefile`.
* **Negative:** Requires maintaining parity across CLI flags, the YAML schema, and `huh` wizard forms whenever a new configuration option is added.
