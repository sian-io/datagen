# Contributing

## Branching & Pull Requests

The `main` branch is protected by repository ruleset `ruleset-main-0`:

- Do not commit or push directly to `main`. Branch deletion and force-pushes are blocked.
- Create a new branch from `main` for every change (for example, `feat/...`, `fix/...`, `docs/...`, `ci/...`).
- Open a Pull Request into `main` to merge changes (`merge`, `squash`, and `rebase` are allowed).
- Use properly attributed commits with Conventional Commits titles (`feat`, `fix`, `perf`, `refactor`, `test`, `docs`, `ci`, `chore`). Unattributed changes require extra approval.

## Required CI Checks

Every Pull Request targeting `main` must pass both status checks defined in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) before it can be merged:

1. `Vet, Test, and Build` — `go mod verify`, `go vet ./...`, `go test -race -count=1 -coverprofile=coverage.out ./...`, coverage summary, and static binary build.
2. `Integration Tests (MinIO & Redpanda)` — starts `docker-compose.test.yml` and runs `go test -tags=integration -race -count=1 -v ./internal/sink/s3 ./internal/sink/kafka`.

## Local Verification

Run the unit test, vet, and build suite:

```bash
make ci
```

Run the integration tests against local Docker services:

```bash
docker compose -f docker-compose.test.yml up -d --wait
make test-integration
docker compose -f docker-compose.test.yml down -v
```
