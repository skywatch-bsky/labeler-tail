# Label Consumer

Last verified: 2026-11-28

## Project
Go service that consumes AT Protocol label subscriptions and stores current labels and per-host cursors in PostgreSQL. The module is `github.com/skywatch-bsky/label-consumer`; `go.mod` requires Go 1.25.0. Core dependencies are Indigo CBOR types, Gorilla WebSocket, pgx v5, Prometheus, and errgroup.

## Commands
- `go build ./...` — compile all packages.
- `go test ./...` — run package tests; no test files currently exist.
- `go vet ./...` — run Go static checks.
- `go run .` — run against configured labelers and PostgreSQL; this writes to the database.
- `docker build -t label-consumer .` — build the static Linux executable and nonroot runtime image.

## Structure
- `main.go` — configuration, schema initialization, signal handling, and concurrent service lifecycle.
- `internal/config/` — environment parsing.
- `internal/consumer/` — subscription protocol and cursor selection; see its `AGENTS.md`.
- `internal/storage/` — schema and atomic persistence; see its `AGENTS.md`.
- `internal/metrics/` — globally registered Prometheus collectors.
- `Dockerfile`, `docker-compose.yaml` — container build and deployment setup.

## Configuration and Runtime
- `LABEL_CONSUMER_LABELERS` is required: a JSON array of nonempty host strings. The consumer constructs the `wss` URL, so supply hosts rather than full URLs.
- `LABEL_CONSUMER_POSTGRES_DSN` is required. `LABEL_CONSUMER_INITIAL_CURSOR` is optional and parsed as an `int64`.
- Startup connects to PostgreSQL and ensures the schema before starting one consumer per configured entry and the HTTP `/metrics` endpoint on port 9090.
- Consumers and the metrics server share an errgroup context. A returned error cancels peer services; no automatic reconnection loop exists.

## Working Boundaries
Keep protocol handling in `consumer`, SQL persistence in `storage`, and startup orchestration in `main.go`. Preserve atomic label/cursor persistence when changing either side of that boundary.

Use configuration names, not credential values, in documentation and diagnostics. Verify secret configuration by presence only; keep DSNs and secret-bearing environment files out of output and version control. Provision ignored secret files with restrictive permissions before populating them.
