# labeler-tail

Last verified: 2026-11-30

## Project
Repository: `github.com/skywatch-bsky/labeler-tail`. The repository rename does not change the Go module path or runtime identifiers.

Go service that stores AT Protocol labels in PostgreSQL. It resolves configured labeler DIDs, backfills their direct streams, then consumes one community relay stream. The module is `github.com/skywatch-bsky/label-consumer`. The approved toolchain pin is Go 1.27.3, including the Docker builder. Core dependencies include Indigo, Gorilla WebSocket, pgx v5, Prometheus, errgroup, and yaml.v3. The relay is a network dependency, not a Go module dependency.

## Commands
- `go build ./...` — compile all packages.
- `go vet ./...` — run static checks.
- `go test ./...` — run tests. Storage integration tests skip without `TEST_POSTGRES_DSN`.
- `docker compose up -d --wait postgres` — start the test database and wait for readiness.
- With `TEST_POSTGRES_DSN` supplied through the environment, `go test ./...` includes storage integration tests. Final verification requires these tests without skips.
- `go run .` — start the configured service. This writes to PostgreSQL and contacts labelers and the relay.
- `docker build -t label-consumer .` — build the executable and nonroot runtime image.
- `docker compose config --quiet` — validate deployment configuration without printing its DSN.

## Structure
- `main.go` — configuration, database/schema setup, adapter construction, and signal context.
- `internal/app/` — metrics listener and sequential resolve → backfill → single live stream orchestration.
- `internal/config/` — YAML DID list and environment validation.
- `internal/backoff/` — capped exponential retry delays with jitter and cancellation-aware sleep. Each worker owns its retry state.
- `internal/consumer/` — one direct-labeler backfill session. See its `AGENTS.md`.
- `internal/backfill/` — startup drains, retries, completion status, and deferral. Targeted drains reset their `MaxDrain` stall window after each persisted batch. Drains without a target keep the fixed `MaxDrain` wall-clock cap. See its `AGENTS.md`.
- `internal/relay/` — registry resolution, CBOR frames, and reconnecting live subscription. See its `AGENTS.md`.
- `internal/storage/` — additive schema, atomic label/progress/cursor writes, and adapters. See its `AGENTS.md`.
- `internal/metrics/` — globally registered Prometheus collectors.
- `labelers.yaml.example`, `docker-compose.yaml`, `Dockerfile` — operator configuration and container deployment.

## Configuration and runtime
- `LABEL_CONSUMER_CONFIG` defaults to `labelers.yaml`. The YAML file contains a nonempty bare sequence of DID strings.
- `LABEL_CONSUMER_POSTGRES_DSN` is required. `LABEL_CONSUMER_RELAY` defaults to `relay.labeler.community` and accepts a bare host only.
- `LABEL_CONSUMER_LABELERS` and `LABEL_CONSUMER_INITIAL_CURSOR` are no longer supported.
- Startup connects to PostgreSQL and initializes the schema before the app starts its metrics listener on port 9090.
- Registry resolution retries until success or cancellation. Missing or disabled DIDs produce warnings, not startup failure.
- All resolved labelers reach completed or deferred backfill status before the single live relay stream starts.
- Completed backfills persist across restarts. Deferred backfills retry on restart. Adding a DID requires a restart.
- Direct cursors use the labeler DID and endpoint together. Relay cursors remain keyed by relay host.
- Schema initialization adds `direct_labeler_cursors`. Legacy host-only cursor rows remain unchanged and never supply direct resume cursors.
- Without a scoped cursor, unfinished backfills replay from zero. Existing per-DID progress and completed backfill status remain valid.
- Direct and relay batches reject nil labels or sources that differ from the batch DID before any writes, including stale batches.
- Direct `#labels` events require explicit `seq` and `labels` fields before persistence or target completion. Missing or malformed fields fail the attempt for runner retry; an explicit empty labels array remains valid.
- Relay reading and persistence use a bounded in-memory queue and one ordered worker. Brief storage delays are absorbed; sustained queue saturation ends the session after its enqueue timeout and reconnects from saved progress. See relay context for defaults and cancellation requirements.
- Relay failures reconnect indefinitely from the saved cursor. Retry delay resets only after a session lasts at least `HealthyAfter` (default 60 seconds) and receives a pong or successfully decodes a binary frame. A handshake or elapsed time alone is not evidence of health.
- `FutureCursor` causes the next attempt to omit the cursor and start at live head. This can omit historical events.
- The per-DID sequence guard prevents stale replay from restoring negated labels. It can permanently omit labels in an overtaken gap. See storage/backfill context.

## Metrics
`/metrics` exposes `label_consumer_*` collectors. `LabelsProcessed` uses the labeler DID as its `labeler_host` value. `Connected` and `CursorValue` use connection hosts: direct endpoints during backfill, the relay host during live consumption. `Reconnects` exposes `label_consumer_reconnects_total` with the `source` label. Storage metrics update before commit and are not proof of durable state.

## Working boundaries
Keep stream framing in consumer/relay, SQL in storage, and startup order in app. Consuming packages own their interfaces. Storage adapters satisfy interfaces structurally without importing those packages. Place compile-time adapter assertions in app or tests. Preserve atomic label/progress/cursor persistence and additive schema initialization.

Use configuration names, not credential values, in documentation and diagnostics. Verify secret configuration by presence only. Keep DSNs and secret-bearing environment files out of output and version control. Verify ignore rules and provision restrictive file permissions before populating secret files. Preserve the existing Compose database credentials only as local development defaults, not production guidance.
