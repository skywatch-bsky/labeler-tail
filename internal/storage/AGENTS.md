# Label Persistence

Last verified: 2026-11-28

## Purpose
Store current label state and durable subscription progress together so restarting a consumer does not resume beyond uncommitted label changes.

## Contracts
- **Exposes:** `Connect`, `EnsureSchema`, `ReadCursor`, and `ProcessLabelBatch`.
- **Expects:** a reachable PostgreSQL database; initialize the schema before reading cursors or processing batches.
- `Connect` creates and pings a pgx pool. The caller owns closing a successfully returned pool.
- `ReadCursor` returns `(nil, nil)` for a host without a saved cursor and propagates database errors.
- `ProcessLabelBatch` applies every label and saves the supplied sequence for the host within one transaction. Errors return to the caller; label changes and cursor changes commit together.

## Data Invariants
- Label identity is `(src, uri, val)`, not the subscription host or CID. Positive labels upsert `cid`, `cts`, and `exp`; labels with `Neg != nil && *Neg` delete that identity.
- Cursors are keyed by the exact `labeler_host` string. Even an empty label batch saves its sequence.
- Nonempty `cts` and supplied `exp` values must parse as RFC3339; invalid timestamps fail the batch.
- `created_at` is set on insertion and retained on upsert. `exp` is stored but does not trigger automatic expiration or deletion.

## Dependencies and Boundaries
- Uses pgx transactions, Indigo label types, and `metrics` collectors.
- `consumer` supplies batches and reads cursors; `main.go` creates the pool and schema.
- Keep cursor writes in the label transaction, rather than advancing progress in the consumer separately.

## Decisions and Gotchas
- Schema initialization uses `CREATE TABLE/INDEX IF NOT EXISTS` in `postgres.go`; it does not migrate existing table definitions.
- Upserts/deletes allow replay of the same label state, but there is no sequence comparison or concurrency guard. The caller must preserve per-host ordering; do not assume multiple writers for a host are coordinated.
- Prometheus label counters and the cursor gauge are updated before commit. They are operational observations, not proof of committed database state, and can reflect a transaction that fails.
