# Label persistence

Last verified: 2026-11-28

## Purpose
Commit label state and subscription progress together. Reject stale batches from either source so replay cannot restore a negated label.

## Contracts
- `Connect` creates and pings a pgx pool. The caller closes the pool and calls `EnsureSchema` before use.
- `ReadDirectCursor(ctx, pool, did, endpoint)` reads only the exact DID and endpoint pair. It never falls back to legacy host-only cursors.
- `ReadDirectCursor`, legacy `ReadCursor`, and `ReadRelayCursor` return `(nil, nil)` for missing rows. `ReadProgress` returns -1 for missing applied progress.
- `ProcessLabelBatch` commits label effects, per-DID applied progress, and the DID+endpoint cursor in one transaction.
- `ProcessRelayLabelBatch` commits label effects, per-DID applied progress, and the relay cursor in one transaction.
- Both paths validate every label before opening a transaction or checking applied progress. Reject nil labels and `Src` values that differ from the batch DID.
- Source validation includes positive labels, negations, and stale batches. One invalid label rejects the whole batch without changing labels, progress, or cursor.
- Both paths lock per-DID progress. They apply a batch only when its upstream sequence is strictly greater than stored progress.
- Valid stale batches skip all label writes and preserve applied progress. Their source cursor still advances in the same transaction.
- `UpdateRelayCursor` persists handled frames without configured label effects. The relay calls it for filtered labels and service frames.
- `GetBackfillStatus` returns nil when absent. `MarkBackfillComplete` records the DID, endpoint, and completed state.

## Tables and invariants
- `labels` stores current labels keyed by `(src, uri, val)`. Positive labels upsert `cid`, `cts`, and `exp`. Negations delete that identity.
- `direct_labeler_cursors` stores direct cursors keyed by `(labeler_did, endpoint)`. DIDs at a shared endpoint have separate cursors.
- `label_consumer_cursors` retains legacy host-only cursors. Direct batch writes leave these rows unchanged. `ReadCursor` remains a legacy reader.
- `relay_cursors` stores cursors keyed by relay host. Direct batches do not change relay cursors.
- `labeler_progress` stores the highest applied upstream sequence per DID. Its sequence is not the relay sequence.
- `labeler_backfill_status` stores completion per DID and its endpoint. Existing table definitions remain unchanged.
- `EnsureSchema` adds tables and indexes with `IF NOT EXISTS`. It neither changes existing definitions nor copies ambiguous legacy cursors.
- Migration preserves labels, per-DID progress, and completed backfill status. Unfinished backfills without a scoped cursor replay from zero.
- Endpoint changes select a separate direct cursor. They do not reset per-DID progress or completed backfill status.
- Empty batches still save cursors and can advance applied progress. Any transaction error rolls back labels, progress, and cursor.
- Nonempty `cts` and supplied `exp` must parse as RFC3339. `exp` storage does not cause automatic expiration.
- Upserts retain the original `created_at` timestamp.

## Accepted completeness limit
Per-DID monotonic application prioritizes negation safety over completeness.

Example: a deferred direct backfill saves upstream 10. Relay retention starts at 20, then relay delivery advances applied progress to 30. After restart, direct events 11–19 remain below applied progress. The guard skips them even if the origin still serves them. Never-negated labels in that gap can remain permanently absent. Retrying backfill does not recover them.

This affects any recoverable upstream gap overtaken by applied progress, including different origin and relay pruning schedules. Per-label version tracking was deliberately deferred. Preserve `TestDeferredBackfillGapRemainsSkippedAfterRelayProgress` as an explicit test of this accepted behavior.

## Dependencies and gotchas
Storage uses pgx, Indigo label types, and metrics. Adapters satisfy consumer-owned interfaces structurally. Keep interface assertions in app or tests to avoid import cycles.

Metrics update before commit. They can reflect failed transactions and are not durable-state evidence. Database/metric integration tests use unique keys, clean up their rows, and run serially. Set `TEST_POSTGRES_DSN` through the environment to run them against the Compose PostgreSQL service.
