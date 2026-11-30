# Startup labeler backfill

Last verified: 2026-11-30

## Purpose
Retrieve retained origin history before one live relay subscription starts. Bound failed drain attempts so one labeler does not block live consumption indefinitely.

## Contracts
- `Run` accepts resolved labelers, a store, a session factory, retry configuration, and injectable sleep.
- `Store` exposes `GetBackfillStatus`, `MarkBackfillComplete`, and `ReadDirectCursor(ctx, did, endpoint)`. Sessions expose `Run(ctx)`.
- Run labelers concurrently. Each labeler owns its retry state. Each session uses the consumer-owned label store interface.
- Skip a DID with completed status, even if its endpoint changed.
- Before each attempt, read the cursor for the exact DID and endpoint pair. Only that cursor can satisfy the target shortcut.
- If that cursor reaches a known target, record completion without a connection.
- Otherwise create a fresh session per attempt. Use `InitialCursor=0`, the resolved DID/endpoint, and the registry target.
- A durable DID+endpoint cursor takes precedence over the initial cursor. Resume failed drains instead of discarding saved progress.
- Legacy host-only cursors cannot satisfy the target or resume a session. Without a scoped cursor, unfinished backfills replay from zero.
- Normalize zero configuration to `MaxDrain=30m` and `IdleTimeout=60s`. Allow at most three attempts per labeler.
- For a known target, reset the attempt's `MaxDrain` stall window after each persisted batch. This watchdog detects absence of persisted batches, not origin-stream idleness. Stale batches also reset the window because they advance the source cursor during replay.
- Without a target, keep the fixed `MaxDrain` wall-clock cap. Progress does not extend this cap. Idle completes the drain only when no target exists.
- A known target requires a persisted crossing batch. Idle below the target fails. Cancel the attempt context on every exit path.
- Record completion after success. After exhausted attempts, warn and defer without failing the whole phase.
- Retry deferred DIDs on process restart. Completed DIDs remain complete. Adding a DID requires a restart.

## Invariants
- App waits for every resolved DID to finish or defer before starting the single live relay stream.
- Only parent cancellation aborts the whole backfill phase. Attempt deadlines count as failures, not parent cancellation.
- Labels, per-DID applied progress, and the DID+endpoint cursor commit atomically through storage.
- Invalid batch sources fail without changing labels, progress, or cursor. Source validation also applies to stale batches.
- Status/cursor/completion database calls use the parent context, not the attempt deadline. The complete startup phase has no strict wall-clock bound.

## Accepted completeness limit
A batch applies only above stored per-DID progress. This prevents stale origin replay from restoring labels that the relay negated.

A deferred backfill can save upstream 10 before failing. The relay's retained history can start at 20 and advance applied progress to 30. On restart, the origin may still serve events 11–19. The guard skips those events because their sequences are below applied progress. Never-negated labels in that gap can remain permanently absent. Retrying the backfill does not recover them.

This applies to any recoverable upstream gap overtaken by applied progress, not only events the origin pruned. Different origin/relay pruning schedules can create such gaps. Per-label version tracking could improve completeness later, but the approved implementation deliberately defers it.

Warnings must distinguish retry from recovery: the drain retries on restart, but events at or below applied progress cannot recover through replay. Preserve the storage test `TestDeferredBackfillGapRemainsSkippedAfterRelayProgress`.

## Gotchas
- A continuously active stream never reaches an idle timeout. Without a target the wall-clock deadline stops it; with a target, persisted batches keep the stall watchdog alive.
- A nil registry target does not mean sequence zero. It changes completion from a sequence boundary to an idle condition.
- The relay registry supplies the endpoint. This package uses the relay's resolved type without owning registry or live-stream code.
