# Direct labeler backfill session

Last verified: 2026-11-30

## Purpose
Drain one labeler's history without advancing a cursor beyond uncommitted label changes. The backfill runner owns retries and deadlines.

## Contracts
- `Consumer.Run(ctx)` runs one subscription session through `wss://<host>/xrpc/com.atproto.label.subscribeLabels`.
- Supply a bare `Host`, the resolved `LabelerDID`, and a `Store`. SQL belongs in storage, not this package.
- `Store` exposes `ReadDirectCursor(ctx, labelerDID, endpoint)` and `ProcessLabelBatch`. Each batch includes the endpoint, DID, upstream sequence, and labels.
- `OnProgress(seq)` is optional. Call it after each successful `ProcessLabelBatch`, including a batch whose cursor advances while storage skips stale labels.
- Before dialing, read the durable cursor for the exact DID and endpoint pair. It takes precedence over `InitialCursor`. Log the resolved cursor value, not its pointer address.
- If neither exists, use `cursor=0` for retained replay. Legacy host-only cursors never supply a fallback.
- Process each binary CBOR batch synchronously before reading another frame; the bounded relay queue does not apply to direct backfills.
- Direct `#labels` CBOR envelopes must explicitly contain integer `seq` and array `labels` fields. Missing or malformed fields fail decoding before any store call or target-completion check, leaving cursor and progress unchanged for runner retry.
- An explicitly present empty labels array is valid and follows normal persistence and target-completion rules. Skip unknown envelope fields for compatibility.
- With `TargetSeq`, persist the crossing batch before returning success when its sequence reaches or exceeds the target.
- Before each read, apply `IdleTimeout` when positive. A timeout succeeds only without a target. A timeout below a known target fails.
- A nil `Dialer` uses the default WebSocket dialer. Tests inject a dialer that trusts their TLS server.

## Invariants
- Storage commits labels, per-DID applied progress, and the DID+endpoint cursor together. A valid stale batch still saves its cursor.
- Storage rejects nil labels and sources that differ from `LabelerDID`, including stale batches. Rejection leaves labels, progress, and cursor unchanged.
- Cancellation closes the connection to unblock reads. Each session closes its completion channel and joins its cancellation watcher before returning.
- The runner bounds target drains when persisted batches stop for `MaxDrain`. Without a target, a fixed `MaxDrain` deadline bounds the whole attempt. Read idle timeouts alone cannot bound a continuously active stream.

## Gotchas
- `Run` does not reconnect. Return connection, decoding, persistence, and protocol errors to the runner.
- Non-binary frames and unknown operations/types do not change the cursor. `#info` only produces a log entry.
- Direct cursor identity includes both DID and endpoint. A shared endpoint does not share direct resume progress between DIDs.
- Endpoint changes select a separate direct cursor but do not reset per-DID applied progress or the sequence guard.
