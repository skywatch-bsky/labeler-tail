# Direct labeler backfill session

Last verified: 2026-11-28

## Purpose
Drain one labeler's history without advancing a cursor beyond uncommitted label changes. The backfill runner owns retries and deadlines.

## Contracts
- `Consumer.Run(ctx)` runs one subscription session through `wss://<host>/xrpc/com.atproto.label.subscribeLabels`.
- Supply a bare `Host`, the resolved `LabelerDID`, and a `Store`. SQL belongs in storage, not this package.
- `Store` exposes `ReadCursor` and `ProcessLabelBatch`. Each batch includes the endpoint, DID, upstream sequence, and labels.
- Read the durable endpoint cursor before dialing. It takes precedence over `InitialCursor`. If neither exists, use `cursor=0` for retained replay.
- Process each binary CBOR batch synchronously before reading another frame.
- With `TargetSeq`, persist the crossing batch before returning success when its sequence reaches or exceeds the target.
- Before each read, apply `IdleTimeout` when positive. A timeout succeeds only without a target. A timeout below a known target fails.
- A nil `Dialer` uses the default WebSocket dialer. Tests inject a dialer that trusts their TLS server.

## Invariants
- Storage commits labels, per-DID applied progress, and endpoint cursor together. A stale batch still advances cursor bookkeeping.
- Cancellation closes the connection to unblock reads. Each session closes its completion channel and joins its cancellation watcher before returning.
- A runner-owned deadline bounds the whole drain attempt. Read idle timeouts alone cannot bound a continuously active stream.

## Gotchas
- `Run` does not reconnect. Return connection, decoding, persistence, and protocol errors to the runner.
- Non-binary frames and unknown operations/types do not change the cursor. `#info` only produces a log entry.
- Endpoint cursor identity differs from per-DID applied progress. Endpoint changes do not reset the sequence guard.
