# Label Subscription Consumer

Last verified: 2026-11-28

## Purpose
Keep each labeler's subscription ordered and resume from durable progress, so processing failures cannot silently skip label batches.

## Contracts
- **Exposes:** `Consumer{Host, Pool, InitialCursor}.Run(ctx) error` for one subscription session.
- **Expects:** a host without a URL scheme, an initialized PostgreSQL pool/schema, and a cancellation context.
- **Guarantees:** a saved cursor from `storage.ReadCursor` takes precedence over `InitialCursor`. If both are nil, the subscription URL omits the cursor parameter.
- Uses `wss://<host>/xrpc/com.atproto.label.subscribeLabels` and decodes binary CBOR frames with Indigo types.
- Processes `#labels` batches synchronously through `storage.ProcessLabelBatch`. A decoding, persistence, connection, or protocol error frame ends the session and returns an error.

## Dependencies and Boundaries
- Uses `storage` for cursor lookup and batch persistence, and `metrics` for connection state.
- Called by `main.go`, which coordinates cancellation across subscriptions.
- Keep SQL and label mutation rules in `storage`; the consumer owns stream framing and dispatch.

## Decisions and Invariants
- Read the durable cursor before dialing; the configured initial cursor is only a fallback for hosts without saved progress.
- Complete each batch before reading the next to preserve stream order.
- Cancellation closes the WebSocket to unblock a pending read.

## Gotchas
- `Run` does not reconnect or retry. Its caller currently ends the service on a consumer error.
- Non-binary frames are skipped; unknown operations/message types are logged and ignored. `#info` is logged without saving a cursor.
- Host identity is the exact configured string used as the database cursor key and metric label.
