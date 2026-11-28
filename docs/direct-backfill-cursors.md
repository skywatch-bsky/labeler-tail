# Direct backfill cursor identity

Direct backfill sessions and the startup runner use `ReadDirectCursor(ctx, did, endpoint)`. The cursor belongs to one DID at one endpoint. Another DID on the same endpoint, or the same DID on a new endpoint, starts without a saved direct cursor and requests retained history from zero unless an explicit initial cursor is supplied.

`direct_labeler_cursors` stores these cursors with primary key `(labeler_did, endpoint)`. `ProcessLabelBatch` must commit its cursor update in the same transaction as label effects and per-DID applied progress, including stale or empty batches. Do not save the cursor separately in an adapter: a cursor committed ahead of label changes can omit history after a failure.

The old `label_consumer_cursors` table remains unchanged. Its host-only rows cannot establish which DID was consumed, so schema initialization does not copy them and new sessions never fall back to them. This includes cursors saved by older versions before the DID-based configuration. On upgrade, incomplete backfills may replay retained history. Existing per-DID applied progress still prevents stale replay from restoring negated labels; it does not recover overtaken gaps. Existing per-DID completed backfill status is unchanged.

Relay cursors remain keyed by relay host in `relay_cursors`. They describe the relay stream, not any individual labeler's upstream sequence.
