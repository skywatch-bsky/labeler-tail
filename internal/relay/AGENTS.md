# Community relay client

Last verified: 2026-11-28

## Purpose
Resolve configured labeler DIDs and maintain one ordered live stream after startup backfills finish. The relay remains a network dependency only.

## Contracts
- `ResolveLabelers` pages HTTPS `community.labeler.sync.getLabelers` with limit 100 until the cursor ends or a page is empty.
- Registry failures retry the whole paging sequence until success or cancellation. Missing and disabled DIDs return structured skips for app warnings.
- Nullable `last_upstream_seq` becomes a nil backfill target. Endpoints are bare hosts.
- `Stream.Run` connects to WSS `community.labeler.sync.subscribeLabelers`. One reader decodes frames into a bounded in-memory queue; one worker applies them through `Sink` in relay order, including protocol errors.
- `QueueDepth` defaults to 256 frames when nonpositive. `EnqueueTimeout` defaults to `PongTimeout` when nonpositive; `PongTimeout` defaults to 60 seconds. These are `Stream` settings, not environment configuration.
- A full queue starts an enqueue timer. Failure to enqueue within `EnqueueTimeout` ends the session with `errQueueOverload` and reconnects from saved progress. The timer, not a socket read deadline, bounds overload; pong deadlines detect an unresponsive peer.
- Each binary frame contains two concatenated CBOR objects: an XRPC header and a body. Skip unknown body map keys.
- Configured `#labels` batches pass the source DID, upstream sequence, relay sequence, and labels to `ProcessRelayLabelBatch`.
- Other label sources and `#service` frames save only the relay cursor. Log service changes without storing declarations.
- `#info` frames have no sequence and do not advance the cursor. Decode or sink failures end the session for replay.

## Invariants
- App starts exactly one live stream after every resolved labeler reaches completed or deferred backfill status.
- Storage atomically commits labels, per-DID applied progress, and relay cursor. Filtered frames still advance the cursor.
- The relay sequence tracks stream position. The upstream sequence protects a DID's label state. Keep these values distinct.
- Before each attempt, read the saved cursor again. An absent cursor means `cursor=0`, not live head.
- Only frames handled by the worker can advance the durable cursor, in relay order. Queued but unprocessed frames are discarded on failure and replayed from saved progress; buffering itself never acknowledges a frame.
- After enqueueing a protocol error, the reader stops without reporting a socket fault. The worker reports the error in order, so a trailing EOF cannot mask `FutureCursor`.
- Reconnect indefinitely with capped exponential backoff and jitter. Reset retry state only when a session lasts at least `HealthyAfter` (default 60 seconds) and receives a pong or successfully decodes a binary frame. A silent open connection does not reset backoff.
- The first session fault cancels its local context and closes the connection. Parent cancellation does the same. Sink calls receive that context and must return promptly on cancellation so in-flight persistence can abort.
- Join the reader, worker, pinger, and cancellation watcher before returning or reconnecting. This prevents old-session writes from racing a new session; parent cancellation returns the parent context error.

## Gotchas
- `FutureCursor` causes the next attempt to omit the cursor and start at live head. Warn about this historical gap.
- Relay replay covers retained history only, currently 14 days. Sequence protection cannot recover missing historical label effects.
- Stale upstream batches still save their relay cursor. See storage/backfill context for the accepted completeness limit.
- `Connected` uses the relay host. `Reconnects` uses its `source` label. Storage owns label-count and cursor metrics.
- Hand-written CBOR compatibility depends on committed relay-generated fixtures and their provenance, not round-trip tests alone.
