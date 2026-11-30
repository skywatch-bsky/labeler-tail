# labeler-tail

For operators who need AT Protocol moderation labels, labeler-tail stores label changes in PostgreSQL. It retrieves retained history directly from configured labelers, then consumes one community relay stream. It saves label changes and stream positions, called cursors, in the same database transaction.

## Install and run

Use Docker with Linux container support and Docker Compose. This deployment runs Linux containers, including PostgreSQL 16 and a nonroot consumer. You do not need Go, a separate database, or a labeler account. The build needs internet access. The consumer needs HTTPS and secure WebSocket access to the relay and labeler endpoints.

Use the supplied Compose settings only on a trusted development machine. They include development database credentials and publish database port `5432` and metrics port `9090`. Both ports must be available. These settings are not production security guidance.

1. Download the [project source](https://github.com/skywatch-bsky/labeler-tail) and extract it.
2. Open your terminal application in the folder that contains `docker-compose.yaml`.
3. Copy the example configuration:

   ```sh
   cp labelers.yaml.example labelers.yaml
   ```

4. Edit `labelers.yaml` to select the labelers you need.

   A DID is a labeler's decentralized identifier, not its host name. The example contains two DIDs. Use a nonempty YAML list, with one DID per line. The [community registry](https://relay.labeler.community/xrpc/community.labeler.sync.getLabelers) lists labeler DIDs and endpoints.

5. Validate the Compose configuration:

   ```sh
   docker compose config --quiet
   ```

6. Start the consumer and database:

   ```sh
   docker compose up --build
   ```

   Compose waits for PostgreSQL readiness before it starts the consumer. It mounts `labelers.yaml` read-only inside the consumer. The consumer creates missing tables, resolves the DIDs, retrieves labeler history, and then connects to the relay.

7. Open <http://localhost:9090/metrics> in your browser.
8. After the history phase ends, find the following metric:

   ```text
   label_consumer_connected{labeler_host="relay.labeler.community"} 1
   ```

   This value confirms the live relay connection. It does not prove historical completeness or database writes. See the [manual smoke test](#manual-live-smoke-test).

9. To stop both services, press `Ctrl+C` in the Compose terminal.

Docker keeps the database in the `pgdata` volume for the next run. Do not remove that volume if you need the saved labels and cursors.

## Developer setup

Use **Go 1.27.3**, the approved toolchain pin in `go.mod`. The Docker builder uses `golang:1.27.3-alpine`. Use Docker Compose for the PostgreSQL integration tests. Native development also needs a reachable PostgreSQL database and an available port `9090`.

1. Get the source with Git:

   ```sh
   git clone https://github.com/skywatch-bsky/labeler-tail.git
   ```

2. Enter the source folder:

   ```sh
   cd labeler-tail
   ```

3. Download the Go module dependencies:

   ```sh
   go mod download
   ```

4. Copy `labelers.yaml.example` to `labelers.yaml` if the configuration does not exist.
5. Start the development database:

   ```sh
   docker compose up -d --wait postgres
   ```

6. Supply `TEST_POSTGRES_DSN` through your secret manager or process environment.

   Use the Compose database settings with host `localhost`, port `5432`, and database `labels`. The bundled local database uses a connection without TLS. Do not reuse that setting for production. Never place a connection string in shell history, documentation, or version control.

7. Confirm that the test connection variable exists without printing its value:

   ```sh
   test -n "$TEST_POSTGRES_DSN"
   ```

8. Run the checks:

   ```sh
   go build ./...
   go vet ./...
   go test -v ./...
   ```

   Storage integration tests skip when `TEST_POSTGRES_DSN` is absent. Final verification requires those tests to pass without skips. Use a development database, not a production database. The tests create tables and test rows.

9. Check the container build:

   ```sh
   docker build -t label-consumer .
   ```

10. Supply `LABEL_CONSUMER_POSTGRES_DSN` through your secret manager or process environment for a development run.

    The database user needs permission to create tables and indexes and to read and change rows. The consumer does not create the database or migrate existing table definitions.

11. With port `9090` available, start the consumer:

    ```sh
    go run .
    ```

    This command contacts real labelers and the relay and writes to PostgreSQL. The startup message identifies the configuration path, labeler count, and relay. Metrics become available after database setup. The relay connection metric confirms the transition to live consumption.

12. To stop the consumer, press `Ctrl+C`.
13. When you no longer need the development database, stop it:

    ```sh
    docker compose stop postgres
    ```

### Secret configuration

The repository ignores `labelers.yaml`, which contains DIDs rather than credentials. It does not ignore `.env` or arbitrary secret files. Prefer environment injection instead of secret files. Before creating a secret file, verify its ignore rule and set restrictive permissions. Keep secret files outside version control and limit POSIX file access to the owner, with mode `0600`.

## Configuration

| Variable | Meaning | Default |
| --- | --- | --- |
| `LABEL_CONSUMER_CONFIG` | Path to a nonempty YAML sequence of labeler DID strings. | `labelers.yaml`. Compose sets `/etc/label-consumer/labelers.yaml`. |
| `LABEL_CONSUMER_POSTGRES_DSN` | Required PostgreSQL connection string. Supply it securely. | None. Compose supplies local development settings. |
| `LABEL_CONSUMER_RELAY` | Relay host only, without a scheme or path. | `relay.labeler.community` |

`LABEL_CONSUMER_LABELERS` and `LABEL_CONSUMER_INITIAL_CURSOR` are no longer supported. Replace the old JSON host list with the YAML DID list. Direct backfills use saved cursors for the matching DID and endpoint.

Schema initialization retains legacy host-only cursors in `label_consumer_cursors` but does not copy them to `direct_labeler_cursors`. Those rows cannot identify the consumed DID, so direct backfills never trust them as a fallback. Incomplete backfills may repeat retained history after an upgrade. Existing per-DID applied progress and completed backfill status remain unchanged. Replay still cannot recover the gaps described under [historical completeness](#historical-completeness-limit).

The consumer reads configuration at startup. To add a DID, edit `labelers.yaml`, then restart the consumer:

```sh
docker compose restart label-consumer
```

The new DID enters the startup history phase. A restart also retries deferred history requests. Completed backfills remain complete across restarts.

## Startup and retry behavior

1. The consumer connects to PostgreSQL and creates missing schema objects.
2. It starts the metrics listener on port `9090`.
3. It resolves configured DIDs through the relay registry.
4. It retrieves retained history directly from each resolved labeler. This history phase is called backfill.
5. After every backfill completes or defers, it starts one live relay subscription.

Registry failures retry until success or shutdown. Missing or disabled DIDs produce warnings rather than startup failure.

Backfill resumes from the saved direct cursor for the resolved DID and endpoint. Without a cursor for that pair, it requests `cursor=0`. A different DID at the same endpoint, or the same DID at a new endpoint, cannot reuse that cursor.

Each labeler gets at most three drain attempts. With a known registry target, each persisted batch resets a 30-minute stall timer. This includes stale batches that advance the direct cursor without changing labels. A drain can exceed 30 minutes while batches continue to persist. Without a known target, each attempt has a fixed 30-minute limit.

Retry waits use capped exponential delays with jitter. Database status operations have no separate attempt deadline, so the whole startup phase has no strict time limit.

A known registry target requires a saved cursor or processed batch that reaches the target. A 60-second idle period below that target fails the attempt. Without a known target, a 60-second idle period completes the drain. Exhausted attempts defer that labeler and allow live consumption to start.

Relay failures reconnect indefinitely from the saved relay cursor. With no saved relay cursor, the consumer requests `cursor=0`. Retry delays reset only after a session lasts at least 60 seconds and shows liveness. Liveness requires a pong response or a successfully decoded frame. A successful handshake or a silent open connection does not reset retry delays.

The relay reader feeds a bounded in-memory queue with a default capacity of 256 frames. One worker processes frames in relay order and persists their changes. This separation lets the reader handle pong responses while storage is briefly slow and queue space remains available.

When the queue is full, the reader waits up to the enqueue timeout for space. The default enqueue timeout is 60 seconds, matching the default pong timeout. If this wait expires, the session fails with an overload error and reconnects from the saved cursor. The enqueue timeout, not the socket read deadline, enforces this overload limit. Queued frames that never reach persistence do not advance the cursor. Reconnect requests replay from the saved position, subject to retained history and the completeness limit below.

Direct `#labels` events must contain both `seq` and `labels` in their CBOR envelope. Missing fields or malformed values fail the backfill attempt before storage or completion updates. The backfill runner retries failed attempts within its attempt limit. An explicitly present empty `labels` array remains valid and can advance progress.

A `FutureCursor` error makes the next attempt omit the cursor and start at the live head. This can omit historical events. Relay replay covers retained history only, currently 14 days. Service declaration events update the relay cursor but do not store declarations.

### Historical completeness limit

The accepted design prioritizes negation safety over completeness. It uses a per-DID sequence guard. A batch changes labels only when its upstream sequence exceeds the stored applied progress. Older batches still advance their source cursor but do not change labels. This prevents old positive events from restoring labels that later events negated.

The accepted gap case is:

1. A deferred backfill saves upstream sequence **10** before it fails.
2. The relay's retained history for that labeler starts at **20**.
3. Relay events advance applied progress to **30**.
4. On restart, the origin still serves events **11–19**.
5. The guard skips those events because their sequences are below applied progress.

Never-negated labels in that gap can remain **permanently absent**, even though the origin still serves them. A deferred drain retries on restart, but retrying does not recover events at or below applied progress. Retry is not recovery.

This limit applies to any recoverable upstream gap that later applied progress overtakes, not only events the origin pruned. Different retention schedules at the origin and relay can also create these gaps. Per-label version tracking could improve completeness later, but this implementation deliberately defers it.

## Metrics and stored state

The Prometheus endpoint is <http://localhost:9090/metrics>.

| Metric | Labels and meaning |
| --- | --- |
| `label_consumer_labels_processed_total` | `labeler_host` contains the **labeler DID**. `operation` is `upsert` or `delete`. Counts label operations, not the current row count. |
| `label_consumer_connected` | `labeler_host` contains the direct endpoint during backfill or the relay host during live consumption. `1` means connected, `0` means disconnected. |
| `label_consumer_cursor_value` | `labeler_host` contains the connection host. Shows the direct upstream cursor or relay cursor for that host. |
| `label_consumer_reconnects_total` | `source` contains the relay host. Counts relay reconnect attempts. |

Storage metrics update before transaction commit. They can reflect failed transactions and do not prove durable state. Stale batches do not increment the processed-label counter. A relay cursor can advance for filtered label sources and service events without adding labels.

`labels` stores current labels. `direct_labeler_cursors` stores direct positions keyed by `(labeler_did, endpoint)`. `label_consumer_cursors` retains legacy host-only positions that direct backfills no longer use. `relay_cursors` stores relay positions keyed by relay host.

`labeler_backfill_status` records completed backfills. `labeler_progress` stores each DID's highest applied upstream sequence. Label effects, applied progress, and the source cursor commit atomically. See [direct backfill cursor identity](docs/direct-backfill-cursors.md) for the storage and upgrade details.

## Manual live smoke test

**Operator only:** this check contacts real services and writes to the local database. It is separate from automated tests. Use the example DID list and the trusted development Compose deployment.

1. Complete the [install and run](#install-and-run) procedure with `labelers.yaml.example` copied to `labelers.yaml`.
2. Open a second terminal in the project folder.
3. Inspect the consumer logs:

   ```sh
   docker compose logs label-consumer
   ```

   Check startup configuration and any resolution, backfill, or relay warnings. Successful phases do not each emit a dedicated log message. Use the database and metrics checks below to confirm progress.

4. Inspect backfill completion and relay state:

   ```sh
   docker compose exec postgres psql -U labelconsumer -d labels -c 'SELECT did, complete FROM labeler_backfill_status; SELECT relay_host, cursor FROM relay_cursors;'
   ```

   Completed DIDs have `complete = true`. Deferred drains produce warnings and may have no completion row. A saved relay cursor confirms that the live stream handled a sequenced event.

5. Check that labels exist:

   ```sh
   docker compose exec postgres psql -U labelconsumer -d labels -c 'SELECT count(*) AS label_count FROM labels;'
   ```

   Expect a positive count when the configured labelers supply retained positive labels. If the count remains zero, inspect warnings and registry availability.

6. Open <http://localhost:9090/metrics>.
7. Confirm `label_consumer_connected{labeler_host="relay.labeler.community"}` equals `1` after backfill completes or defers.
8. Record the observed backfill status, label count, relay cursor, and connection metric.
9. Stop the Compose run with `Ctrl+C` in its original terminal.

This smoke test checks the real relay connection and database writes. It does not prove complete historical coverage or recovery of the accepted sequence gap.
