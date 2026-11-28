# ozone-tail

For operators who need current AT Protocol moderation labels, ozone-tail subscribes to labelers and stores their labels in PostgreSQL. It saves each labeler’s position, called a cursor, in the same transaction as its label changes.

## Install and run

Use Docker with Linux container support and Docker Compose. Compose builds the consumer and starts PostgreSQL 16. You do not need Go, a separate database, or a labeler account. The first build needs internet access. The consumer needs network access to the configured labeler.

Use the supplied settings only on a trusted development machine. Compose includes development database credentials and publishes the database and metrics ports on the host. Ports `5432` and `9090` must be available.

1. Get a copy of the project source.
2. Open your terminal application in the folder that contains `docker-compose.yaml`.
3. Start the consumer and database:

   ```sh
   docker compose up --build
   ```

   Compose waits for PostgreSQL before it starts the consumer. The consumer creates its tables and subscribes to `ozone.skywatch.blue`.

4. Open <http://localhost:9090/metrics> in your browser.
5. Find `label_consumer_connected` on the page. A value of `1` for the labeler means the subscription is connected.
6. To stop both services, press `Ctrl+C` in the terminal. Docker keeps the database in the `pgdata` volume for the next run.

## Developer setup

1. Get the project source and open a terminal in the folder that contains `go.mod`.
2. Use Go 1.25.0 or later to download the module dependencies:

   ```sh
   go mod download
   ```

3. Check the source without starting the consumer:

   ```sh
   go build ./...
   go test ./...
   go vet ./...
   ```

   These commands compile the packages, run package tests, and check for common Go errors. The project currently has no test files.

4. For a local run, select a reachable development database in PostgreSQL. The consumer needs permission to create tables and indexes and to read and change rows. It does not create the database or migrate existing table definitions.
5. Set the following environment variables for the consumer process. Supply the connection string through your secret manager. Keep credentials out of source control.

   | Variable | Value |
   | --- | --- |
   | `LABEL_CONSUMER_LABELERS` | Required. JSON array of one or more host names, such as `["ozone.skywatch.blue"]`. Do not include a URL scheme or path. |
   | `LABEL_CONSUMER_POSTGRES_DSN` | Required. PostgreSQL connection string for the development database. |
   | `LABEL_CONSUMER_INITIAL_CURSOR` | Optional. Signed 64-bit sequence number for a labeler without a saved cursor. |

6. With port `9090` available, start the consumer:

   ```sh
   go run .
   ```

   The consumer logs each connection and serves metrics at the address above. It updates `labels` and `label_consumer_cursors` as batches arrive.

7. To stop the local run, press `Ctrl+C`.

On restart, the consumer uses the saved cursor for each host before it considers the initial cursor. Without either cursor, it subscribes without requesting a starting position. A subscription error cancels the other subscriptions and the metrics server. The consumer does not reconnect by itself. Compose uses the `unless-stopped` restart policy for the consumer.
