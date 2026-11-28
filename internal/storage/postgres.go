// pattern: Imperative Shell
package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS labels (
    src  TEXT NOT NULL,
    uri  TEXT NOT NULL,
    val  TEXT NOT NULL,
    cid  TEXT,
    cts  TIMESTAMPTZ,
    exp  TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (src, uri, val)
);

CREATE INDEX IF NOT EXISTS idx_labels_uri ON labels (uri);

CREATE TABLE IF NOT EXISTS label_consumer_cursors (
    labeler_host TEXT PRIMARY KEY,
    cursor       BIGINT NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS direct_labeler_cursors (
    labeler_did TEXT NOT NULL,
    endpoint    TEXT NOT NULL,
    cursor      BIGINT NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (labeler_did, endpoint)
);

CREATE TABLE IF NOT EXISTS relay_cursors (
    relay_host TEXT PRIMARY KEY,
    cursor     BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS labeler_backfill_status (
    did        TEXT PRIMARY KEY,
    endpoint   TEXT NOT NULL,
    complete   BOOLEAN NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS labeler_progress (
    did          TEXT PRIMARY KEY,
    upstream_seq BIGINT NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
`

func Connect(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("creating connection pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pinging database: %w", err)
	}

	return pool, nil
}

func EnsureSchema(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, schemaSQL)
	if err != nil {
		return fmt.Errorf("creating schema: %w", err)
	}
	return nil
}

// ReadDirectCursor returns only progress recorded for this DID and endpoint.
// Legacy host-only cursors cannot identify a DID and are never used as fallback.
func ReadDirectCursor(ctx context.Context, pool *pgxpool.Pool, did, endpoint string) (*int64, error) {
	var cursor int64
	err := pool.QueryRow(ctx,
		"SELECT cursor FROM direct_labeler_cursors WHERE labeler_did = $1 AND endpoint = $2",
		did, endpoint,
	).Scan(&cursor)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading direct cursor for %s at %s: %w", did, endpoint, err)
	}
	return &cursor, nil
}

// ReadCursor reads the legacy host-only cursor table. New direct sessions must
// use ReadDirectCursor because an endpoint may serve more than one DID.
func ReadCursor(ctx context.Context, pool *pgxpool.Pool, labelerHost string) (*int64, error) {
	var cursor int64
	err := pool.QueryRow(ctx,
		"SELECT cursor FROM label_consumer_cursors WHERE labeler_host = $1",
		labelerHost,
	).Scan(&cursor)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading cursor for %s: %w", labelerHost, err)
	}
	return &cursor, nil
}
