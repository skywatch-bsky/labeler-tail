// pattern: Imperative Shell
package storage

import (
	"context"
	"errors"
	"fmt"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/skywatch-bsky/label-consumer/internal/metrics"
)

type BackfillStatus struct {
	Endpoint string
	Complete bool
}

func ReadRelayCursor(ctx context.Context, pool *pgxpool.Pool, relayHost string) (*int64, error) {
	var cursor int64
	err := pool.QueryRow(ctx, "SELECT cursor FROM relay_cursors WHERE relay_host = $1", relayHost).Scan(&cursor)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading relay cursor: %w", err)
	}
	return &cursor, nil
}

func UpdateRelayCursor(ctx context.Context, pool *pgxpool.Pool, relayHost string, seq int64) error {
	return updateRelayCursor(ctx, pool, relayHost, seq)
}

// ProcessRelayLabelBatch commits fresh label effects, upstream progress, and the
// relay cursor together. Stale batches still advance the relay cursor.
func ProcessRelayLabelBatch(ctx context.Context, pool *pgxpool.Pool, relayHost, labelerDID string, upstreamSeq, relaySeq int64, labels []*comatproto.LabelDefs_Label) error {
	for i, label := range labels {
		if label == nil {
			return fmt.Errorf("validating relay label %d: nil label", i)
		}
		if label.Src != labelerDID {
			return fmt.Errorf("validating relay label %d: source %q does not match labeler DID %q", i, label.Src, labelerDID)
		}
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("beginning relay transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	progress, err := lockProgress(ctx, tx, labelerDID)
	if err != nil {
		return err
	}
	if upstreamSeq > progress {
		for _, label := range labels {
			if label.Neg != nil && *label.Neg {
				if err := deleteLabel(ctx, tx, label); err != nil {
					return fmt.Errorf("deleting relay label: %w", err)
				}
				metrics.LabelsProcessed.WithLabelValues(labelerDID, "delete").Inc()
			} else {
				if err := upsertLabel(ctx, tx, label); err != nil {
					return fmt.Errorf("upserting relay label: %w", err)
				}
				metrics.LabelsProcessed.WithLabelValues(labelerDID, "upsert").Inc()
			}
		}
		if _, err := tx.Exec(ctx, "UPDATE labeler_progress SET upstream_seq = $2, updated_at = now() WHERE did = $1", labelerDID, upstreamSeq); err != nil {
			return fmt.Errorf("updating labeler progress: %w", err)
		}
	}
	if err := updateRelayCursor(ctx, tx, relayHost, relaySeq); err != nil {
		return err
	}
	metrics.CursorValue.WithLabelValues(relayHost).Set(float64(relaySeq))
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("committing relay transaction: %w", err)
	}
	return nil
}

func lockProgress(ctx context.Context, tx pgx.Tx, did string) (int64, error) {
	// An absent row cannot be locked by SELECT. The unique-key insert waits for
	// any concurrent creator before the following statement locks its committed row.
	if _, err := tx.Exec(ctx, "INSERT INTO labeler_progress (did, upstream_seq) VALUES ($1, -1) ON CONFLICT (did) DO NOTHING", did); err != nil {
		return 0, fmt.Errorf("initializing labeler progress: %w", err)
	}
	var progress int64
	if err := tx.QueryRow(ctx, "SELECT upstream_seq FROM labeler_progress WHERE did = $1 FOR UPDATE", did).Scan(&progress); err != nil {
		return 0, fmt.Errorf("locking labeler progress: %w", err)
	}
	return progress, nil
}

func updateRelayCursor(ctx context.Context, executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, relayHost string, seq int64) error {
	_, err := executor.Exec(ctx, `
		INSERT INTO relay_cursors (relay_host, cursor, updated_at) VALUES ($1, $2, now())
		ON CONFLICT (relay_host) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = now()
	`, relayHost, seq)
	if err != nil {
		return fmt.Errorf("updating relay cursor: %w", err)
	}
	return nil
}

func GetBackfillStatus(ctx context.Context, pool *pgxpool.Pool, did string) (*BackfillStatus, error) {
	var status BackfillStatus
	err := pool.QueryRow(ctx, "SELECT endpoint, complete FROM labeler_backfill_status WHERE did = $1", did).Scan(&status.Endpoint, &status.Complete)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading backfill status: %w", err)
	}
	return &status, nil
}

func MarkBackfillComplete(ctx context.Context, pool *pgxpool.Pool, did, endpoint string) error {
	_, err := pool.Exec(ctx, `
		INSERT INTO labeler_backfill_status (did, endpoint, complete) VALUES ($1, $2, true)
		ON CONFLICT (did) DO UPDATE SET endpoint = EXCLUDED.endpoint, complete = true, updated_at = now()
	`, did, endpoint)
	if err != nil {
		return fmt.Errorf("marking backfill complete: %w", err)
	}
	return nil
}

func ReadProgress(ctx context.Context, pool *pgxpool.Pool, did string) (int64, error) {
	var progress int64
	err := pool.QueryRow(ctx, "SELECT upstream_seq FROM labeler_progress WHERE did = $1", did).Scan(&progress)
	if errors.Is(err, pgx.ErrNoRows) {
		return -1, nil
	}
	if err != nil {
		return 0, fmt.Errorf("reading labeler progress: %w", err)
	}
	return progress, nil
}
