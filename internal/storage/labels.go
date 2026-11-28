// pattern: Mixed (needs refactoring)
package storage

import (
	"context"
	"fmt"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/skywatch-bsky/label-consumer/internal/metrics"
)

// ProcessLabelBatch commits fresh label changes, per-DID progress, and the host
// cursor in one transaction. Stale batches save the cursor without applying labels.
func ProcessLabelBatch(ctx context.Context, pool *pgxpool.Pool, labelerHost, labelerDID string, seq int64, labels []*comatproto.LabelDefs_Label) error {
	for i, label := range labels {
		if label == nil {
			return fmt.Errorf("validating label %d: nil label", i)
		}
		if label.Src != labelerDID {
			return fmt.Errorf("validating label %d: source %q does not match labeler DID %q", i, label.Src, labelerDID)
		}
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("beginning transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	progress, err := lockProgress(ctx, tx, labelerDID)
	if err != nil {
		return err
	}
	if seq > progress {
		for _, label := range labels {
			neg := label.Neg != nil && *label.Neg
			if neg {
				if err := deleteLabel(ctx, tx, label); err != nil {
					return fmt.Errorf("deleting label: %w", err)
				}
				metrics.LabelsProcessed.WithLabelValues(labelerDID, "delete").Inc()
			} else {
				if err := upsertLabel(ctx, tx, label); err != nil {
					return fmt.Errorf("upserting label: %w", err)
				}
				metrics.LabelsProcessed.WithLabelValues(labelerDID, "upsert").Inc()
			}
		}

		if _, err := tx.Exec(ctx, "UPDATE labeler_progress SET upstream_seq = $2, updated_at = now() WHERE did = $1", labelerDID, seq); err != nil {
			return fmt.Errorf("updating labeler progress: %w", err)
		}
	}

	if err := updateCursor(ctx, tx, labelerDID, labelerHost, seq); err != nil {
		return fmt.Errorf("updating cursor: %w", err)
	}

	metrics.CursorValue.WithLabelValues(labelerHost).Set(float64(seq))

	return tx.Commit(ctx)
}

func upsertLabel(ctx context.Context, tx pgx.Tx, label *comatproto.LabelDefs_Label) error {
	var exp *time.Time
	if label.Exp != nil {
		parsed, err := time.Parse(time.RFC3339, *label.Exp)
		if err != nil {
			return fmt.Errorf("parsing exp timestamp %q: %w", *label.Exp, err)
		}
		exp = &parsed
	}

	var cts *time.Time
	if label.Cts != "" {
		parsed, err := time.Parse(time.RFC3339, label.Cts)
		if err != nil {
			return fmt.Errorf("parsing cts timestamp %q: %w", label.Cts, err)
		}
		cts = &parsed
	}

	_, err := tx.Exec(ctx, `
		INSERT INTO labels (src, uri, val, cid, cts, exp)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (src, uri, val) DO UPDATE SET
			cid = EXCLUDED.cid,
			cts = EXCLUDED.cts,
			exp = EXCLUDED.exp
	`, label.Src, label.Uri, label.Val, label.Cid, cts, exp)
	return err
}

func deleteLabel(ctx context.Context, tx pgx.Tx, label *comatproto.LabelDefs_Label) error {
	_, err := tx.Exec(ctx,
		"DELETE FROM labels WHERE src = $1 AND uri = $2 AND val = $3",
		label.Src, label.Uri, label.Val,
	)
	return err
}

func updateCursor(ctx context.Context, tx pgx.Tx, labelerDID, endpoint string, seq int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO direct_labeler_cursors (labeler_did, endpoint, cursor, updated_at)
		VALUES ($1, $2, $3, now())
		ON CONFLICT (labeler_did, endpoint) DO UPDATE SET
			cursor = EXCLUDED.cursor,
			updated_at = now()
	`, labelerDID, endpoint, seq)
	return err
}
