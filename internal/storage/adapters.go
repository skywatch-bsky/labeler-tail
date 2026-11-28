// pattern: Imperative Shell
package storage

import (
	"context"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/jackc/pgx/v5/pgxpool"
)

type LabelStore struct{ Pool *pgxpool.Pool }

func (s *LabelStore) ReadDirectCursor(ctx context.Context, did, endpoint string) (*int64, error) {
	return ReadDirectCursor(ctx, s.Pool, did, endpoint)
}

func (s *LabelStore) ProcessLabelBatch(ctx context.Context, host, did string, seq int64, labels []*comatproto.LabelDefs_Label) error {
	return ProcessLabelBatch(ctx, s.Pool, host, did, seq, labels)
}

type RelayStore struct{ Pool *pgxpool.Pool }

func (s *RelayStore) ReadRelayCursor(ctx context.Context, host string) (*int64, error) {
	return ReadRelayCursor(ctx, s.Pool, host)
}

func (s *RelayStore) UpdateRelayCursor(ctx context.Context, host string, seq int64) error {
	return UpdateRelayCursor(ctx, s.Pool, host, seq)
}

func (s *RelayStore) ProcessRelayLabelBatch(ctx context.Context, host, did string, upstreamSeq, relaySeq int64, labels []*comatproto.LabelDefs_Label) error {
	return ProcessRelayLabelBatch(ctx, s.Pool, host, did, upstreamSeq, relaySeq, labels)
}

type BackfillStore struct{ Pool *pgxpool.Pool }

func (s *BackfillStore) GetBackfillStatus(ctx context.Context, did string) (*BackfillStatus, error) {
	return GetBackfillStatus(ctx, s.Pool, did)
}

func (s *BackfillStore) MarkBackfillComplete(ctx context.Context, did, endpoint string) error {
	return MarkBackfillComplete(ctx, s.Pool, did, endpoint)
}

func (s *BackfillStore) ReadDirectCursor(ctx context.Context, did, endpoint string) (*int64, error) {
	return ReadDirectCursor(ctx, s.Pool, did, endpoint)
}
