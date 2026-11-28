package storage

import (
	"context"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
)

func TestDirectBatchPersistsScopedCursorAtomically(t *testing.T) {
	s := newStorageTest(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := s.pool.Exec(ctx, "DELETE FROM direct_labeler_cursors WHERE labeler_did = $1", s.did)
		requireOK(t, err)
	})
	requireOK(t, ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, 5, []*comatproto.LabelDefs_Label{s.label(false)}))
	bad := s.label(false)
	bad.Cts = "invalid timestamp"
	if err := ProcessLabelBatch(s.ctx, s.pool, s.host, s.did, 10, []*comatproto.LabelDefs_Label{s.label(true), bad}); err == nil {
		t.Fatal("invalid batch succeeded")
	}
	cursor, err := ReadDirectCursor(s.ctx, s.pool, s.did, s.host)
	requireOK(t, err)
	if cursor == nil || *cursor != 5 {
		t.Fatalf("cursor after rollback = %v, want 5", cursor)
	}
	progress, err := ReadProgress(s.ctx, s.pool, s.did)
	requireOK(t, err)
	var count int
	requireOK(t, s.pool.QueryRow(s.ctx, "SELECT count(*) FROM labels WHERE src = $1", s.did).Scan(&count))
	if progress != 5 || count != 1 {
		t.Fatalf("rollback state: progress=%d labels=%d", progress, count)
	}
	other, err := ReadDirectCursor(s.ctx, s.pool, s.did+"-new", s.host)
	requireOK(t, err)
	if other != nil {
		t.Fatalf("direct batch cursor leaked to new DID: %d", *other)
	}
}

func TestDirectCursorIgnoresLegacyAndOtherIdentities(t *testing.T) {
	s := newStorageTest(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := s.pool.Exec(ctx, "DELETE FROM direct_labeler_cursors WHERE labeler_did = $1", s.did)
		requireOK(t, err)
	})
	_, err := s.pool.Exec(s.ctx, "INSERT INTO label_consumer_cursors (labeler_host, cursor) VALUES ($1, 999)", s.host)
	requireOK(t, err)
	// Reinitialization must not promote an ambiguous legacy cursor into a DID cursor.
	requireOK(t, EnsureSchema(s.ctx, s.pool))
	cursor, err := ReadDirectCursor(s.ctx, s.pool, s.did, s.host)
	requireOK(t, err)
	if cursor != nil {
		t.Fatalf("legacy cursor trusted for a new DID: %d", *cursor)
	}

	_, err = s.pool.Exec(s.ctx, "INSERT INTO direct_labeler_cursors (labeler_did, endpoint, cursor) VALUES ($1, $2, 42)", s.did, s.host)
	requireOK(t, err)
	for _, key := range []struct{ did, endpoint string }{
		{s.did, s.host}, {s.did + "-new", s.host}, {s.did, s.host + "-new"},
	} {
		cursor, err := ReadDirectCursor(s.ctx, s.pool, key.did, key.endpoint)
		requireOK(t, err)
		if key.did == s.did && key.endpoint == s.host {
			if cursor == nil || *cursor != 42 {
				t.Fatalf("own cursor = %v, want 42", cursor)
			}
		} else if cursor != nil {
			t.Fatalf("cursor leaked to %+v: %d", key, *cursor)
		}
	}
	legacy, err := ReadCursor(s.ctx, s.pool, s.host)
	requireOK(t, err)
	if legacy == nil || *legacy != 999 {
		t.Fatalf("legacy cursor was changed: %v", legacy)
	}
}
