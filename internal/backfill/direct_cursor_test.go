package backfill

import (
	"context"
	"testing"
	"time"

	"github.com/skywatch-bsky/label-consumer/internal/relay"
)

type scopedCursorStore struct {
	fakeStore
	did, endpoint string
}

func (s *scopedCursorStore) ReadDirectCursor(_ context.Context, did, endpoint string) (*int64, error) {
	if did != s.did || endpoint != s.endpoint {
		return nil, nil
	}
	cursor := int64(100)
	return &cursor, nil
}

func TestSharedEndpointDoesNotCompleteNewDIDFromAnotherCursor(t *testing.T) {
	labeler := testLabeler()
	store := &scopedCursorStore{did: "did:plc:other", endpoint: labeler.Endpoint}
	sessions := 0
	err := Run(context.Background(), Config{}, store, []relay.ResolvedLabeler{labeler},
		func(SessionConfig) Session {
			sessions++
			return sessionFunc(func(context.Context) error { return nil })
		}, retryConfig(), func(context.Context, time.Duration) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if sessions != 1 {
		t.Fatalf("sessions = %d, want one history drain for new DID", sessions)
	}
	if len(store.completed) != 1 || store.completed[0].did != labeler.DID {
		t.Fatalf("completion = %+v", store.completed)
	}
}
