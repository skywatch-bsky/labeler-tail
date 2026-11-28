package consumer

import (
	"context"
	"testing"
)

type scopedCursorStore struct {
	fakeStore
	cursors map[[2]string]int64
}

func (s *scopedCursorStore) ReadDirectCursor(_ context.Context, did, endpoint string) (*int64, error) {
	cursor, ok := s.cursors[[2]string{did, endpoint}]
	if !ok {
		return nil, nil
	}
	return &cursor, nil
}

func TestCursorScopedToDIDAndEndpoint(t *testing.T) {
	store := &scopedCursorStore{cursors: map[[2]string]int64{{"did:plc:first", "shared.example"}: 42}}
	for _, tc := range []struct {
		did, endpoint string
		want          int64
	}{
		{"did:plc:first", "shared.example", 42},
		{"did:plc:new", "shared.example", 0},
		{"did:plc:first", "changed.example", 0},
	} {
		c := Consumer{Store: store, LabelerDID: tc.did, Host: tc.endpoint}
		cursor, err := c.resolveCursor(context.Background())
		if err != nil || cursor == nil || *cursor != tc.want {
			t.Fatalf("cursor for %s at %s = %v, %v; want %d", tc.did, tc.endpoint, cursor, err, tc.want)
		}
	}
}
