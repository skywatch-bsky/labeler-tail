package app

import (
	"github.com/skywatch-bsky/label-consumer/internal/backfill"
	"github.com/skywatch-bsky/label-consumer/internal/consumer"
	"github.com/skywatch-bsky/label-consumer/internal/relay"
	"github.com/skywatch-bsky/label-consumer/internal/storage"
)

var (
	_ consumer.Store = (*storage.LabelStore)(nil)
	_ relay.Sink     = (*storage.RelayStore)(nil)
	_ backfill.Store = (*storage.BackfillStore)(nil)
)
