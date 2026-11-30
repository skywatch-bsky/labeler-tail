// pattern: Imperative Shell
package main

import (
	"context"
	"errors"
	"log"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/skywatch-bsky/label-consumer/internal/app"
	"github.com/skywatch-bsky/label-consumer/internal/backfill"
	"github.com/skywatch-bsky/label-consumer/internal/backoff"
	"github.com/skywatch-bsky/label-consumer/internal/config"
	"github.com/skywatch-bsky/label-consumer/internal/consumer"
	"github.com/skywatch-bsky/label-consumer/internal/relay"
	"github.com/skywatch-bsky/label-consumer/internal/storage"
)

type resolverFunc func(context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error)

func (f resolverFunc) Resolve(ctx context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) {
	return f(ctx)
}

type backfillerFunc func(context.Context, []relay.ResolvedLabeler) error

func (f backfillerFunc) Run(ctx context.Context, labelers []relay.ResolvedLabeler) error {
	return f(ctx, labelers)
}

func newBackfillSessionFactory(pool *pgxpool.Pool) func(backfill.SessionConfig) backfill.Session {
	return func(sc backfill.SessionConfig) backfill.Session {
		return &consumer.Consumer{Host: sc.Endpoint, LabelerDID: sc.LabelerDID, Store: &storage.LabelStore{Pool: pool}, InitialCursor: sc.InitialCursor, TargetSeq: sc.TargetSeq, IdleTimeout: sc.IdleTimeout, OnProgress: sc.OnProgress}
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("label-consumer: %v", err)
	}
}

func run(ctx context.Context) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log.Printf("label-consumer starting: labelers=%d relay=%s config=%s", len(cfg.LabelerDIDs), cfg.RelayHost, cfg.ConfigPath)
	pool, err := storage.Connect(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := storage.EnsureSchema(ctx, pool); err != nil {
		return err
	}
	retryCfg := backoff.Config{Jitter: 0.2}
	resolver := resolverFunc(func(ctx context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) {
		return relay.ResolveLabelers(ctx, nil, cfg.RelayHost, cfg.LabelerDIDs, backoff.New(retryCfg, nil))
	})
	bf := backfillerFunc(func(ctx context.Context, labelers []relay.ResolvedLabeler) error {
		return backfill.Run(ctx, backfill.Config{}, &storage.BackfillStore{Pool: pool}, labelers, newBackfillSessionFactory(pool), retryCfg, nil)
	})
	dids := make(map[string]struct{}, len(cfg.LabelerDIDs))
	for _, did := range cfg.LabelerDIDs {
		dids[did] = struct{}{}
	}
	live := &relay.Stream{RelayHost: cfg.RelayHost, DIDs: dids, Sink: &storage.RelayStore{Pool: pool}, Retry: backoff.New(retryCfg, nil)}
	return app.Run(ctx, app.RunConfig{RelayHost: cfg.RelayHost, DIDs: cfg.LabelerDIDs, Backoff: retryCfg}, resolver, bf, live, ":9090")
}
