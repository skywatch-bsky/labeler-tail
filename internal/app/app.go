// pattern: Imperative Shell
package app

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/skywatch-bsky/label-consumer/internal/backoff"
	"github.com/skywatch-bsky/label-consumer/internal/relay"
	"golang.org/x/sync/errgroup"
)

type Resolver interface {
	Resolve(context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error)
}
type Backfiller interface {
	Run(context.Context, []relay.ResolvedLabeler) error
}
type LiveStream interface{ Run(context.Context) error }
type RunConfig struct {
	RelayHost string
	DIDs      []string
	Backoff   backoff.Config
}

func Run(ctx context.Context, cfg RunConfig, res Resolver, bf Backfiller, live LiveStream, metricsAddr string) error {
	listener, err := net.Listen("tcp", metricsAddr)
	if err != nil {
		return fmt.Errorf("metrics listener: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, gctx := errgroup.WithContext(runCtx)
	group.Go(func() error {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("metrics server: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		<-gctx.Done()
		shutdownCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return fmt.Errorf("shutdown metrics server: %w", err)
		}
		return nil
	})
	group.Go(func() error {
		defer cancel()
		resolved, skipped, err := res.Resolve(gctx)
		if err != nil {
			return fmt.Errorf("resolve labelers: %w", err)
		}
		for _, skip := range skipped {
			log.Printf("warning: skipping labeler %s: %s", skip.DID, skip.Reason)
		}
		if err := bf.Run(gctx, resolved); err != nil {
			return fmt.Errorf("backfill labelers: %w", err)
		}
		if err := gctx.Err(); err != nil {
			return err
		}
		return live.Run(gctx)
	})
	return group.Wait()
}
