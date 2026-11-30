// pattern: Imperative Shell

// Package backfill drains labeler history before the live relay subscription starts.
package backfill

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/skywatch-bsky/label-consumer/internal/backoff"
	"github.com/skywatch-bsky/label-consumer/internal/relay"
	"github.com/skywatch-bsky/label-consumer/internal/storage"
	"golang.org/x/sync/errgroup"
)

type Store interface {
	GetBackfillStatus(ctx context.Context, did string) (*storage.BackfillStatus, error)
	MarkBackfillComplete(ctx context.Context, did, endpoint string) error
	ReadDirectCursor(ctx context.Context, did, endpoint string) (*int64, error)
}

type Session interface {
	Run(ctx context.Context) error
}

type SessionConfig struct {
	Endpoint, LabelerDID     string
	InitialCursor, TargetSeq *int64
	IdleTimeout              time.Duration
	MaxDrain                 time.Duration
	OnProgress               func(seq int64)
}

type Config struct {
	MaxDrain    time.Duration
	IdleTimeout time.Duration
}

const MaxAttempts = 3

// Run waits for every labeler to complete or defer. Only parent cancellation
// fails the phase; a failed labeler can still receive live labels from the relay.
func Run(ctx context.Context, cfg Config, store Store, labelers []relay.ResolvedLabeler,
	newSession func(SessionConfig) Session, retryCfg backoff.Config,
	sleep func(context.Context, time.Duration) error,
) error {
	if cfg.MaxDrain <= 0 {
		cfg.MaxDrain = 30 * time.Minute
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = time.Minute
	}

	var group errgroup.Group
	for _, labeler := range labelers {
		group.Go(func() error {
			if err := drainLabeler(ctx, cfg, store, labeler, newSession, retryCfg, sleep); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Printf("warning: backfill labeler=%s endpoint=%s deferred: the drain will be retried on the next process restart; events whose sequences fall below already-applied progress are not recoverable by retrying: %v", labeler.DID, labeler.Endpoint, err)
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func drainLabeler(ctx context.Context, cfg Config, store Store, labeler relay.ResolvedLabeler,
	newSession func(SessionConfig) Session, retryCfg backoff.Config,
	sleep func(context.Context, time.Duration) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	status, err := store.GetBackfillStatus(ctx, labeler.DID)
	if err != nil {
		return fmt.Errorf("failed to read backfill status: %w", err)
	}
	if status != nil && status.Complete {
		return nil
	}
	retry := backoff.New(retryCfg, sleep)
	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		cursor, cursorErr := store.ReadDirectCursor(ctx, labeler.DID, labeler.Endpoint)
		if cursorErr != nil {
			return fmt.Errorf("failed to read backfill cursor: %w", cursorErr)
		}
		if labeler.LastUpstreamSeq != nil && cursor != nil && *cursor >= *labeler.LastUpstreamSeq {
			return store.MarkBackfillComplete(ctx, labeler.DID, labeler.Endpoint)
		}
		err = drainAttempt(ctx, cfg, labeler, newSession)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			if err := store.MarkBackfillComplete(ctx, labeler.DID, labeler.Endpoint); err != nil {
				return fmt.Errorf("failed to mark backfill complete: %w", err)
			}
			return nil
		}
		log.Printf("warning: backfill labeler=%s endpoint=%s attempt=%d/%d failed: %v", labeler.DID, labeler.Endpoint, attempt, MaxAttempts, err)
		if attempt < MaxAttempts {
			if waitErr := retry.Wait(ctx); waitErr != nil {
				return fmt.Errorf("failed to wait before backfill retry: %w", waitErr)
			}
		}
	}
	return fmt.Errorf("failed to drain after %d attempts: %w", MaxAttempts, err)
}

var errDrainStalled = errors.New("backfill drain stalled: no persisted batches within max drain window")

type attemptWatchdog struct {
	context.Context
	mu           sync.Mutex
	lastProgress time.Time
	done         chan struct{}
}

func startAttemptWatchdog(parent context.Context, window time.Duration) (*attemptWatchdog, func(int64), func()) {
	ctx, cancel := context.WithCancelCause(parent)
	watchdog := &attemptWatchdog{Context: ctx, lastProgress: time.Now(), done: make(chan struct{})}
	interval := max(time.Nanosecond, min(time.Second, window/8))
	go func() {
		defer close(watchdog.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				watchdog.mu.Lock()
				if time.Since(watchdog.lastProgress) > window {
					// Serialize the decision and cancellation with resets.
					cancel(errDrainStalled)
					watchdog.mu.Unlock()
					return
				}
				watchdog.mu.Unlock()
			}
		}
	}()
	reset := func(_ int64) {
		watchdog.mu.Lock()
		defer watchdog.mu.Unlock()
		watchdog.lastProgress = time.Now()
	}
	stop := func() {
		cancel(nil)
		<-watchdog.done
	}
	return watchdog, reset, stop
}

func drainAttempt(ctx context.Context, cfg Config, labeler relay.ResolvedLabeler, newSession func(SessionConfig) Session) error {
	return drainAttemptWithWatchdog(ctx, cfg, labeler, newSession, startAttemptWatchdog)
}

func drainAttemptWithWatchdog(ctx context.Context, cfg Config, labeler relay.ResolvedLabeler, newSession func(SessionConfig) Session,
	startWatchdog func(context.Context, time.Duration) (*attemptWatchdog, func(int64), func()),
) error {
	var attemptCtx context.Context
	var onProgress func(int64)
	var stop func()
	if labeler.LastUpstreamSeq != nil {
		attemptCtx, onProgress, stop = startWatchdog(ctx, cfg.MaxDrain)
	} else {
		attemptCtx, stop = context.WithTimeout(ctx, cfg.MaxDrain)
	}
	defer stop()
	zero := int64(0)
	session := newSession(SessionConfig{
		Endpoint: labeler.Endpoint, LabelerDID: labeler.DID,
		InitialCursor: &zero, TargetSeq: labeler.LastUpstreamSeq,
		IdleTimeout: cfg.IdleTimeout, MaxDrain: cfg.MaxDrain,
		// Even stale batches advance the source cursor during replay. The
		// watchdog measures absence of persisted batches, not origin idleness.
		OnProgress: onProgress,
	})
	if session == nil {
		return fmt.Errorf("failed to create backfill session")
	}
	err := session.Run(attemptCtx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if attemptCtx.Err() != nil {
		return context.Cause(attemptCtx)
	}
	return err
}
