package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/skywatch-bsky/label-consumer/internal/backfill"
	"github.com/skywatch-bsky/label-consumer/internal/backoff"
	"github.com/skywatch-bsky/label-consumer/internal/metrics"
	"github.com/skywatch-bsky/label-consumer/internal/relay"
	"github.com/skywatch-bsky/label-consumer/internal/storage"
)

type resolverFunc func(context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error)

func (f resolverFunc) Resolve(ctx context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) {
	return f(ctx)
}

type backfillerFunc func(context.Context, []relay.ResolvedLabeler) error

func (f backfillerFunc) Run(ctx context.Context, ls []relay.ResolvedLabeler) error { return f(ctx, ls) }

type liveFunc func(context.Context) error

func (f liveFunc) Run(ctx context.Context) error { return f(ctx) }

func testContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx, cancel
}
func resolved(ctx context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) {
	return []relay.ResolvedLabeler{{DID: "did:plc:first", Endpoint: "first.test"}, {DID: "did:plc:second", Endpoint: "second.test"}}, nil, nil
}
func waitResult(t *testing.T, ctx context.Context, result <-chan error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		t.Fatal("application did not stop")
		return ctx.Err()
	}
}

func TestStartupWaitsForAllBackfillsBeforeRelay(t *testing.T) {
	ctx, cancel := testContext(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var finished atomic.Bool
	liveStarted := make(chan struct{})
	bf := backfillerFunc(func(ctx context.Context, ls []relay.ResolvedLabeler) error {
		if len(ls) != 2 {
			return errors.New("resolved labelers not passed to backfill")
		}
		close(entered)
		select {
		case <-release:
			finished.Store(true)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	live := liveFunc(func(ctx context.Context) error {
		if !finished.Load() {
			return errors.New("live started before backfills finished")
		}
		close(liveStarted)
		<-ctx.Done()
		return ctx.Err()
	})
	result := make(chan error, 1)
	go func() { result <- Run(ctx, RunConfig{}, resolverFunc(resolved), bf, live, "127.0.0.1:0") }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("backfill not started")
	}
	select {
	case <-liveStarted:
		t.Fatal("live started while backfill blocked")
	default:
	}
	close(release)
	select {
	case <-liveStarted:
	case <-ctx.Done():
		t.Fatal("live not started")
	}
	cancel()
	if err := waitResult(t, context.Background(), result); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func testSingleLive(t *testing.T) {
	ctx, cancel := testContext(t)
	var calls atomic.Int32
	err := Run(ctx, RunConfig{}, resolverFunc(resolved), backfillerFunc(func(context.Context, []relay.ResolvedLabeler) error { return nil }), liveFunc(func(context.Context) error { calls.Add(1); cancel(); return context.Canceled }), "127.0.0.1:0")
	if !errors.Is(err, context.Canceled) || calls.Load() != 1 {
		t.Fatalf("live calls=%d err=%v", calls.Load(), err)
	}
}

type backfillTestStore struct {
	markComplete func(context.Context, string, string) error
}

func (s backfillTestStore) GetBackfillStatus(context.Context, string) (*storage.BackfillStatus, error) {
	return nil, nil
}

func (s backfillTestStore) ReadDirectCursor(context.Context, string, string) (*int64, error) {
	return nil, nil
}

func (s backfillTestStore) MarkBackfillComplete(ctx context.Context, did, endpoint string) error {
	return s.markComplete(ctx, did, endpoint)
}

func TestDeferredBackfillStillStartsSingleLiveStream(t *testing.T) {
	ctx, cancel := testContext(t)
	const deferredDID = "did:plc:first"
	const completedDID = "did:plc:second"
	exhausted, completing, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	liveStarted := make(chan struct{}, 1)
	var attempts, retries, completed, deferredCompletions, liveCalls atomic.Int32
	var backfillFinished atomic.Bool
	store := backfillTestStore{markComplete: func(ctx context.Context, did, endpoint string) error {
		if did == deferredDID {
			deferredCompletions.Add(1)
			return errors.New("deferred DID must not be marked complete")
		}
		if did != completedDID || endpoint != "second.test" {
			return errors.New("unexpected backfill completion")
		}
		close(completing)
		select {
		case <-release:
			completed.Add(1)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	bf := backfillerFunc(func(ctx context.Context, labelers []relay.ResolvedLabeler) error {
		err := backfill.Run(ctx, backfill.Config{}, store, labelers, func(cfg backfill.SessionConfig) backfill.Session {
			return liveFunc(func(context.Context) error {
				switch cfg.LabelerDID {
				case deferredDID:
					if attempts.Add(1) == int32(backfill.MaxAttempts) {
						close(exhausted)
					}
					return errors.New("labeler unavailable")
				case completedDID:
					return nil
				default:
					return errors.New("unexpected backfill session")
				}
			})
		}, backoff.Config{}, func(ctx context.Context, _ time.Duration) error {
			retries.Add(1)
			return ctx.Err()
		})
		backfillFinished.Store(true)
		return err
	})
	live := liveFunc(func(ctx context.Context) error {
		liveCalls.Add(1)
		if !backfillFinished.Load() || attempts.Load() != int32(backfill.MaxAttempts) || completed.Load() != 1 || deferredCompletions.Load() != 0 {
			return errors.New("live started before every backfill completed or deferred")
		}
		liveStarted <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	result := make(chan error, 1)
	go func() { result <- Run(ctx, RunConfig{}, resolverFunc(resolved), bf, live, "127.0.0.1:0") }()
	for _, event := range []struct {
		name string
		done <-chan struct{}
	}{{"exhausted deferred attempts", exhausted}, {"blocked completion write", completing}} {
		select {
		case <-event.done:
		case err := <-result:
			t.Fatalf("application stopped before %s: %v", event.name, err)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", event.name)
		}
	}
	if liveCalls.Load() != 0 || backfillFinished.Load() {
		t.Fatal("live started or backfill returned while completion was blocked")
	}
	close(release)
	select {
	case <-liveStarted:
	case err := <-result:
		t.Fatalf("application stopped before live started: %v", err)
	case <-ctx.Done():
		t.Fatal("live did not start after backfill completion and deferral")
	}
	cancel()
	if err := waitResult(t, context.Background(), result); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected shutdown error: %v", err)
	}
	if attempts.Load() != int32(backfill.MaxAttempts) || retries.Load() != int32(backfill.MaxAttempts-1) || completed.Load() != 1 || deferredCompletions.Load() != 0 || liveCalls.Load() != 1 {
		t.Fatalf("attempts=%d retries=%d completed=%d deferred completions=%d live calls=%d", attempts.Load(), retries.Load(), completed.Load(), deferredCompletions.Load(), liveCalls.Load())
	}
}

func TestExactlyOneLiveStream(t *testing.T) { testSingleLive(t) }

func TestStartupCancellationStopsServices(t *testing.T) {
	ctx, cancel := testContext(t)
	var calls atomic.Int32
	err := Run(ctx, RunConfig{}, resolverFunc(resolved), backfillerFunc(func(ctx context.Context, _ []relay.ResolvedLabeler) error { cancel(); <-ctx.Done(); return ctx.Err() }), liveFunc(func(context.Context) error { calls.Add(1); return nil }), "127.0.0.1:0")
	if !errors.Is(err, context.Canceled) || calls.Load() != 0 {
		t.Fatalf("live calls=%d err=%v", calls.Load(), err)
	}
}

func TestStartupStartsMetricsListener(t *testing.T) {
	ctx, cancel := testContext(t)
	metrics.Connected.WithLabelValues("app-test-seed").Set(1)
	defer metrics.Connected.DeleteLabelValues("app-test-seed")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- Run(ctx, RunConfig{}, resolverFunc(func(ctx context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) {
			close(entered)
			<-ctx.Done()
			return nil, nil, ctx.Err()
		}), backfillerFunc(func(context.Context, []relay.ResolvedLabeler) error { return nil }), liveFunc(func(context.Context) error { return nil }), addr)
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("startup failed: %v", err)
	case <-ctx.Done():
		t.Fatal("resolver not started")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || !strings.Contains(string(body), `label_consumer_connected{labeler_host="app-test-seed"}`) {
		t.Fatalf("metrics response status=%d body=%s", response.StatusCode, body)
	}
	cancel()
	if err := waitResult(t, context.Background(), result); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown error: %v", err)
	}
	probe, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener not released: %v", err)
	}
	probe.Close()
}

func TestStartupLogsSkippedDIDs(t *testing.T) {
	ctx, _ := testContext(t)
	var output bytes.Buffer
	old := log.Writer()
	log.SetOutput(&output)
	defer log.SetOutput(old)
	skips := []relay.SkippedLabeler{{DID: "did:plc:missing", Reason: "not registered with relay"}, {DID: "did:plc:disabled", Reason: "disabled in relay registry"}}
	err := Run(ctx, RunConfig{}, resolverFunc(func(context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) { return nil, skips, nil }), backfillerFunc(func(context.Context, []relay.ResolvedLabeler) error { return nil }), liveFunc(func(context.Context) error { return nil }), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	for _, skip := range skips {
		if !strings.Contains(output.String(), skip.DID) || !strings.Contains(output.String(), skip.Reason) {
			t.Fatalf("missing skip diagnostic: %s", output.String())
		}
	}
}

func TestStartupPropagatesFailures(t *testing.T) {
	sentinel := errors.New("startup failure")
	for _, stage := range []string{"resolve", "backfill", "live"} {
		t.Run(stage, func(t *testing.T) {
			ctx, _ := testContext(t)
			res := resolverFunc(func(context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) {
				if stage == "resolve" {
					return nil, nil, sentinel
				}
				return nil, nil, nil
			})
			bf := backfillerFunc(func(context.Context, []relay.ResolvedLabeler) error {
				if stage == "backfill" {
					return sentinel
				}
				return nil
			})
			live := liveFunc(func(context.Context) error { return sentinel })
			if err := Run(ctx, RunConfig{}, res, bf, live, "127.0.0.1:0"); !errors.Is(err, sentinel) {
				t.Fatalf("lost error: %v", err)
			}
		})
	}
}

func TestMetricsBindFailureStopsStartup(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	called := false
	err = Run(context.Background(), RunConfig{}, resolverFunc(func(context.Context) ([]relay.ResolvedLabeler, []relay.SkippedLabeler, error) {
		called = true
		return nil, nil, nil
	}), nil, nil, listener.Addr().String())
	if err == nil || called {
		t.Fatalf("bind failure err=%v resolver called=%v", err, called)
	}
}
