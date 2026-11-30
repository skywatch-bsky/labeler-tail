package backfill

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/skywatch-bsky/label-consumer/internal/backoff"
	"github.com/skywatch-bsky/label-consumer/internal/relay"
	"github.com/skywatch-bsky/label-consumer/internal/storage"
)

type completion struct{ did, endpoint string }

type fakeStore struct {
	mu          sync.Mutex
	status      *storage.BackfillStatus
	cursor      *int64
	statusErr   error
	cursorErr   error
	completeErr error
	completed   []completion
	readCount   int
	contexts    []context.Context
}

func (s *fakeStore) GetBackfillStatus(ctx context.Context, _ string) (*storage.BackfillStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contexts = append(s.contexts, ctx)
	return s.status, s.statusErr
}

func (s *fakeStore) ReadDirectCursor(ctx context.Context, _, _ string) (*int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contexts = append(s.contexts, ctx)
	s.readCount++
	return s.cursor, s.cursorErr
}

func (s *fakeStore) MarkBackfillComplete(ctx context.Context, did, endpoint string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contexts = append(s.contexts, ctx)
	if s.completeErr != nil {
		return s.completeErr
	}
	s.completed = append(s.completed, completion{did, endpoint})
	return nil
}

type sessionFunc func(context.Context) error

func (f sessionFunc) Run(ctx context.Context) error { return f(ctx) }

func testLabeler() relay.ResolvedLabeler {
	target := int64(42)
	return relay.ResolvedLabeler{DID: "did:plc:example", Endpoint: "labeler.example", LastUpstreamSeq: &target}
}

func retryConfig() backoff.Config {
	return backoff.Config{Base: time.Second, Factor: 2, Cap: time.Minute}
}

func noSleep(ctx context.Context, _ time.Duration) error { return ctx.Err() }

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })
	return &output
}

func TestCompletedBackfillSkipped(t *testing.T) {
	store := &fakeStore{status: &storage.BackfillStatus{Complete: true}}
	created := 0
	err := Run(t.Context(), Config{}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
		created++
		return sessionFunc(func(context.Context) error { return nil })
	}, retryConfig(), noSleep)
	if err != nil || created != 0 || store.readCount != 0 || len(store.completed) != 0 {
		t.Fatalf("err=%v sessions=%d cursor reads=%d completions=%v", err, created, store.readCount, store.completed)
	}
}

func TestStoredCursorAtTargetCompletesImmediately(t *testing.T) {
	for _, cursor := range []int64{42, 43} {
		t.Run(fmt.Sprint(cursor), func(t *testing.T) {
			store := &fakeStore{cursor: &cursor}
			created := 0
			err := Run(t.Context(), Config{}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
				created++
				return nil
			}, retryConfig(), noSleep)
			if err != nil || created != 0 || !reflect.DeepEqual(store.completed, []completion{{"did:plc:example", "labeler.example"}}) {
				t.Fatalf("err=%v sessions=%d completions=%v", err, created, store.completed)
			}
		})
	}
}

func TestStoredCursorRecheckedAfterSessionError(t *testing.T) {
	for _, saveOnAttempt := range []int{1, 2} {
		for _, cursor := range []int64{42, 43} {
			t.Run(fmt.Sprintf("attempt_%d/cursor_%d", saveOnAttempt, cursor), func(t *testing.T) {
				output := captureLogs(t)
				store := &fakeStore{}
				attempts := 0
				parent := t.Context()
				err := Run(parent, Config{}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
					attempts++
					return sessionFunc(func(context.Context) error {
						if attempts == saveOnAttempt {
							store.mu.Lock()
							store.cursor = &cursor
							store.mu.Unlock()
						}
						return errors.New("session failed after saving progress")
					})
				}, retryConfig(), noSleep)
				if err != nil || attempts != saveOnAttempt || !reflect.DeepEqual(store.completed, []completion{{"did:plc:example", "labeler.example"}}) {
					t.Fatalf("err=%v attempts=%d completions=%v", err, attempts, store.completed)
				}
				if strings.Contains(output.String(), "deferred") {
					t.Fatalf("completed backfill was deferred: %s", output.String())
				}
				for _, ctx := range store.contexts {
					if ctx != parent {
						t.Fatal("store operation did not use parent context")
					}
				}
			})
		}
	}
}

func TestDrainToTargetMarksComplete(t *testing.T) {
	for _, cfg := range []Config{{}, {MaxDrain: time.Second, IdleTimeout: 100 * time.Millisecond}} {
		t.Run(fmt.Sprint(cfg), func(t *testing.T) {
			cursor := int64(41)
			store := &fakeStore{cursor: &cursor}
			var received SessionConfig
			var attemptCtx context.Context
			var sessionErr error
			parent := t.Context()
			err := Run(parent, cfg, store, []relay.ResolvedLabeler{testLabeler()}, func(sc SessionConfig) Session {
				received = sc
				return sessionFunc(func(ctx context.Context) error {
					attemptCtx = ctx
					if _, ok := ctx.Deadline(); ok || sc.OnProgress == nil {
						sessionErr = errors.New("target attempt needs a progress hook and no fixed deadline")
					}
					return sessionErr
				})
			}, retryConfig(), noSleep)
			if err != nil || sessionErr != nil {
				t.Fatalf("Run error=%v session error=%v", err, sessionErr)
			}
			if received.Endpoint != "labeler.example" || received.LabelerDID != "did:plc:example" || received.InitialCursor == nil || *received.InitialCursor != 0 || received.TargetSeq == nil || *received.TargetSeq != 42 {
				t.Fatalf("session config=%+v", received)
			}
			want := cfg
			if want.MaxDrain == 0 {
				want = Config{MaxDrain: 30 * time.Minute, IdleTimeout: time.Minute}
			}
			if received.MaxDrain != want.MaxDrain || received.IdleTimeout != want.IdleTimeout {
				t.Fatalf("durations=%v/%v want %v", received.MaxDrain, received.IdleTimeout, want)
			}
			if attemptCtx == nil || !errors.Is(attemptCtx.Err(), context.Canceled) {
				t.Fatalf("attempt context not released: %v", attemptCtx)
			}
			if !reflect.DeepEqual(store.completed, []completion{{"did:plc:example", "labeler.example"}}) {
				t.Fatalf("completions=%v", store.completed)
			}
			for _, ctx := range store.contexts {
				if ctx != parent {
					t.Fatal("store operation did not use parent context")
				}
			}
		})
	}
}

func TestNilTargetIdleSessionRecordsCompletion(t *testing.T) {
	labeler := testLabeler()
	labeler.LastUpstreamSeq = nil
	store := &fakeStore{}
	var target *int64
	err := Run(t.Context(), Config{}, store, []relay.ResolvedLabeler{labeler}, func(cfg SessionConfig) Session {
		target = cfg.TargetSeq
		return sessionFunc(func(context.Context) error { return nil })
	}, retryConfig(), noSleep)
	if err != nil || target != nil || len(store.completed) != 1 {
		t.Fatalf("err=%v target=%v completions=%v", err, target, store.completed)
	}
}

func TestThreeFailuresDeferWithWarning(t *testing.T) {
	output := captureLogs(t)
	store := &fakeStore{}
	attempts, waits := 0, 0
	err := Run(t.Context(), Config{}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
		attempts++
		return sessionFunc(func(context.Context) error { return errors.New("network unavailable") })
	}, retryConfig(), func(context.Context, time.Duration) error { waits++; return nil })
	if err != nil || attempts != MaxAttempts || waits != MaxAttempts-1 || len(store.completed) != 0 {
		t.Fatalf("err=%v attempts=%d waits=%d completions=%v", err, attempts, waits, store.completed)
	}
	for _, text := range []string{"warning", "did:plc:example", "deferred", "the drain will be retried on the next process restart", "events whose sequences fall below already-applied progress are not recoverable by retrying"} {
		if !strings.Contains(output.String(), text) {
			t.Errorf("missing %q in log: %s", text, output.String())
		}
	}
}

func TestFailTwiceThenSucceed(t *testing.T) {
	store := &fakeStore{}
	attempts := 0
	var contexts []context.Context
	err := Run(t.Context(), Config{}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
		attempts++
		return sessionFunc(func(ctx context.Context) error {
			contexts = append(contexts, ctx)
			if attempts < 3 {
				return errors.New("temporary failure")
			}
			return nil
		})
	}, retryConfig(), noSleep)
	if err != nil || attempts != 3 || len(store.completed) != 1 {
		t.Fatalf("err=%v attempts=%d completions=%v", err, attempts, store.completed)
	}
	for _, ctx := range contexts {
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Errorf("attempt context not released: %v", ctx.Err())
		}
	}
}

func TestCtxCancelMidDrainReturnsParentError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := &fakeStore{}
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- Run(ctx, Config{}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
			return sessionFunc(func(ctx context.Context) error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			})
		}, retryConfig(), noSleep)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("drain did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || len(store.completed) != 0 {
			t.Fatalf("err=%v completions=%v", err, store.completed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

func TestMaxDrainDeadlineCountsAsFailedAttempt(t *testing.T) {
	for _, returnNil := range []bool{false, true} {
		t.Run(fmt.Sprint(returnNil), func(t *testing.T) {
			store := &fakeStore{}
			attempts := 0
			var sessionErr error
			err := Run(t.Context(), Config{MaxDrain: 50 * time.Millisecond}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
				attempts++
				return sessionFunc(func(ctx context.Context) error {
					<-ctx.Done()
					if !errors.Is(context.Cause(ctx), errDrainStalled) {
						sessionErr = fmt.Errorf("attempt ended with cause %v", context.Cause(ctx))
					}
					if returnNil {
						return nil
					}
					return ctx.Err()
				})
			}, retryConfig(), noSleep)
			if err != nil || sessionErr != nil || attempts != 3 || len(store.completed) != 0 {
				t.Fatalf("err=%v session error=%v attempts=%d completions=%v", err, sessionErr, attempts, store.completed)
			}
		})
	}
}

func TestProgressKeepsTargetDrainAlive(t *testing.T) {
	store := &fakeStore{}
	attempts := 0
	err := Run(t.Context(), Config{MaxDrain: 50 * time.Millisecond}, store, []relay.ResolvedLabeler{testLabeler()}, func(sc SessionConfig) Session {
		attempts++
		return sessionFunc(func(ctx context.Context) error {
			if sc.OnProgress == nil {
				return errors.New("missing progress hook")
			}
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			// Eight persisted batches take more than three drain windows.
			for seq := int64(1); seq <= 8; seq++ {
				select {
				case <-ctx.Done():
					return context.Cause(ctx)
				case <-ticker.C:
					sc.OnProgress(seq)
				}
			}
			sc.OnProgress(*sc.TargetSeq)
			return nil
		})
	}, retryConfig(), noSleep)
	if err != nil || attempts != 1 || len(store.completed) != 1 {
		t.Fatalf("err=%v attempts=%d completions=%v", err, attempts, store.completed)
	}
}

func TestTargetDrainStallStillTimesOut(t *testing.T) {
	output := captureLogs(t)
	store := &fakeStore{}
	attempts := 0
	var causes []error
	err := Run(t.Context(), Config{MaxDrain: 50 * time.Millisecond}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
		attempts++
		return sessionFunc(func(ctx context.Context) error {
			<-ctx.Done()
			causes = append(causes, context.Cause(ctx))
			return fmt.Errorf("session canceled: %w", ctx.Err())
		})
	}, retryConfig(), noSleep)
	if err != nil || attempts != MaxAttempts || len(store.completed) != 0 {
		t.Fatalf("err=%v attempts=%d completions=%v", err, attempts, store.completed)
	}
	for _, cause := range causes {
		if !errors.Is(cause, errDrainStalled) {
			t.Errorf("cause=%v", cause)
		}
	}
	if !strings.Contains(output.String(), "deferred") || !strings.Contains(output.String(), errDrainStalled.Error()) {
		t.Fatalf("missing stall diagnosis in defer warning: %s", output.String())
	}
}

func TestNilTargetKeepsWallClockCap(t *testing.T) {
	for _, returnNil := range []bool{false, true} {
		t.Run(fmt.Sprint(returnNil), func(t *testing.T) {
			labeler := testLabeler()
			labeler.LastUpstreamSeq = nil
			progressTicks := 0
			err := drainAttempt(t.Context(), Config{MaxDrain: 50 * time.Millisecond}, labeler, func(sc SessionConfig) Session {
				if sc.OnProgress != nil {
					t.Error("nil-target attempt received reset hook")
				}
				return sessionFunc(func(ctx context.Context) error {
					if _, ok := ctx.Deadline(); !ok {
						t.Error("nil-target attempt has no fixed deadline")
					}
					ticker := time.NewTicker(5 * time.Millisecond)
					defer ticker.Stop()
					for {
						select {
						case <-ctx.Done():
							if returnNil {
								return nil
							}
							return ctx.Err()
						case <-ticker.C:
							progressTicks++
							if sc.OnProgress != nil {
								sc.OnProgress(int64(progressTicks))
							}
						}
					}
				})
			})
			if !errors.Is(err, context.DeadlineExceeded) || progressTicks == 0 {
				t.Fatalf("err=%v progress ticks=%d", err, progressTicks)
			}
		})
	}
}

func TestDrainAttemptJoinsWatchdog(t *testing.T) {
	failure := errors.New("session failure")
	for _, name := range []string{"nil session", "immediate error", "success", "stall", "parent cancellation"} {
		t.Run(name, func(t *testing.T) {
			parent, cancel := context.WithCancel(t.Context())
			defer cancel()
			var watchdog *attemptWatchdog
			window := time.Hour
			if name == "stall" {
				window = 10 * time.Millisecond
			}
			err := drainAttemptWithWatchdog(parent, Config{MaxDrain: window}, testLabeler(), func(SessionConfig) Session {
				if name == "nil session" {
					return nil
				}
				return sessionFunc(func(ctx context.Context) error {
					switch name {
					case "immediate error":
						return failure
					case "parent cancellation":
						cancel()
						fallthrough
					case "stall":
						<-ctx.Done()
						return ctx.Err()
					default:
						return nil
					}
				})
			}, func(ctx context.Context, window time.Duration) (*attemptWatchdog, func(int64), func()) {
				w, reset, stop := startAttemptWatchdog(ctx, window)
				watchdog = w
				return w, reset, stop
			})
			select {
			case <-watchdog.done:
			default:
				t.Fatal("drain attempt returned before watchdog joined")
			}
			switch name {
			case "success":
				if err != nil {
					t.Fatal(err)
				}
			case "stall":
				if !errors.Is(err, errDrainStalled) {
					t.Fatalf("err=%v", err)
				}
			case "parent cancellation":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("err=%v", err)
				}
			case "immediate error":
				if !errors.Is(err, failure) {
					t.Fatalf("err=%v", err)
				}
			default:
				if err == nil {
					t.Fatal("nil session accepted")
				}
			}
		})
	}
}

func TestWatchdogStopJoins(t *testing.T) {
	watchdog, _, stop := startAttemptWatchdog(t.Context(), time.Hour)
	stop()
	stop()
	select {
	case <-watchdog.done:
	default:
		t.Fatal("stop returned before watchdog joined")
	}
	if !errors.Is(watchdog.Err(), context.Canceled) {
		t.Fatalf("context error=%v", watchdog.Err())
	}
}

func TestWatchdogResetDefersCancel(t *testing.T) {
	watchdog, reset, stop := startAttemptWatchdog(t.Context(), 50*time.Millisecond)
	defer stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for seq := int64(0); seq < 8; seq++ {
		select {
		case <-watchdog.Done():
			t.Fatalf("watchdog canceled during progress: %v", context.Cause(watchdog))
		case <-ticker.C:
			// Replay batches below applied progress must still reset the window.
			reset(0)
		}
	}
	select {
	case <-watchdog.Done():
	case <-time.After(time.Second):
		t.Fatal("watchdog never stalled after progress stopped")
	}
	if !errors.Is(context.Cause(watchdog), errDrainStalled) {
		t.Fatalf("cause=%v", context.Cause(watchdog))
	}
}

func TestWatchdogStallsWithoutProgress(t *testing.T) {
	watchdog, _, stop := startAttemptWatchdog(t.Context(), 10*time.Millisecond)
	defer stop()
	select {
	case <-watchdog.Done():
	case <-time.After(time.Second):
		t.Fatal("watchdog never stalled")
	}
	if !errors.Is(context.Cause(watchdog), errDrainStalled) {
		t.Fatalf("cause=%v", context.Cause(watchdog))
	}
}

func TestWatchdogTinyWindowNoPanic(t *testing.T) {
	store := &fakeStore{}
	attempts := 0
	err := Run(t.Context(), Config{MaxDrain: time.Nanosecond}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
		attempts++
		return sessionFunc(func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
	}, retryConfig(), noSleep)
	if err != nil || attempts != MaxAttempts || len(store.completed) != 0 {
		t.Fatalf("err=%v attempts=%d completions=%v", err, attempts, store.completed)
	}
}

func TestEachLabelerGetsOwnRetryState(t *testing.T) {
	store := &fakeStore{}
	labelers := []relay.ResolvedLabeler{testLabeler(), {DID: "did:plc:second", Endpoint: "second.example"}}
	var mu sync.Mutex
	var delays []time.Duration
	attempts := map[string]int{}
	err := Run(t.Context(), Config{}, store, labelers, func(cfg SessionConfig) Session {
		mu.Lock()
		attempts[cfg.LabelerDID]++
		mu.Unlock()
		return sessionFunc(func(context.Context) error { return errors.New("unavailable") })
	}, retryConfig(), func(_ context.Context, d time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		delays = append(delays, d)
		return nil
	})
	slices.Sort(delays)
	if err != nil || !reflect.DeepEqual(delays, []time.Duration{time.Second, time.Second, 2 * time.Second, 2 * time.Second}) || attempts["did:plc:example"] != 3 || attempts["did:plc:second"] != 3 {
		t.Fatalf("err=%v delays=%v attempts=%v", err, delays, attempts)
	}
}

func TestStoreFailuresDeferWithWarning(t *testing.T) {
	failure := errors.New("store unavailable")
	for name, store := range map[string]*fakeStore{
		"status": {statusErr: failure}, "cursor": {cursorErr: failure}, "completion": {completeErr: failure},
	} {
		t.Run(name, func(t *testing.T) {
			output := captureLogs(t)
			err := Run(t.Context(), Config{}, store, []relay.ResolvedLabeler{testLabeler()}, func(SessionConfig) Session {
				return sessionFunc(func(context.Context) error { return nil })
			}, retryConfig(), noSleep)
			if err != nil || len(store.completed) != 0 || !strings.Contains(output.String(), "deferred") || !strings.Contains(output.String(), failure.Error()) {
				t.Fatalf("err=%v completions=%v log=%s", err, store.completed, output.String())
			}
		})
	}
}

func TestLabelersDrainInParallel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := &fakeStore{}
	allStarted := make(chan struct{})
	var mu sync.Mutex
	started := 0
	err := Run(ctx, Config{}, store, []relay.ResolvedLabeler{testLabeler(), {DID: "did:plc:second", Endpoint: "second.example"}}, func(SessionConfig) Session {
		return sessionFunc(func(ctx context.Context) error {
			mu.Lock()
			started++
			if started == 2 {
				close(allStarted)
			}
			mu.Unlock()
			select {
			case <-allStarted:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		})
	}, retryConfig(), noSleep)
	if err != nil || len(store.completed) != 2 {
		t.Fatalf("err=%v completions=%v", err, store.completed)
	}
}
