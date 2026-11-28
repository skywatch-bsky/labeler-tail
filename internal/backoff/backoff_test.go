package backoff

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"
)

func recordRetry(cfg Config) (*Retry, *[]time.Duration) {
	waits := new([]time.Duration)
	return New(cfg, func(_ context.Context, d time.Duration) error { *waits = append(*waits, d); return nil }), waits
}
func TestBackoffGrowsAcrossFailures(t *testing.T) {
	r, waits := recordRetry(Config{Base: time.Second, Factor: 2, Cap: time.Minute})
	for range 4 {
		if err := r.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(*waits, []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second}) {
		t.Fatal(*waits)
	}
}
func TestBackoffCapsAtLimit(t *testing.T) {
	r, waits := recordRetry(Config{Base: time.Second, Factor: 2, Cap: 3 * time.Second})
	for range 5 {
		if err := r.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(*waits, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second, 3 * time.Second, 3 * time.Second}) {
		t.Fatal(*waits)
	}
	if got := nextDelay(time.Duration(math.MaxInt64/2+1), 2, time.Duration(math.MaxInt64)); got != time.Duration(math.MaxInt64) {
		t.Fatal(got)
	}
}
func TestBackoffJitterStaysWithinBounds(t *testing.T) {
	r, waits := recordRetry(Config{Base: time.Second, Factor: 1, Cap: time.Minute, Jitter: .2})
	for range 1000 {
		if err := r.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range *waits {
		if d < 800*time.Millisecond || d > 1200*time.Millisecond {
			t.Fatal(d)
		}
	}
	for _, sample := range []float64{0, .5, 1} {
		if d := jitterDelay(time.Minute, time.Minute, .2, sample); d > time.Minute || d < 48*time.Second {
			t.Fatal(d)
		}
	}
}
func TestBackoffReset(t *testing.T) {
	r, waits := recordRetry(Config{Base: time.Second, Factor: 2, Cap: time.Minute})
	for range 3 {
		if err := r.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	r.Reset()
	if err := r.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if (*waits)[3] != time.Second {
		t.Fatal(*waits)
	}
}
func TestBackoffWaitAbortsOnCtxCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := New(Config{}, nil).Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	done := make(chan error, 1)
	r := New(Config{}, func(ctx context.Context, d time.Duration) error { close(entered); return sleepContext(ctx, d) })
	go func() { done <- r.Wait(ctx) }()
	<-entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("wait did not cancel")
	}
}
func TestRetryInstancesAreIndependent(t *testing.T) {
	cfg := Config{Base: time.Second, Factor: 2, Cap: time.Minute}
	a, _ := recordRetry(cfg)
	b, waits := recordRetry(cfg)
	_ = a.Wait(context.Background())
	_ = a.Wait(context.Background())
	_ = b.Wait(context.Background())
	if (*waits)[0] != time.Second {
		t.Fatal(*waits)
	}
}
