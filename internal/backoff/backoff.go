// pattern: Imperative Shell
package backoff

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

// Config is shared configuration, not shared retry state. Factor is a dimensionless
// multiplier (2), despite its duration type; it is not a duration such as 2*time.Second.
type Config struct {
	Base, Factor, Cap time.Duration
	Jitter            float64
}

// Retry belongs to one retry loop and is not safe for concurrent use.
type Retry struct {
	cfg     Config
	current time.Duration
	sleep   func(context.Context, time.Duration) error
}

// New normalizes invalid settings. A zero Config uses 1s, factor 2, cap 60s,
// and no jitter; set Jitter to 0.2 for the production jitter policy.
func New(cfg Config, sleep func(context.Context, time.Duration) error) *Retry {
	if cfg.Base <= 0 {
		cfg.Base = time.Second
	}
	if cfg.Factor < 1 {
		cfg.Factor = 2
	}
	if cfg.Cap <= 0 {
		cfg.Cap = time.Minute
	}
	if cfg.Base > cfg.Cap {
		cfg.Base = cfg.Cap
	}
	if math.IsNaN(cfg.Jitter) || cfg.Jitter < 0 {
		cfg.Jitter = 0
	}
	if cfg.Jitter > 1 {
		cfg.Jitter = 1
	}
	if sleep == nil {
		sleep = sleepContext
	}
	return &Retry{cfg: cfg, current: cfg.Base, sleep: sleep}
}

func (r *Retry) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := jitterDelay(r.current, r.cfg.Cap, r.cfg.Jitter, rand.Float64())
	if err := r.sleep(ctx, delay); err != nil {
		return err
	}
	r.current = nextDelay(r.current, r.cfg.Factor, r.cfg.Cap)
	return ctx.Err()
}

func (r *Retry) Reset() { r.current = r.cfg.Base }

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
