// Package policy implements the pure scheduling decision function shared by the
// live path and the simulator.
package policy

import (
	"math"
	"time"

	"github.com/elcoosp/slackline/internal/types"
)

// DefaultMargin is the conservative safety margin added to latency quantiles
// when deciding whether a mode fits in the per-step budget.
const DefaultMargin = 10 * time.Millisecond

// Config tunes the policy.
type Config struct {
	// Margin is added to latency quantiles before comparing them with budget.
	// Zero means DefaultMargin.
	Margin time.Duration
}

// Option customises a policy.
type Option func(*Config)

// WithMargin sets the safety margin.
func WithMargin(d time.Duration) Option {
	return func(c *Config) { c.Margin = d }
}

type defaultPolicy struct {
	margin time.Duration
}

// New creates a default policy. DefaultMargin is used unless WithMargin is given.
func New(opts ...Option) types.Policy {
	cfg := Config{}
	for _, o := range opts {
		o(&cfg)
	}
	return NewWithConfig(cfg)
}

// NewWithConfig creates a policy from cfg.
func NewWithConfig(cfg Config) types.Policy {
	if cfg.Margin == 0 {
		cfg.Margin = DefaultMargin
	}
	return &defaultPolicy{margin: cfg.Margin}
}

// Default returns the default policy instance used throughout the application.
func Default() types.Policy {
	return New()
}

// Decide implements the scheduling decision:
//
//	remaining = task.deadline - now
//	steps_left = max(1, expected_steps - step)
//	budget = remaining / steps_left
//	if deferrable and budget > BatchQ + margin: Batch, rescue at now + budget - RealtimeQ - margin (clamped to >= now)
//	elif !Healthy: Realtime if remaining >= RealtimeQ + margin, else Reject
//	elif budget >= RealtimeQ: Realtime
//	elif remaining >= RealtimeQ: Realtime (task can still finish)
//	else: Reject
func (p *defaultPolicy) Decide(now time.Time, t types.Task, c types.Call, est types.Estimates) types.Decision {
	remaining := t.Deadline.Sub(now)
	if remaining <= 0 {
		return types.Decision{Mode: types.Reject, Reason: "deadline exceeded"}
	}

	stepsLeft := stepsLeft(t.ExpectedSteps, c.Step)
	budget := remaining / time.Duration(stepsLeft)

	batchThreshold := addDuration(est.BatchQ, p.margin)
	if c.Deferrable && batchThreshold < budget {
		rescueOffset := subDuration(subDuration(budget, est.RealtimeQ), p.margin)
		rescueAt := now
		if rescueOffset > 0 {
			rescueAt = now.Add(rescueOffset)
		}
		if rescueAt.Before(now) {
			rescueAt = now
		}
		return types.Decision{
			Mode:     types.Batch,
			RescueAt: rescueAt,
			Reason:   "deferrable, budget exceeds batch quantile",
		}
	}

	realtimeThreshold := addDuration(est.RealtimeQ, p.margin)
	if !est.Healthy {
		if remaining >= realtimeThreshold {
			return types.Decision{
				Mode:   types.Realtime,
				Reason: "provider unhealthy: best-effort realtime, task can still finish",
			}
		}
		return types.Decision{
			Mode:   types.Reject,
			Reason: "provider unhealthy and deadline too tight",
		}
	}

	if budget >= est.RealtimeQ {
		return types.Decision{
			Mode:   types.Realtime,
			Reason: "budget sufficient for realtime",
		}
	}

	if remaining >= realtimeThreshold {
		return types.Decision{
			Mode:   types.Realtime,
			Reason: "insufficient budget but task can still finish",
		}
	}

	return types.Decision{
		Mode:   types.Reject,
		Reason: "deadline too tight",
	}
}

// stepsLeft returns max(1, expected-step) without overflowing int.
func stepsLeft(expected, step int) int {
	if expected <= step {
		return 1
	}
	if step < 0 && expected > math.MaxInt+step {
		return math.MaxInt
	}
	d := expected - step
	if d < 1 {
		return 1
	}
	return d
}

func addDuration(a, b time.Duration) time.Duration {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func subDuration(a, b time.Duration) time.Duration {
	if b > 0 && a < math.MinInt64+b {
		return math.MinInt64
	}
	if b < 0 && a > math.MaxInt64+b {
		return math.MaxInt64
	}
	return a - b
}

// ensure the interface compliance
var _ types.Policy = (*defaultPolicy)(nil)
