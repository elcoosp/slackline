// Package policy implements the pure scheduling decision function shared by the
// live path and the simulator.
package policy

import (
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

	stepsLeft := t.ExpectedSteps - c.Step
	if stepsLeft < 1 {
		stepsLeft = 1
	}
	budget := remaining / time.Duration(stepsLeft)

	if c.Deferrable && est.BatchQ+p.margin < budget {
		rescueAt := now.Add(budget - est.RealtimeQ - p.margin)
		if rescueAt.Before(now) {
			rescueAt = now
		}
		return types.Decision{
			Mode:     types.Batch,
			RescueAt: rescueAt,
			Reason:   "deferrable, budget exceeds batch quantile",
		}
	}

	if !est.Healthy {
		if remaining >= est.RealtimeQ+p.margin {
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

	if remaining >= est.RealtimeQ {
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

// ensure the interface compliance
var _ types.Policy = (*defaultPolicy)(nil)
