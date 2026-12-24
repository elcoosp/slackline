package policy

import (
	"github.com/elcoosp/slackline/internal/types"
	"time"
)

// defaultPolicy implements the scheduling decision logic described in the architecture.
type defaultPolicy struct{}

// New creates a new default policy instance.
func New() types.Policy {
	return &defaultPolicy{}
}

// Default returns the default policy instance used throughout the application.
func Default() types.Policy {
	return New()
}

// Decide implements the scheduling decision logic:
//
//	remaining = task.deadline - now
//	steps_left = max(1, expected_steps - step)
//	budget = remaining / steps_left
//	if deferrable and budget > BatchQ + margin: Batch, rescue at now + budget - RealtimeQ - margin
//	elif budget >= RealtimeQ: Realtime
//	else: Realtime if the task can still finish, else reject/degrade
func (p *defaultPolicy) Decide(now time.Time, t types.Task, c types.Call, est types.Estimates) types.Decision {
	remaining := t.Deadline.Sub(now)
	if remaining <= 0 {
		// Deadline exceeded, must use best-effort mode
		return types.Decision{
			Mode:   types.Realtime,
			Reason: "deadline exceeded",
		}
	}

	steps_left := int(float64(t.ExpectedSteps) - float64(c.Step))
	if steps_left < 1 {
		steps_left = 1
	}
	budget := remaining / time.Duration(steps_left)

	margin := 10 * time.Millisecond // conservative margin for scheduling

	if c.Deferrable && budget > est.BatchQ+margin {
		// Deferrable work can go batch if budget exceeds batch quantile + margin
		rescueAt := now.Add(budget - est.RealtimeQ - margin)
		return types.Decision{
			Mode:     types.Batch,
			RescueAt: rescueAt,
			Reason:   "deferrable, budget exceeds batch quantile",
		}
	}

	if budget >= est.RealtimeQ {
		// Enough budget for realtime
		return types.Decision{
			Mode:   types.Realtime,
			Reason: "budget sufficient for realtime",
		}
	}

	// Insufficient budget; if there's any time left, try realtime, else degrade
	if remaining > est.RealtimeQ {
		return types.Decision{
			Mode:   types.Realtime,
			Reason: "insufficient budget but task can still finish",
		}
	}

	// Give up - reject/degrade
	return types.Decision{
		Mode:   types.Realtime,
		Reason: "deadline too tight, degrade",
	}
}

// ensure the interface compliance
var _ types.Policy = (*defaultPolicy)(nil)
