package scheduler

import (
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
	"time"
)

// Scheduler uses a Policy to make routing decisions for calls.
// It determines whether a call should be processed in realtime or batch mode.
type Scheduler struct {
	policy    types.Policy
	providers map[types.Mode]provider.Provider
}

// New creates a new scheduler with the given policy and providers.
func New(p types.Policy, providers map[types.Mode]provider.Provider) *Scheduler {
	return &Scheduler{
		policy:    p,
		providers: providers,
	}
}

// DecideAndRoute makes a routing decision for the given call using the policy,
// then routes to the appropriate provider.
func (s *Scheduler) DecideAndRoute(now time.Time, t types.Task, c types.Call) (types.Decision, error) {
	est := types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	}

	decision := s.policy.Decide(now, t, c, est)

	// Route to the appropriate provider based on the decision mode
	if _, ok := s.providers[decision.Mode]; ok {
		// In a real implementation, we'd pass context and handle the provider call
		// For now, just return the decision
	}

	return decision, nil
}

// DefaultEstimates provides default latency estimates for policy decisions.
var DefaultEstimates = types.Estimates{
	RealtimeQ: 50 * time.Millisecond,
	BatchQ:    500 * time.Millisecond,
	Healthy:   true,
}
