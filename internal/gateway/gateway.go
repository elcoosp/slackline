package gateway

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// DecisionExplain contains the explanation for a policy decision.
type DecisionExplain struct {
	Mode      string        `json:"mode"`
	Reason    string        `json:"reason"`
	RescueAt  string        `json:"rescue_at,omitempty"`
	Remaining time.Duration `json:"remaining,omitempty"`
}

// Gateway is the HTTP entry point for slackline workflows.
// It accepts POST /decide requests, runs policy, and routes to the provider.
type Gateway struct {
	policy    types.Policy
	provider  provider.Provider
	clock     clock.Clock
	estimates types.Estimates
	now       time.Time
}

// New creates a new Gateway with the given policy, provider, clock, estimates and reference time.
func New(p types.Policy, prov provider.Provider, c clock.Clock, estimates types.Estimates, now time.Time) *Gateway {
	return &Gateway{
		policy:    p,
		provider:  prov,
		clock:     c,
		estimates: estimates,
		now:       now,
	}
}

// HandleDecide is the HTTP handler for policy decisions.
// It accepts a task and a call, makes a policy decision, calls the provider,
// and returns the decision explanation.
func (g *Gateway) HandleDecide(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Task types.Task `json:"task"`
		Call types.Call `json:"call"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	r.Body.Close()

	decision := g.policy.Decide(g.now, req.Task, req.Call, g.estimates)

	explain := DecisionExplain{
		Mode:      decision.Mode.String(),
		Reason:    decision.Reason,
		Remaining: req.Task.Deadline.Sub(g.now),
	}
	if !decision.RescueAt.IsZero() {
		explain.RescueAt = decision.RescueAt.UTC().Format(time.RFC3339Nano)
	}

	if decision.Mode == types.Reject {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Slackline-Mode", decision.Mode.String())
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(explain)
		return
	}

	res, err := g.provider.Call(r.Context(), req.Call)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Slackline-Mode", decision.Mode.String())
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Slackline-Mode", decision.Mode.String())
	_ = json.NewEncoder(w).Encode(map[string]any{
		"decision": explain,
		"result":   res,
	})
}

// HandleDispatch is the HTTP handler for direct dispatch.
// It bypasses policy and sends directly to the provider.
func (g *Gateway) HandleDispatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Call types.Call `json:"call"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	r.Body.Close()

	res, err := g.provider.Call(r.Context(), req.Call)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]provider.CallResult{"result": res})
}
