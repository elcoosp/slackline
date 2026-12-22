package gateway

import (
	"encoding/json"
	"net/http"
	"time"

	"slackline/internal/clock"
	"slackline/internal/provider"
	"slackline/internal/types"
)

// DecisionExplain contains the explanation for a policy decision.
type DecisionExplain struct {
	Mode      string        `json:"mode"`
	Reason    string        `json:"reason"`
	RescueAt  string        `json:"rescue_at,omitempty"`
	Remaining time.Duration `json:"remaining,omitempty"`
}

// Gateway is the HTTP entry point for slackline workflows.
// It accepts POST /decide requests, runs policy, and streams provider calls.
type Gateway struct {
	policy     types.Policy
	provider   provider.Provider
	clock      clock.Caller
	estimates  types.Estimates
	now        time.Time
}

// New creates a new Gateway with the given policy, provider, and clock.
func New(policy types.Policy, provider provider.Provider, clock clock.Caller, estimates types.Estimates, now time.Time) *Gateway {
	return &Gateway{
		policy:    policy,
		provider:  provider,
		clock:     clock,
		estimates: estimates,
		now:       now,
	}
}

// HandleDecide is the HTTP handler for policy decisions.
// It accepts a task and call, makes a policy decision, streams the provider call,
// and returns the decision explanation.
func (g *Gateway) HandleDecide(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse the request body
	var req struct {
		Task    types.Task `json:"task"`
		Call    types.Call `json:"call"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	r.Body.Close()

	// Use the gateway's now time for policy decision
	decision := g.policy.Decide(g.now, req.Task, req.Call, g.estimates)

	// Set response headers
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Slackline-Mode", string(decision.Mode))
	w.Header().Set("X-Slackline-Reason", decision.Reason)

	// Write decision explanation first
	explain := DecisionExplain{
		Mode:      string(decision.Mode),
		Reason:    decision.Reason,
		Remaining: g.now.Add(5 * time.Minute).Sub(g.now),
	}
	enc := json.NewEncoder(w)
	if err := enc.Encode(explain); err != nil {
		return
	}

	// If mode is realtime, stream the provider call using the clock caller
\tif decision.Mode == types.Realtime {
\t\t// Call the provider with the clock caller (gateway's now time)
\t\tdec, err := g.provider.Call(g.clock, req.Call)
\t\tif err != nil {
\t\t\t// Provider call failed - still send the decision
\t\t\t_ = dec
\t\t\tw.WriteHeader(http.StatusBadGateway)
\t\t\t_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
\t\t\treturn
\t\t}
\t\t// Send the provider decision
\t\t_ = json.NewEncoder(w).Encode(map[string]types.Decision{"decision": dec})
\t} else if decision.Mode == types.Batch {
\t\t// For batch mode, still call the provider but with best-effort timing
\t\tdec, err := g.provider.Call(g.clock, req.Call)
\t\tif err != nil {
\t\t\t// Provider call failed - still send the decision
\t\t\t_ = dec
\t\t\tw.WriteHeader(http.StatusBadGateway)
\t\t\t_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
\t\t\treturn
\t\t}
\t\t// Send the provider decision
\t\t_ = json.NewEncoder(w).Encode(map[string]types.Decision{"decision": dec})
\t}
}

// HandleDispatch is the HTTP handler for direct dispatch.
// It bypasses policy and sends directly to the provider with clock caller.
func (g *Gateway) HandleDispatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

}

// HandleDispatch is the HTTP handler for direct dispatch.
// It bypasses policy and sends directly to the provider with clock caller.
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

	// Use the gateway's now time and clock caller
	dec, err := g.provider.Call(g.clock, req.Call)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]types.Decision{"decision": dec})
}