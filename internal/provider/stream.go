package provider

import (
	"context"

	"github.com/elcoosp/slackline/internal/types"
)

// StreamingProvider is implemented by adapters that can forward model output
// incrementally. The gateway streams each delta to SSE clients as it arrives.
type StreamingProvider interface {
	Provider
	// CallStream performs the call and invokes onDelta for every text chunk.
	// It returns the same CallResult (with the final cost) as Call.
	CallStream(ctx context.Context, call types.Call, onDelta func(text string) error) (CallResult, error)
}

// Pinger is implemented by providers that can verify connectivity in a health
// check without issuing a billable request.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Ping implements Pinger for the simulated provider (always reachable).
func (s *Simulated) Ping(context.Context) error { return nil }

// CallStream implements StreamingProvider for the simulated provider. It
// emits the provider id as a single delta after a successful call.
func (s *Simulated) CallStream(ctx context.Context, call types.Call, onDelta func(text string) error) (CallResult, error) {
	res, err := s.Call(ctx, call)
	if err != nil {
		return CallResult{}, err
	}
	if onDelta != nil {
		if derr := onDelta(s.cfg.Name); derr != nil {
			return CallResult{}, derr
		}
	}
	return res, nil
}
