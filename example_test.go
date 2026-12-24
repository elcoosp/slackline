package slackline_test

import (
	"fmt"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// Example shows a deterministic policy decision for a deferrable call that has
// more budget than the batch latency quantile, so it is deferred.
func Example() {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := clock.NewVirtual(now)
	p := policy.New()

	prov := provider.NewSimulatedProvider(
		"openai-realtime",
		types.Realtime,
		[]struct {
			Fraction float64
			Price    float64
		}{{Fraction: 0.5, Price: 0.01}, {Fraction: 1.0, Price: 0.05}},
		[]struct {
			Fraction float64
			Duration time.Duration
		}{{Fraction: 0.5, Duration: 10 * time.Millisecond}, {Fraction: 1.0, Duration: 100 * time.Millisecond}},
		0.05,
		100,
	)
	defer prov.Close()

	c.Advance(100 * time.Millisecond)
	_ = p
	_ = prov
	decision := p.Decide(c.Now(), types.Task{
		ID:            "task-001",
		Deadline:      now.Add(2 * time.Second),
		ExpectedSteps: 3,
	}, types.Call{
		TaskID:         "task-001",
		Step:           1,
		IdempotencyKey: "idem-001",
		Deferrable:     true,
	}, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	})
	fmt.Println(decision.Mode, "|", decision.Reason)
	// Output: batch | deferrable, budget exceeds batch quantile
}
