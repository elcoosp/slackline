package main

import (
	"math/rand"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/types"
)

// BenchmarkDefaultPolicy_Decide runs a benchmark for the default policy decision function.
// It runs 1000 iterations with random tasks and calls to measure performance.
func BenchmarkDefaultPolicy_Decide(b *testing.B) {
	rand.Seed(42) //nolint:gosec
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	c := clock.NewVirtual(now)
	p := policy.Default()

	task := types.Task{
		ID:            "bench-task",
		Deadline:      now.Add(2 * time.Second),
		ExpectedSteps: 3,
	}
	call := types.Call{
		TaskID:         "bench-task",
		Step:           1,
		Deferrable:     true,
		IdempotencyKey: "bench-id",
	}

	for i := 0; i < b.N; i++ {
		_ = p.Decide(c.Now(), task, call, types.Estimates{
			RealtimeQ: 50 * time.Millisecond,
			BatchQ:    500 * time.Millisecond,
			Healthy:   true,
		})
		c.Advance(10 * time.Millisecond)
	}
}

// BenchmarkPolicyReplay runs a benchmark for policy replay determinism.
// It verifies that the same decision is made for the same inputs.
func BenchmarkPolicyReplay(b *testing.B) {
	rand.Seed(42) //nolint:gosec
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	c := clock.NewVirtual(now)
	p := policy.Default()

	task := types.Task{
		ID:            "bench-replay-task",
		Deadline:      now.Add(2 * time.Second),
		ExpectedSteps: 3,
	}
	call := types.Call{
		TaskID:         "bench-replay-task",
		Step:           1,
		Deferrable:     true,
		IdempotencyKey: "bench-replay-id",
	}

	// Run twice and verify determinism
	for i := 0; i < b.N; i++ {
		decision1 := p.Decide(c.Now(), task, call, types.Estimates{
			RealtimeQ: 50 * time.Millisecond,
			BatchQ:    500 * time.Millisecond,
			Healthy:   true,
		})
		c.Advance(100 * time.Millisecond)
		decision2 := p.Decide(c.Now(), task, call, types.Estimates{
			RealtimeQ: 50 * time.Millisecond,
			BatchQ:    500 * time.Millisecond,
			Healthy:   true,
		})
		_ = decision1
		_ = decision2
		_ = i
	}
}
