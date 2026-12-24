// Package benchmarks contains Go benchmarks for the policy decision path and a
// deterministic replay check. The seed is local to each benchmark; the
// decisions compared during replay are actually used.
package benchmarks

import (
	"math/rand"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/types"
)

func benchInputs(rng *rand.Rand) (types.Task, types.Call, types.Estimates) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	deadline := now.Add(time.Duration(500+rng.Intn(4000)) * time.Millisecond)
	task := types.Task{ID: "bench-task", Deadline: deadline, ExpectedSteps: 1 + rng.Intn(5)}
	call := types.Call{TaskID: "bench-task", Step: 1, IdempotencyKey: "bench-id", Deferrable: rng.Intn(2) == 0}
	est := types.Estimates{
		RealtimeQ: time.Duration(10+rng.Intn(100)) * time.Millisecond,
		BatchQ:    time.Duration(100+rng.Intn(900)) * time.Millisecond,
		Healthy:   rng.Intn(10) != 0,
	}
	return task, call, est
}

func BenchmarkDefaultPolicy_Decide(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	p := policy.New()
	c := clock.NewVirtual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	task, call, est := benchInputs(rng)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = p.Decide(c.Now(), task, call, est)
		c.Advance(10 * time.Millisecond)
	}
}

func BenchmarkPolicyReplay(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	p1 := policy.New()
	p2 := policy.New()
	c := clock.NewVirtual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	task, call, est := benchInputs(rng)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d1 := p1.Decide(c.Now(), task, call, est)
		d2 := p2.Decide(c.Now(), task, call, est)
		if d1.Mode != d2.Mode || d1.Reason != d2.Reason || !d1.RescueAt.Equal(d2.RescueAt) {
			b.Fatalf("replay diverged: %+v vs %+v", d1, d2)
		}
		c.Advance(10 * time.Millisecond)
	}
}

func TestPolicyReplayDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	p := policy.New()
	c := clock.NewVirtual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	for i := 0; i < 1000; i++ {
		task, call, est := benchInputs(rng)
		now := c.Now()
		a := p.Decide(now, task, call, est)
		b := p.Decide(now, task, call, est)
		if a.Mode != b.Mode || a.Reason != b.Reason || !a.RescueAt.Equal(b.RescueAt) {
			t.Fatalf("iteration %d: replay diverged", i)
		}
	}
}
