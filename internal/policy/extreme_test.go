package policy

import (
	"math"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/types"
)

func TestExtremeStepArithmeticDoesNotOverflow(t *testing.T) {
	now := t0
	task := types.Task{ID: "t", Deadline: now.Add(time.Second), ExpectedSteps: math.MaxInt}
	call := types.Call{TaskID: "t", Step: math.MinInt, IdempotencyKey: "k", Deferrable: true}
	est := types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true}
	got := New().Decide(now, task, call, est)
	if got.Mode != types.Realtime || got.Reason != "insufficient budget but task can still finish" {
		t.Fatalf("extreme step = %+v, want realtime fallback for tight per-step budget", got)
	}

	task = types.Task{ID: "t", Deadline: now.Add(time.Second), ExpectedSteps: math.MinInt}
	call = types.Call{TaskID: "t", Step: 1, IdempotencyKey: "k", Deferrable: false}
	got = New().Decide(now, task, call, est)
	if got.Mode != types.Realtime || got.Reason != "budget sufficient for realtime" {
		t.Fatalf("min expected steps = %+v, want realtime", got)
	}

	task = types.Task{ID: "t", Deadline: now.Add(time.Second), ExpectedSteps: math.MaxInt}
	call = types.Call{TaskID: "t", Step: -1, IdempotencyKey: "k", Deferrable: false}
	call.Step = -1
	got = New().Decide(now, task, call, est)
	if got.Mode != types.Realtime {
		t.Fatalf("max expected steps = %+v, want realtime", got)
	}
}

func TestExtremeDurationEstimatesSaturate(t *testing.T) {
	now := t0
	task := types.Task{ID: "t", Deadline: now.Add(time.Second), ExpectedSteps: 1}
	call := types.Call{TaskID: "t", Step: 1, IdempotencyKey: "k", Deferrable: true}

	est := types.Estimates{RealtimeQ: math.MaxInt64, BatchQ: math.MaxInt64, Healthy: true}
	p := New(WithMargin(time.Duration(math.MaxInt64)))
	got := p.Decide(now, task, call, est)
	if got.Mode != types.Reject || got.Reason != "deadline too tight" {
		t.Fatalf("saturated thresholds = %+v, want deadline too tight", got)
	}

	// A huge realtime estimate with a tiny batch estimate still fits batch,
	// and the rescue offset saturates below now instead of wrapping positive.
	task.Deadline = now.Add(100 * time.Millisecond)
	est = types.Estimates{RealtimeQ: math.MaxInt64, BatchQ: 0, Healthy: true}
	got = New().Decide(now, task, call, est)
	if got.Mode != types.Batch {
		t.Fatalf("batch with saturated realtime estimate = %+v, want batch", got)
	}
	if !got.RescueAt.Equal(now) {
		t.Fatalf("rescue = %v, want clamped to now %v", got.RescueAt.Sub(now), now)
	}
}

func TestZeroEstimatesAndDeterminism(t *testing.T) {
	now := t0
	task := types.Task{ID: "t", Deadline: now.Add(time.Second), ExpectedSteps: 2}
	est := types.Estimates{}
	for _, deferrable := range []bool{false, true} {
		call := types.Call{TaskID: "t", Step: 1, IdempotencyKey: "k", Deferrable: deferrable}
		p := New()
		first := p.Decide(now, task, call, est)
		for i := 0; i < 100; i++ {
			got := p.Decide(now, task, call, est)
			if got != first {
				t.Fatalf("non-deterministic decision: %+v vs %+v", got, first)
			}
		}
		if first.Mode == types.Reject {
			t.Fatalf("zero estimates rejected second step: %+v", first)
		}
	}
}
