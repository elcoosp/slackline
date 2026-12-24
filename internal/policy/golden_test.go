package policy

import (
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/types"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type goldenCase struct {
	name       string
	deadline   time.Duration // relative to now
	expected   int
	step       int
	deferrable bool
	est        types.Estimates
	margin     time.Duration // zero means default
	wantMode   types.Mode
	wantReason string
	wantRescue time.Duration // relative to now; ignored unless wantHasRescue
	hasRescue  bool
}

func defaultEst() types.Estimates {
	return types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true}
}

func TestGoldenDecisions(t *testing.T) {
	ms := time.Millisecond
	cases := []goldenCase{
		// Past / zero deadlines always reject.
		{"past deadline", -time.Second, 3, 1, true, defaultEst(), 0, types.Reject, "deadline exceeded", 0, false},
		{"deadline equals now", 0, 3, 1, false, defaultEst(), 0, types.Reject, "deadline exceeded", 0, false},

		// Generous, non-deferrable.
		{"generous realtime", 5 * time.Second, 3, 1, false, defaultEst(), 0, types.Realtime, "budget sufficient for realtime", 0, false},

		// Deferrable: batch + rescue arithmetic.
		{"deferrable generous", 2 * time.Second, 3, 1, true, defaultEst(), 0, types.Batch, "deferrable, budget exceeds batch quantile", 940 * ms, true},
		{"deferrable boundary equal", 1020 * ms, 3, 1, true, defaultEst(), 0, types.Realtime, "budget sufficient for realtime", 0, false},
		{"deferrable just over boundary", 1022 * ms, 3, 1, true, defaultEst(), 0, types.Batch, "deferrable, budget exceeds batch quantile", 451 * ms, true},
		{"deferrable budget below batchQ", time.Second, 3, 1, true, defaultEst(), 0, types.Realtime, "budget sufficient for realtime", 0, false},
		{"deferrable batchQ zero", 100 * ms, 2, 1, true, types.Estimates{RealtimeQ: 50 * ms, BatchQ: 0, Healthy: true}, 0, types.Batch, "deferrable, budget exceeds batch quantile", 40 * ms, true},

		// Multi-step tightness.
		{"tight budget but finishable", 120 * ms, 5, 1, false, defaultEst(), 0, types.Realtime, "insufficient budget but task can still finish", 0, false},
		{"too tight", 30 * ms, 5, 1, false, defaultEst(), 0, types.Reject, "deadline too tight", 0, false},
		{"last step uses full remaining", 120 * ms, 5, 5, false, defaultEst(), 0, types.Realtime, "budget sufficient for realtime", 0, false},
		{"step beyond expected clamps to one", 120 * ms, 5, 9, false, defaultEst(), 0, types.Realtime, "budget sufficient for realtime", 0, false},
		{"zero expected steps", 120 * ms, 0, 1, false, defaultEst(), 0, types.Realtime, "budget sufficient for realtime", 0, false},
		{"step zero", 40 * ms, 1, 0, false, defaultEst(), 0, types.Reject, "deadline too tight", 0, false},

		// Unhealthy provider.
		{"unhealthy generous", 5 * time.Second, 3, 1, false, types.Estimates{RealtimeQ: 50 * ms, BatchQ: 500 * ms, Healthy: false}, 0, types.Realtime, "provider unhealthy: best-effort realtime, task can still finish", 0, false},
		{"unhealthy tight", 40 * ms, 3, 1, false, types.Estimates{RealtimeQ: 50 * ms, BatchQ: 500 * ms, Healthy: false}, 0, types.Reject, "provider unhealthy and deadline too tight", 0, false},
		{"unhealthy deferrable", 4 * time.Second, 3, 1, true, types.Estimates{RealtimeQ: 50 * ms, BatchQ: 500 * ms, Healthy: false}, 0, types.Batch, "deferrable, budget exceeds batch quantile", 1940 * ms, true},
		{"unhealthy deferrable batch not viable", 200 * ms, 2, 1, true, types.Estimates{RealtimeQ: 50 * ms, BatchQ: 500 * ms, Healthy: false}, 0, types.Realtime, "provider unhealthy: best-effort realtime, task can still finish", 0, false},
		{"unhealthy at boundary", 60 * ms, 2, 1, false, types.Estimates{RealtimeQ: 50 * ms, BatchQ: 500 * ms, Healthy: false}, 0, types.Realtime, "provider unhealthy: best-effort realtime, task can still finish", 0, false},
		{"unhealthy below boundary", 59 * ms, 2, 1, false, types.Estimates{RealtimeQ: 50 * ms, BatchQ: 500 * ms, Healthy: false}, 0, types.Reject, "provider unhealthy and deadline too tight", 0, false},

		// RescueAt clamp and margin configuration.
		{"rescue clamped to now", 50 * ms, 2, 1, true, types.Estimates{RealtimeQ: 200 * ms, BatchQ: 10 * ms, Healthy: true}, 0, types.Batch, "deferrable, budget exceeds batch quantile", 0, true},
		{"margin 5ms allows batch", 1020 * ms, 3, 1, true, defaultEst(), 5 * ms, types.Batch, "deferrable, budget exceeds batch quantile", 455 * ms, true},
		{"margin 100ms blocks batch", 1200 * ms, 3, 1, true, defaultEst(), 100 * ms, types.Realtime, "budget sufficient for realtime", 0, false},

		// Estimate error: wrong step count / wrong latency quantile.
		{"under-estimated steps", 9 * time.Second, 10, 1, true, defaultEst(), 0, types.Batch, "deferrable, budget exceeds batch quantile", 940 * ms, true},
		{"realtime estimate worse than deadline", 1500 * ms, 1, 0, false, types.Estimates{RealtimeQ: 2 * time.Second, BatchQ: 500 * ms, Healthy: true}, 0, types.Reject, "deadline too tight", 0, false},
		{"batch estimate exceeds budget", 950 * ms, 2, 1, true, types.Estimates{RealtimeQ: 50 * ms, BatchQ: time.Second, Healthy: true}, 0, types.Realtime, "budget sufficient for realtime", 0, false},
		{"zero realtime estimate", 1 * ms, 2, 1, false, types.Estimates{RealtimeQ: 0, BatchQ: 500 * ms, Healthy: true}, 0, types.Realtime, "budget sufficient for realtime", 0, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := t0
			task := types.Task{ID: "t", Deadline: now.Add(tc.deadline), ExpectedSteps: tc.expected}
			call := types.Call{TaskID: "t", Step: tc.step, IdempotencyKey: "k", Deferrable: tc.deferrable}
			var p types.Policy
			if tc.margin != 0 {
				p = New(WithMargin(tc.margin))
			} else {
				p = New()
			}
			got := p.Decide(now, task, call, tc.est)
			if got.Mode != tc.wantMode {
				t.Errorf("mode = %v, want %v", got.Mode, tc.wantMode)
			}
			if got.Reason != tc.wantReason {
				t.Errorf("reason = %q, want %q", got.Reason, tc.wantReason)
			}
			if got.Mode == types.Reject && !got.RescueAt.IsZero() {
				t.Errorf("reject carries RescueAt %v", got.RescueAt)
			}
			if tc.hasRescue {
				want := now.Add(tc.wantRescue)
				if !got.RescueAt.Equal(want) {
					t.Errorf("RescueAt = %v, want %v", got.RescueAt.Sub(now), tc.wantRescue)
				}
				if got.RescueAt.Before(now) {
					t.Errorf("RescueAt %v is before now %v", got.RescueAt, now)
				}
			} else if !got.RescueAt.IsZero() {
				t.Errorf("unexpected RescueAt %v", got.RescueAt.Sub(now))
			}
		})
	}
}

// TestGoldenTimeline walks a three-step task: hand-computed decision, rescue
// point and clock movement for each step.
func TestGoldenTimeline(t *testing.T) {
	now := t0
	deadline := t0.Add(2 * time.Second)
	p := New()
	est := defaultEst()
	task := types.Task{ID: "timeline", Deadline: deadline, ExpectedSteps: 3}

	type stepWant struct {
		step      int
		mode      types.Mode
		rescueAt  time.Time
		reason    string
		advance   time.Duration
		wantNowAt time.Time
	}
	wants := []stepWant{
		{0, types.Batch, t0.Add(606666666 * time.Nanosecond), "deferrable, budget exceeds batch quantile", 400 * time.Millisecond, t0.Add(400 * time.Millisecond)},
		{1, types.Batch, t0.Add(1140 * time.Millisecond), "deferrable, budget exceeds batch quantile", 400 * time.Millisecond, t0.Add(800 * time.Millisecond)},
		{2, types.Batch, t0.Add(1940 * time.Millisecond), "deferrable, budget exceeds batch quantile", 400 * time.Millisecond, t0.Add(1200 * time.Millisecond)},
	}
	for _, w := range wants {
		call := types.Call{TaskID: "timeline", Step: w.step, IdempotencyKey: "k", Deferrable: true}
		got := p.Decide(now, task, call, est)
		if got.Mode != w.mode || got.Reason != w.reason {
			t.Fatalf("step %d: got %v/%q, want %v/%q", w.step, got.Mode, got.Reason, w.mode, w.reason)
		}
		if !got.RescueAt.Equal(w.rescueAt) {
			t.Fatalf("step %d: rescue at %v, want %v", w.step, got.RescueAt, w.rescueAt)
		}
		now = now.Add(w.advance)
		if !now.Equal(w.wantNowAt) {
			t.Fatalf("step %d: now %v, want %v", w.step, now, w.wantNowAt)
		}
	}
}
