package scheduler

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/dispatcher"
	"github.com/elcoosp/slackline/internal/estimate"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func providers(t *testing.T, c clock.Clock) (*provider.Simulated, *provider.Simulated) {
	t.Helper()
	rt, err := provider.NewSimulated(provider.Config{
		Name: "rt", Mode: types.Realtime,
		Prices:    []provider.PricePoint{{Fraction: 1.0, Price: 0.05}},
		Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: 100 * time.Millisecond}},
		Seed:      1,
	}, c)
	if err != nil {
		t.Fatal(err)
	}
	bt, err := provider.NewSimulated(provider.Config{
		Name: "bt", Mode: types.Batch,
		Prices:    []provider.PricePoint{{Fraction: 1.0, Price: 0.01}},
		Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: 5 * time.Second}},
		Seed:      2,
	}, c)
	if err != nil {
		t.Fatal(err)
	}
	return rt, bt
}

func TestSchedulerUsesMeasuredEstimatesAndWarmupPriors(t *testing.T) {
	c := clock.NewVirtual(epoch)
	rt, bt := providers(t, c)
	est := estimate.New(estimate.Config{
		MinSamples: 10,
		Priors: map[estimate.Key]time.Duration{
			{Provider: "rt", Class: "default"}: 50 * time.Millisecond,
			{Provider: "bt", Class: "default"}: 10 * time.Second,
		},
	})
	d, err := dispatcher.New(dispatcher.Config{MaxBatch: 8, MaxAge: time.Second}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{Policy: policy.New(), Clock: c, Realtime: rt, Batch: bt, Dispatcher: d, Estimator: est})
	if err != nil {
		t.Fatal(err)
	}
	task := types.Task{ID: "t", Deadline: epoch.Add(5 * time.Second), ExpectedSteps: 1}
	call := types.Call{TaskID: "t", Step: 1, IdempotencyKey: "k", Deferrable: true}
	// Cold start: conservative priors make batch unattractive, so realtime.
	if got := s.Estimates(epoch, call); got.RealtimeQ != 50*time.Millisecond || got.BatchQ != 10*time.Second || !got.Healthy {
		t.Fatalf("cold estimates = %+v", got)
	}
	dec := s.Decide(epoch, task, call)
	if dec.Mode != types.Realtime {
		t.Fatalf("cold decision = %v, want realtime (batch prior 10s exceeds budget)", dec.Mode)
	}
	// Warm the estimator with fast batch latencies.
	for i := 0; i < 12; i++ {
		est.Observe(epoch, "bt", "default", 200*time.Millisecond)
	}
	for i := 0; i < 12; i++ {
		est.Observe(epoch, "rt", "default", 100*time.Millisecond)
	}
	dec = s.Decide(epoch, task, call)
	if dec.Mode != types.Batch {
		t.Fatalf("warm decision = %v, want batch (measured batch 200ms < budget)", dec.Mode)
	}
}

func TestRouteFeedsLatenciesBackToEstimator(t *testing.T) {
	c := clock.NewVirtual(epoch)
	rt, bt := providers(t, c)
	est := estimate.New(estimate.Config{MinSamples: 2})
	d, err := dispatcher.New(dispatcher.Config{MaxBatch: 1}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Config{
		Policy: policy.New(), Clock: c, Realtime: rt, Batch: bt, Dispatcher: d, Estimator: est,
		Class: func(types.Call) string { return "large" },
	})
	if err != nil {
		t.Fatal(err)
	}
	task := types.Task{ID: "t", Deadline: epoch.Add(60 * time.Second), ExpectedSteps: 1}
	for i := 0; i < 2; i++ {
		call := types.Call{TaskID: "t", Step: 1, IdempotencyKey: "realtime-" + string(rune('a'+i)), Deferrable: false}
		dec, outs, err := s.Route(context.Background(), task, call)
		if err != nil {
			t.Fatalf("route: %v", err)
		}
		if dec.Mode != types.Realtime || len(outs) == 0 {
			t.Fatalf("decision=%v outs=%v", dec, outs)
		}
	}
	got, ok := est.Quantile(c.Now(), "rt", "large", 0.9)
	if !ok || got == 0 {
		t.Fatalf("estimator not warmed by routed calls: %v ok=%v", got, ok)
	}
}

func TestNewValidatesConfig(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("empty config accepted")
	}
}

type fixedPolicy struct{ dec types.Decision }

func (p fixedPolicy) Decide(time.Time, types.Task, types.Call, types.Estimates) types.Decision {
	return p.dec
}

func TestRouteCreditsFlushedOutcomesToTheirOwnClass(t *testing.T) {
	c := clock.NewVirtual(epoch)
	rt, bt := providers(t, c)
	est := estimate.New(estimate.Config{MinSamples: 1})
	d, err := dispatcher.New(dispatcher.Config{MaxBatch: 2, MaxAge: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	dec := types.Decision{Mode: types.Batch, RescueAt: epoch.Add(time.Hour), Reason: "defer"}
	s, err := New(Config{
		Policy: fixedPolicy{dec: dec}, Clock: c, Realtime: rt, Batch: bt, Dispatcher: d, Estimator: est,
		Class: func(call types.Call) string { return call.TaskID },
	})
	if err != nil {
		t.Fatal(err)
	}
	task := types.Task{ID: "t", Deadline: epoch.Add(time.Minute), ExpectedSteps: 1}
	callA := types.Call{TaskID: "class-a", Step: 1, IdempotencyKey: "ka", Deferrable: true}
	callB := types.Call{TaskID: "class-b", Step: 1, IdempotencyKey: "kb", Deferrable: true}
	if _, outs, err := s.Route(context.Background(), task, callA); err != nil || len(outs) != 1 || !outs[0].Queued {
		t.Fatalf("route A: outs=%+v err=%v", outs, err)
	}
	_, outs, err := s.Route(context.Background(), task, callB)
	if err != nil {
		t.Fatalf("route B: %v", err)
	}
	if len(outs) != 2 {
		t.Fatalf("flush outcomes = %d, want 2", len(outs))
	}
	for _, class := range []string{"class-a", "class-b"} {
		got, ok := est.Quantile(c.Now(), "bt", class, 0.9)
		if !ok || got == 0 {
			t.Fatalf("estimator not warmed for %s: got=%v ok=%v", class, got, ok)
		}
	}
}

func TestNewDefaultsInvalidQuantile(t *testing.T) {
	c := clock.NewVirtual(epoch)
	rt, bt := providers(t, c)
	est := estimate.New(estimate.Config{})
	d, err := dispatcher.New(dispatcher.Config{}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []float64{0, -1, 1.5, math.NaN()} {
		s, err := New(Config{Policy: policy.New(), Clock: c, Realtime: rt, Batch: bt, Dispatcher: d, Estimator: est, Quantile: q})
		if err != nil {
			t.Fatal(err)
		}
		if s.cfg.Quantile != 0.9 {
			t.Fatalf("Quantile %v defaulted to %v, want 0.9", q, s.cfg.Quantile)
		}
	}
}
