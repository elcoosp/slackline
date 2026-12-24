package scheduler

import (
	"context"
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
