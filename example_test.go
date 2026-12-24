package slackline_test

import (
	"context"
	"fmt"
	"time"

	"github.com/elcoosp/slackline"
)

// Example runs one deferrable call end to end through the public API: a
// virtual clock, simulated realtime and batch providers, an estimator, a
// dispatcher and the scheduler. The batch provider has a fixed price and
// latency, so the output is deterministic.
func Example() {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := slackline.NewVirtualClock(now)

	realtime, err := slackline.NewSimulatedProvider(slackline.Config{
		Name:      "realtime-sim",
		Mode:      slackline.Realtime,
		Prices:    []slackline.PricePoint{{Fraction: 1.0, Price: 0.05}},
		Latencies: []slackline.LatencyPoint{{Fraction: 1.0, Duration: 100 * time.Millisecond}},
		Seed:      1,
	}, clk)
	if err != nil {
		panic(err)
	}
	defer realtime.Close()

	batch, err := slackline.NewSimulatedProvider(slackline.Config{
		Name:      "batch-sim",
		Mode:      slackline.Batch,
		Prices:    []slackline.PricePoint{{Fraction: 1.0, Price: 0.01}},
		Latencies: []slackline.LatencyPoint{{Fraction: 1.0, Duration: 300 * time.Millisecond}},
		Seed:      2,
	}, clk)
	if err != nil {
		panic(err)
	}
	defer batch.Close()

	disp, err := slackline.NewDispatcher(slackline.DispatcherConfig{MaxBatch: 1}, clk, realtime, batch)
	if err != nil {
		panic(err)
	}

	sched, err := slackline.NewScheduler(slackline.SchedulerConfig{
		Policy:     slackline.NewPolicy(),
		Clock:      clk,
		Realtime:   realtime,
		Batch:      batch,
		Dispatcher: disp,
		Estimator:  slackline.NewEstimator(slackline.EstimatorConfig{}),
		Quantile:   0.9,
	})
	if err != nil {
		panic(err)
	}

	task := slackline.Task{
		ID:            "task-001",
		Tenant:        "tenant-a",
		Deadline:      now.Add(6 * time.Second),
		ExpectedSteps: 3,
	}
	call := slackline.Call{
		TaskID:         task.ID,
		Step:           1,
		IdempotencyKey: "idem-001",
		Deferrable:     true,
	}

	dec, outcomes, err := sched.Route(context.Background(), task, call)
	if err != nil {
		panic(err)
	}
	out := outcomes[0]
	fmt.Printf("decision=%s reason=%q\n", dec.Mode, dec.Reason)
	fmt.Printf("delivered=%s provider=%s cost=%.2f latency=%s\n",
		out.Delivered, out.ProviderID, out.Cost, out.Result.Latency)
	// Output:
	// decision=batch reason="deferrable, budget exceeds batch quantile"
	// delivered=batch provider=batch-sim cost=0.01 latency=300ms
}
