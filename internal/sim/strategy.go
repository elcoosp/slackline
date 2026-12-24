// Package sim provides a deterministic discrete-event simulator that shares the
// production policy, providers, dispatcher and estimator. It ships four
// baselines including a clairvoyant oracle.
package sim

import (
	"time"

	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// Strategy decides the mode for one call.
type Strategy interface {
	Name() string
	Decide(now time.Time, task types.Task, call types.Call, est types.Estimates) types.Decision
}

// AllRealtime sends every call to the realtime provider.
type AllRealtime struct{}

// Name implements Strategy.
func (AllRealtime) Name() string { return "all-realtime" }

// Decide implements Strategy.
func (AllRealtime) Decide(time.Time, types.Task, types.Call, types.Estimates) types.Decision {
	return types.Decision{Mode: types.Realtime, Reason: "baseline: all-realtime"}
}

// AllBatch sends every call to the batch provider without rescue.
type AllBatch struct{}

// Name implements Strategy.
func (AllBatch) Name() string { return "all-batch" }

// Decide implements Strategy.
func (AllBatch) Decide(time.Time, types.Task, types.Call, types.Estimates) types.Decision {
	return types.Decision{Mode: types.Batch, Reason: "baseline: all-batch"}
}

// FixedThreshold defers deferrable calls when the per-step budget exceeds a
// fixed threshold.
type FixedThreshold struct {
	Threshold time.Duration
}

// Name implements Strategy.
func (FixedThreshold) Name() string { return "fixed-threshold" }

// Decide implements Strategy.
func (f FixedThreshold) Decide(now time.Time, task types.Task, call types.Call, est types.Estimates) types.Decision {
	remaining := task.Deadline.Sub(now)
	if remaining <= 0 {
		return types.Decision{Mode: types.Reject, Reason: "baseline: deadline exceeded"}
	}
	stepsLeft := task.ExpectedSteps - call.Step
	if stepsLeft < 1 {
		stepsLeft = 1
	}
	budget := remaining / time.Duration(stepsLeft)
	if call.Deferrable && budget > f.Threshold {
		rescue := now.Add(budget - est.RealtimeQ)
		if rescue.Before(now) {
			rescue = now
		}
		return types.Decision{Mode: types.Batch, RescueAt: rescue, Reason: "baseline: fixed threshold"}
	}
	return types.Decision{Mode: types.Realtime, Reason: "baseline: fixed threshold"}
}

// Knowledge is the oracle's clairvoyant view of provider price and latency for
// a call. For deterministic provider configs (a single quantile point) it is
// exact; otherwise it is the expectation of the configured distribution.
type Knowledge struct {
	RealtimeLatency time.Duration
	RealtimeCost    float64
	BatchLatency    time.Duration
	BatchCost       float64
}

// KnowledgeFrom computes oracle knowledge from the provider configurations.
func KnowledgeFrom(rt, bt provider.Config) Knowledge {
	return Knowledge{
		RealtimeLatency: expectedLatency(rt.Latencies),
		RealtimeCost:    expectedCost(rt.Prices),
		BatchLatency:    expectedLatency(bt.Latencies),
		BatchCost:       expectedCost(bt.Prices),
	}
}

func expectedLatency(pts []provider.LatencyPoint) time.Duration {
	if len(pts) == 0 {
		return 0
	}
	if len(pts) == 1 && pts[0].Fraction == 1.0 {
		return pts[0].Duration
	}
	prev := 0.0
	var total float64
	for _, p := range pts {
		w := p.Fraction - prev
		prev = p.Fraction
		total += w * float64(p.Duration)
	}
	return time.Duration(total)
}

func expectedCost(pts []provider.PricePoint) float64 {
	if len(pts) == 0 {
		return 0
	}
	if len(pts) == 1 && pts[0].Fraction == 1.0 {
		return pts[0].Price
	}
	prev := 0.0
	var total float64
	for _, p := range pts {
		w := p.Fraction - prev
		prev = p.Fraction
		total += w * p.Price
	}
	return total
}

// Oracle is the clairvoyant baseline: it knows the latency and cost of both
// modes and picks the cheapest mode whose batch (or realtime) latency fits the
// remaining per-step budget and the task deadline.
type Oracle struct {
	Know Knowledge
}

// Name implements Strategy.
func (Oracle) Name() string { return "oracle" }

// Decide implements Strategy.
func (o Oracle) Decide(now time.Time, task types.Task, call types.Call, _ types.Estimates) types.Decision {
	remaining := task.Deadline.Sub(now)
	if remaining <= 0 {
		return types.Decision{Mode: types.Reject, Reason: "oracle: deadline exceeded"}
	}
	stepsLeft := task.ExpectedSteps - call.Step
	if stepsLeft < 1 {
		stepsLeft = 1
	}
	budget := remaining / time.Duration(stepsLeft)
	batchViable := call.Deferrable && o.Know.BatchLatency < budget && o.Know.BatchCost <= o.Know.RealtimeCost
	if batchViable {
		rescue := now.Add(budget - o.Know.RealtimeLatency)
		if rescue.Before(now) {
			rescue = now
		}
		return types.Decision{Mode: types.Batch, RescueAt: rescue, Reason: "oracle: batch cheapest and feasible"}
	}
	if o.Know.RealtimeLatency <= remaining {
		return types.Decision{Mode: types.Realtime, Reason: "oracle: realtime only feasible mode"}
	}
	return types.Decision{Mode: types.Reject, Reason: "oracle: no feasible mode"}
}
