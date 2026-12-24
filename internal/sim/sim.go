package sim

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/dispatcher"
	"github.com/elcoosp/slackline/internal/estimate"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// Epoch is the virtual start time for every simulation run.
var Epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Config configures one simulation run.
type Config struct {
	Seed     int64
	Tasks    int
	Steps    int
	Deadline time.Duration
	// ExpectedSteps is the policy's belief about Steps; zero means Steps.
	ExpectedSteps   int
	ArrivalInterval time.Duration
	Realtime        provider.Config
	Batch           provider.Config
	Estimator       estimate.Config
	Quantile        float64
}

// TaskResult is the outcome of one simulated task.
type TaskResult struct {
	TaskID   string
	Cost     float64
	Calls    int
	Rejected int
	Violated bool
	Finish   time.Time
}

// Report is the aggregate outcome of a run.
type Report struct {
	Strategy        string
	Tasks           []TaskResult
	TotalCost       float64
	CostPerTask     float64
	CostPerTaskLow  float64
	CostPerTaskHigh float64
	Violations      int
	ViolationRate   float64
	ViolationLow    float64
	ViolationHigh   float64
}

func defaults(cfg *Config) {
	if cfg.Quantile <= 0 {
		cfg.Quantile = 0.9
	}
	if cfg.Tasks <= 0 {
		cfg.Tasks = 50
	}
	if cfg.Steps <= 0 {
		cfg.Steps = 3
	}
	if cfg.Deadline <= 0 {
		cfg.Deadline = 2 * time.Second
	}
	if cfg.Realtime.Name == "" {
		cfg.Realtime.Name = "realtime"
		cfg.Realtime.Mode = types.Realtime
	}
	if cfg.Batch.Name == "" {
		cfg.Batch.Name = "batch"
		cfg.Batch.Mode = types.Batch
	}
	if cfg.Realtime.Seed == 0 {
		cfg.Realtime.Seed = cfg.Seed*2 + 1
	}
	if cfg.Batch.Seed == 0 {
		cfg.Batch.Seed = cfg.Seed*2 + 2
	}
	if cfg.Estimator.MinSamples == 0 {
		cfg.Estimator.MinSamples = 12
	}
}

// Run executes one deterministic simulation of strategyegy over cfg.
func Run(cfg Config, strategy Strategy) (Report, error) {
	defaults(&cfg)
	clk := clock.NewVirtual(Epoch)
	rt, err := provider.NewSimulated(cfg.Realtime, clk)
	if err != nil {
		return Report{}, fmt.Errorf("realtime provider: %w", err)
	}
	bt, err := provider.NewSimulated(cfg.Batch, clk)
	if err != nil {
		return Report{}, fmt.Errorf("batch provider: %w", err)
	}
	disp, err := dispatcher.New(dispatcher.Config{MaxBatch: 1 << 30, MaxAge: time.Hour}, clk, rt, bt)
	if err != nil {
		return Report{}, err
	}
	est := estimate.New(cfg.Estimator)
	rep := Report{Strategy: strategy.Name()}
	ctx := context.Background()
	class := "default"

	for i := 0; i < cfg.Tasks; i++ {
		start := clk.Now()
		if cfg.ArrivalInterval > 0 {
			arrival := Epoch.Add(time.Duration(i) * cfg.ArrivalInterval)
			if start.Before(arrival) {
				clk.Advance(arrival.Sub(start))
				start = clk.Now()
			}
		}
		expected := cfg.ExpectedSteps
		if expected <= 0 {
			expected = cfg.Steps
		}
		task := types.Task{
			ID:            fmt.Sprintf("task-%d", i),
			Tenant:        "sim",
			Deadline:      start.Add(cfg.Deadline),
			ExpectedSteps: expected,
		}
		tr := TaskResult{TaskID: task.ID}
		for step := 0; step < cfg.Steps; step++ {
			call := types.Call{
				TaskID:         task.ID,
				Step:           step,
				IdempotencyKey: fmt.Sprintf("%s-step-%d", task.ID, step),
				Deferrable:     true,
			}
			now := clk.Now()
			rq, _ := est.Estimate(now, rt.Name(), class, cfg.Quantile)
			bq, _ := est.Estimate(now, bt.Name(), class, cfg.Quantile)
			estimates := types.Estimates{Healthy: true, RealtimeQ: rq, BatchQ: bq}
			dec := strategy.Decide(now, task, call, estimates)
			if dec.Mode == types.Reject {
				tr.Rejected++
				continue
			}
			outs, err := disp.Submit(ctx, call, task.Deadline, dec)
			if err != nil {
				tr.Rejected++
				continue
			}
			for _, o := range outs {
				if o.Result.Latency > 0 && o.Result.ProviderID != "" {
					est.Observe(o.Result.FinishedAt, o.Result.ProviderID, class, o.Result.Latency)
				}
			}
			if len(outs) > 0 && outs[0].Queued {
				outs = disp.FlushAll(ctx)
				for _, o := range outs {
					if o.Result.Latency > 0 && o.Result.ProviderID != "" {
						est.Observe(o.Result.FinishedAt, o.Result.ProviderID, class, o.Result.Latency)
					}
				}
			}
			for _, o := range outs {
				tr.Cost += o.Cost
				if !o.Queued {
					tr.Calls++
				}
			}
			if clk.Now().After(task.Deadline) {
				tr.Violated = true
			}
		}
		if tr.Rejected > 0 || clk.Now().After(task.Deadline) {
			tr.Violated = true
		}
		tr.Finish = clk.Now()
		rep.Tasks = append(rep.Tasks, tr)
		rep.TotalCost += tr.Cost
		if tr.Violated {
			rep.Violations++
		}
	}
	rep.CostPerTask = rep.TotalCost / float64(len(rep.Tasks))
	rep.ViolationRate = float64(rep.Violations) / float64(len(rep.Tasks))
	rep.CostPerTaskLow, rep.CostPerTaskHigh = meanCI(rep.Tasks, func(t TaskResult) float64 { return t.Cost })
	rep.ViolationLow, rep.ViolationHigh = proportionCI(rep.Violations, len(rep.Tasks))
	return rep, nil
}

func meanCI(tasks []TaskResult, f func(TaskResult) float64) (float64, float64) {
	n := len(tasks)
	if n == 0 {
		return 0, 0
	}
	var sum float64
	for _, t := range tasks {
		sum += f(t)
	}
	mean := sum / float64(n)
	if n == 1 {
		return mean, mean
	}
	var sq float64
	for _, t := range tasks {
		d := f(t) - mean
		sq += d * d
	}
	sd := math.Sqrt(sq / float64(n-1))
	half := 1.96 * sd / math.Sqrt(float64(n))
	return mean - half, mean + half
}

func proportionCI(k, n int) (float64, float64) {
	if n == 0 {
		return 0, 0
	}
	p := float64(k) / float64(n)
	half := 1.96 * math.Sqrt(p*(1-p)/float64(n))
	lo := p - half
	if lo < 0 {
		lo = 0
	}
	hi := p + half
	if hi > 1 {
		hi = 1
	}
	return lo, hi
}
