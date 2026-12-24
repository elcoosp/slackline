package sweeps

import (
	"sort"
	"time"

	"github.com/elcoosp/slackline/internal/clock"

	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/types"
)

// SweepConfig holds the configuration for a parameter sweep.
type SweepConfig struct {
	DeadlineTightness []float64
	StepError         []float64
	Priority          float64
}

// SweepResult holds the result of a single sweep iteration.
type SweepResult struct {
	DeadlineTightness float64
	StepError         float64
	Priority          float64
	Cost              float64
	SLOViolation      bool
	Mode              types.Mode
}

// Sweep runs a parameter sweep over the given configuration.
func Sweep(config SweepConfig) []SweepResult {
	results := make([]SweepResult, 0)
	for _, dt := range config.DeadlineTightness {
		for _, se := range config.StepError {
			result := singleSweep(dt, se, config.Priority)
			results = append(results, result)
		}
	}
	sort.Slice(results, func(i, j int) bool {
		return results[i].Cost < results[j].Cost
	})
	return results
}

// singleSweep runs a single sweep iteration with the given parameters.
func singleSweep(deadlineTightness, stepError, priority float64) SweepResult {
	now := clock.NewVirtual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)).Now()
	deadlineSeconds := 2.0 / deadlineTightness
	deadline := now.Add(time.Duration(deadlineSeconds * float64(time.Second)))

	call := types.Call{
		TaskID:         "sweep-task",
		Step:           1,
		Deferrable:     true,
		IdempotencyKey: "sweep-id",
	}

	task := types.Task{
		ID:            "sweep-task",
		Deadline:      deadline,
		ExpectedSteps: int(float64(3) * (1 + stepError)),
	}

	p := policy.Default()
	decision := p.Decide(now, task, call, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	})

	var cost float64
	switch decision.Mode {
	case types.Realtime:
		cost = 0.05
	case types.Batch:
		cost = 0.01
	}

	sloViolation := false
	if decision.Mode == types.Realtime {
		remaining := deadline.Sub(now)
		sloViolation = remaining < 50*time.Millisecond
	}

	return SweepResult{
		DeadlineTightness: deadlineTightness,
		StepError:         stepError,
		Priority:          priority,
		Cost:              cost,
		SLOViolation:      sloViolation,
		Mode:              decision.Mode,
	}
}

// ParetoFrontier extracts the Pareto frontier from sweep results.
func ParetoFrontier(results []SweepResult) []SweepResult {
	if len(results) == 0 {
		return nil
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Cost != results[j].Cost {
			return results[i].Cost < results[j].Cost
		}
		return !results[i].SLOViolation && results[j].SLOViolation
	})
	var frontier []SweepResult
	bestSLO := true
	for _, r := range results {
		if !r.SLOViolation || !bestSLO {
			frontier = append(frontier, r)
			bestSLO = r.SLOViolation
		}
	}
	return frontier
}
