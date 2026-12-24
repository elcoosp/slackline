// Package sweeps runs parameter sweeps over the deterministic simulator and
// computes Pareto frontiers of cost per task against SLO violation rate.
package sweeps

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/sim"
)

// Config configures a sweep.
type Config struct {
	Seeds         int
	Deadlines     []time.Duration
	ExpectedSteps []int
	Base          sim.Config
	Oracle        bool
}

// Row is an aggregated sweep point for one parameter tuple and strategyegy.
type Row struct {
	Deadline          time.Duration `json:"deadline_ns"`
	DeadlineTightness float64       `json:"deadline_tightness"`
	ExpectedSteps     int           `json:"expected_steps"`
	Strategy          string        `json:"strategyegy"`
	CostPerTask       float64       `json:"cost_per_task"`
	CostLow           float64       `json:"cost_ci_low"`
	CostHigh          float64       `json:"cost_ci_high"`
	ViolationRate     float64       `json:"violation_rate"`
	ViolationLow      float64       `json:"violation_ci_low"`
	ViolationHigh     float64       `json:"violation_ci_high"`
	Seeds             int           `json:"seeds"`
}

// Strategies builds the four baselines.
func Strategies(rt, bt provider.Config) []sim.Strategy {
	return []sim.Strategy{
		sim.AllRealtime{},
		sim.AllBatch{},
		sim.FixedThreshold{Threshold: 500 * time.Millisecond},
		sim.Oracle{Know: sim.KnowledgeFrom(rt, bt)},
	}
}

// Run sweeps over deadline tightness and step-estimate error for every strategyegy
// and seed, returning rows with 95% confidence intervals.
func Run(cfg Config) ([]Row, error) {
	if cfg.Seeds <= 0 {
		cfg.Seeds = 30
	}
	if len(cfg.Deadlines) == 0 {
		cfg.Deadlines = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	}
	if len(cfg.ExpectedSteps) == 0 {
		cfg.ExpectedSteps = []int{cfg.Base.Steps}
	}
	strategys := Strategies(cfg.Base.Realtime, cfg.Base.Batch)
	var rows []Row
	for _, dl := range cfg.Deadlines {
		for _, expected := range cfg.ExpectedSteps {
			for _, strategy := range strategys {
				var costs, violations []float64
				for seed := int64(1); seed <= int64(cfg.Seeds); seed++ {
					c := cfg.Base
					c.Seed = seed
					c.Deadline = dl
					c.ExpectedSteps = expected
					rep, err := sim.Run(c, strategy)
					if err != nil {
						return nil, fmt.Errorf("sweep %s seed %d: %w", strategy.Name(), seed, err)
					}
					costs = append(costs, rep.CostPerTask)
					violations = append(violations, rep.ViolationRate)
				}
				row := Row{
					Deadline:      dl,
					ExpectedSteps: expected,
					Strategy:      strategy.Name(),
					Seeds:         cfg.Seeds,
				}
				row.CostPerTask, row.CostLow, row.CostHigh = meanCI(costs)
				row.ViolationRate, row.ViolationLow, row.ViolationHigh = meanCI(violations)
				rows = append(rows, row)
			}
		}
	}
	return rows, nil
}

func meanCI(xs []float64) (mean, lo, hi float64) {
	n := len(xs)
	if n == 0 {
		return 0, 0, 0
	}
	for _, x := range xs {
		mean += x
	}
	mean /= float64(n)
	if n == 1 {
		return mean, mean, mean
	}
	var sq float64
	for _, x := range xs {
		d := x - mean
		sq += d * d
	}
	half := 1.96 * math.Sqrt(sq/float64(n-1)) / math.Sqrt(float64(n))
	return mean, mean - half, mean + half
}

// Point is a labelled (cost, violation) outcome.
type Point struct {
	Label         string  `json:"label"`
	Cost          float64 `json:"cost"`
	ViolationRate float64 `json:"violation_rate"`
}

// ParetoFrontier returns the non-dominated points: no other point is at least
// as good on both axes and strictly better on one. Result is ordered by cost.
func ParetoFrontier(points []Point) []Point {
	if len(points) == 0 {
		return nil
	}
	sorted := append([]Point(nil), points...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].Cost != sorted[j].Cost {
			return sorted[i].Cost < sorted[j].Cost
		}
		return sorted[i].ViolationRate < sorted[j].ViolationRate
	})
	var frontier []Point
	bestViolation := math.Inf(1)
	for _, p := range sorted {
		if p.ViolationRate < bestViolation {
			frontier = append(frontier, p)
			bestViolation = p.ViolationRate
		}
	}
	return frontier
}
