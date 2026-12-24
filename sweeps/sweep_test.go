package sweeps

import (
	"reflect"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/sim"
	"github.com/elcoosp/slackline/internal/types"
)

func baseConfig() sim.Config {
	return sim.Config{
		Tasks: 4,
		Steps: 2,
		Realtime: provider.Config{
			Name: "rt", Mode: types.Realtime,
			Prices:    []provider.PricePoint{{Fraction: 1.0, Price: 0.05}},
			Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: 100 * time.Millisecond}},
		},
		Batch: provider.Config{
			Name: "bt", Mode: types.Batch,
			Prices:    []provider.PricePoint{{Fraction: 1.0, Price: 0.01}},
			Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: 400 * time.Millisecond}},
		},
	}
}

func TestSweepProducesRowsWithCIsAndIsDeterministic(t *testing.T) {
	cfg := Config{
		Seeds:         3,
		Deadlines:     []time.Duration{300 * time.Millisecond, 2 * time.Second},
		ExpectedSteps: []int{2, 4},
		Base:          baseConfig(),
	}
	rows, err := Run(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2*2*4 {
		t.Fatalf("rows = %d, want 16", len(rows))
	}
	for _, r := range rows {
		if r.CostLow > r.CostPerTask || r.CostPerTask > r.CostHigh {
			t.Fatalf("bad cost CI: %+v", r)
		}
		if r.ViolationLow > r.ViolationRate || r.ViolationRate > r.ViolationHigh {
			t.Fatalf("bad violation CI: %+v", r)
		}
		if r.Seeds != 3 {
			t.Fatalf("seeds = %d", r.Seeds)
		}
	}
	again, err := Run(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rows, again) {
		t.Fatal("sweep not deterministic")
	}
}

func TestParetoFrontier(t *testing.T) {
	pts := []Point{
		{Label: "a", Cost: 1.0, ViolationRate: 0.5},
		{Label: "b", Cost: 0.5, ViolationRate: 0.2},
		{Label: "c", Cost: 0.5, ViolationRate: 0.1},
		{Label: "d", Cost: 0.2, ViolationRate: 0.6},
	}
	got := ParetoFrontier(pts)
	if len(got) != 2 || got[0].Label != "d" || got[1].Label != "c" {
		t.Fatalf("frontier = %+v, want [d c]", got)
	}
	if ParetoFrontier(nil) != nil {
		t.Fatal("empty frontier not nil")
	}
}
