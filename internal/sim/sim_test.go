package sim

import (
	"reflect"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

func deterministicCfg(deadline time.Duration) Config {
	return Config{
		Seed:     1,
		Tasks:    8,
		Steps:    3,
		Deadline: deadline,
		Realtime: provider.Config{
			Name: "rt", Mode: types.Realtime,
			Prices:    []provider.PricePoint{{Fraction: 1.0, Price: 0.05}},
			Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: 100 * time.Millisecond}},
		},
		Batch: provider.Config{
			Name: "bt", Mode: types.Batch,
			Prices:    []provider.PricePoint{{Fraction: 1.0, Price: 0.01}},
			Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: 300 * time.Millisecond}},
		},
	}
}

func TestOracleNeverBeatenOnDeterministicConfig(t *testing.T) {
	for _, deadline := range []time.Duration{3 * time.Second, 1200 * time.Millisecond, 150 * time.Millisecond} {
		cfg := deterministicCfg(deadline)
		know := KnowledgeFrom(cfg.Realtime, cfg.Batch)
		strats := []Strategy{
			AllRealtime{},
			AllBatch{},
			FixedThreshold{Threshold: 500 * time.Millisecond},
			Oracle{Know: know},
		}
		reports := make([]Report, len(strats))
		for i, s := range strats {
			rep, err := Run(cfg, s)
			if err != nil {
				t.Fatalf("deadline %v %s: %v", deadline, s.Name(), err)
			}
			reports[i] = rep
		}
		oracle := reports[3]
		for i, rep := range reports[:3] {
			if rep.Violations == 0 && oracle.CostPerTask > rep.CostPerTask+1e-9 {
				t.Fatalf("deadline %v: oracle cost %.4f beaten by %s cost %.4f (both zero violations)",
					deadline, oracle.CostPerTask, strats[i].Name(), rep.CostPerTask)
			}
			if rep.Violations == 0 && oracle.Violations > 0 {
				t.Fatalf("deadline %v: oracle violated (%d) while %s did not", deadline, oracle.Violations, strats[i].Name())
			}
		}
		if oracle.Violations > reports[1].Violations {
			t.Fatalf("deadline %v: oracle violations %d worse than all-batch %d", deadline, oracle.Violations, reports[1].Violations)
		}
		if oracle.CostPerTask > reports[0].CostPerTask+1e-9 {
			t.Fatalf("deadline %v: oracle cost %.4f worse than all-realtime %.4f", deadline, oracle.CostPerTask, reports[0].CostPerTask)
		}
	}
}

func TestOracleExactKnowledgeForDeterministicProviders(t *testing.T) {
	cfg := deterministicCfg(2 * time.Second)
	know := KnowledgeFrom(cfg.Realtime, cfg.Batch)
	if know.RealtimeLatency != 100*time.Millisecond || know.BatchLatency != 300*time.Millisecond ||
		know.RealtimeCost != 0.05 || know.BatchCost != 0.01 {
		t.Fatalf("knowledge = %+v", know)
	}
}

func TestSameSeedIsByteIdentical(t *testing.T) {
	cfg := deterministicCfg(2 * time.Second)
	cfg.Realtime.FailureChance = 0.2
	cfg.Batch.FailureChance = 0.1
	cfg.Estimator = estimateCfg()
	a, err := Run(cfg, AllRealtime{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Run(cfg, AllRealtime{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("same seed diverged:\n%+v\n%+v", a, b)
	}
}

func TestBatchBeatsRealtimeWhenSlackIsLoose(t *testing.T) {
	cfg := deterministicCfg(3 * time.Second)
	rtReport, _ := Run(cfg, AllRealtime{})
	batchReport, _ := Run(cfg, AllBatch{})
	if batchReport.CostPerTask >= rtReport.CostPerTask {
		t.Fatalf("batch cost %.4f not cheaper than realtime %.4f", batchReport.CostPerTask, rtReport.CostPerTask)
	}
	if batchReport.Violations != 0 {
		t.Fatalf("batch violated %d tasks with a 3s deadline", batchReport.Violations)
	}
}
