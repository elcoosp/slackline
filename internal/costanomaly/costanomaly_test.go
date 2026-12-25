package costanomaly

import (
	"fmt"
	"math"
	"sync"
	"testing"
)

func almostEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

func TestDetectorFlagsAboveTwoSigma(t *testing.T) {
	det := New(Config{Sigma: 2, MinSamples: 8, MaxHistory: 64})
	for i := 0; i < 8; i++ {
		actual := 0.04 + 0.002*float64(i)
		res := det.Observe("rt", 0.05, actual)
		if res.Anomaly {
			t.Fatalf("warmup sample %d flagged: %+v", i, res)
		}
		if res.Reason != ReasonWarmup {
			t.Fatalf("warmup sample %d reason = %q", i, res.Reason)
		}
	}
	stats, ok := det.Stats("rt")
	if !ok {
		t.Fatal("missing stats for rt")
	}
	if stats.Samples != 8 || stats.Observations != 8 {
		t.Fatalf("samples=%d observations=%d", stats.Samples, stats.Observations)
	}
	if !almostEqual(stats.Mean, -0.003, 1e-12) {
		t.Fatalf("mean residual = %v, want -0.003", stats.Mean)
	}
	if !almostEqual(stats.StdDev, 0.00458257569495584, 1e-12) {
		t.Fatalf("stddev residual = %v", stats.StdDev)
	}

	within := det.Observe("rt", 0.05, 0.053)
	if within.Anomaly || within.Reason != ReasonWithin {
		t.Fatalf("within-threshold call flagged: %+v", within)
	}
	if within.ZScore >= 2 {
		t.Fatalf("zscore = %v, want < 2", within.ZScore)
	}

	spike := det.Observe("rt", 0.05, 0.20)
	if !spike.Anomaly || spike.Reason != ReasonSigma {
		t.Fatalf("spike not flagged: %+v", spike)
	}
	if spike.ZScore <= 2 {
		t.Fatalf("spike zscore = %v, want > 2", spike.ZScore)
	}
	if !almostEqual(spike.Delta, 0.15, 1e-12) {
		t.Fatalf("delta = %v, want 0.15", spike.Delta)
	}

	summary := det.Summary()
	if summary.Observations != 10 || summary.Anomalies != 1 || summary.Clean != 9 || summary.Providers != 1 {
		t.Fatalf("summary = %+v", summary)
	}
	stats, _ = det.Stats("rt")
	if stats.Observations != 10 || stats.Anomalies != 1 {
		t.Fatalf("stats counters = %+v", stats)
	}
}

func TestDetectorZeroStddevSpike(t *testing.T) {
	det := New(Config{MinSamples: 4, MaxHistory: 16})
	for i := 0; i < 4; i++ {
		res := det.Observe("batch", 0.01, 0.01)
		if res.Anomaly {
			t.Fatalf("warmup flagged: %+v", res)
		}
	}
	flat := det.Observe("batch", 0.01, 0.01)
	if flat.Anomaly {
		t.Fatalf("equal-cost call flagged: %+v", flat)
	}
	spike := det.Observe("batch", 0.01, 0.02)
	if !spike.Anomaly || spike.Reason != ReasonSigma {
		t.Fatalf("spike on flat baseline not flagged: %+v", spike)
	}
}

func TestDetectorBoundedHistory(t *testing.T) {
	det := New(Config{MinSamples: 2, MaxHistory: 4})
	for i := 1; i <= 10; i++ {
		det.Observe("rt", 0.04, 0.01*float64(i))
	}
	stats, ok := det.Stats("rt")
	if !ok {
		t.Fatal("missing stats")
	}
	if stats.Samples != 4 || stats.Observations != 10 {
		t.Fatalf("samples=%d observations=%d, want 4 and 10", stats.Samples, stats.Observations)
	}
	if !almostEqual(stats.Mean, 0.045, 1e-12) {
		t.Fatalf("mean = %v, want 0.045", stats.Mean)
	}
	if !almostEqual(stats.StdDev, 0.011180339887498949, 1e-12) {
		t.Fatalf("stddev = %v", stats.StdDev)
	}
	if !almostEqual(stats.MinResidual, 0.03, 1e-12) || !almostEqual(stats.MaxResidual, 0.06, 1e-12) {
		t.Fatalf("min/max = %v/%v", stats.MinResidual, stats.MaxResidual)
	}
	if !almostEqual(stats.MeanActual, 0.085, 1e-12) {
		t.Fatalf("mean actual = %v, want 0.085", stats.MeanActual)
	}
}

func TestDetectorProviderIsolationAndInvalid(t *testing.T) {
	det := New(Config{MinSamples: 2, MaxHistory: 8})
	det.Observe("rt", 0.05, 0.05)
	det.Observe("rt", 0.05, 0.05)
	det.Observe("batch", 0.01, 0.01)
	det.Observe("batch", 0.01, 0.01)
	all := det.AllStats()
	if len(all) != 2 || all[0].Provider != "batch" || all[1].Provider != "rt" {
		t.Fatalf("all stats = %+v", all)
	}
	if all[0].Mean != 0 || all[1].Mean != 0 {
		t.Fatalf("provider stats not isolated: %+v", all)
	}

	before := det.Summary()
	if res := det.Observe("rt", math.NaN(), 0.05); res.Reason != ReasonInvalid || res.Anomaly {
		t.Fatalf("NaN estimate accepted: %+v", res)
	}
	if res := det.Observe("rt", 0.05, -1); res.Reason != ReasonInvalid || res.Anomaly {
		t.Fatalf("negative actual accepted: %+v", res)
	}
	if res := det.Observe("rt", 0.05, math.Inf(1)); res.Reason != ReasonInvalid || res.Anomaly {
		t.Fatalf("infinite actual accepted: %+v", res)
	}
	if after := det.Summary(); after != before {
		t.Fatalf("invalid observations changed counters: before=%+v after=%+v", before, after)
	}

	det.Reset()
	if got := det.Summary(); got.Observations != 0 || got.Anomalies != 0 || got.Providers != 0 {
		t.Fatalf("summary after reset = %+v", got)
	}
	if _, ok := det.Stats("rt"); ok {
		t.Fatal("stats survived reset")
	}
}

func TestDetectorConcurrentObserve(t *testing.T) {
	det := New(Config{MinSamples: 4, MaxHistory: 32})
	var wg sync.WaitGroup
	const goroutines = 8
	const perGoroutine = 500
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				det.Observe(fmt.Sprintf("p%d", g%2), 0.01, 0.01)
			}
		}(g)
	}
	wg.Wait()
	summary := det.Summary()
	if summary.Observations != goroutines*perGoroutine {
		t.Fatalf("observations = %d", summary.Observations)
	}
	if summary.Providers != 2 {
		t.Fatalf("providers = %d", summary.Providers)
	}
	stats, _ := det.Stats("p0")
	if stats.Samples != 32 || stats.Observations != goroutines*perGoroutine/2 {
		t.Fatalf("bounded stats = %+v", stats)
	}
}

func TestPriceTableExpected(t *testing.T) {
	table := PriceTable{
		"realtime": {InputPerMillion: 3.00, OutputPerMillion: 15.00},
		"batch":    {InputPerMillion: 1.50, OutputPerMillion: 7.50},
	}
	cost, ok := table.Expected("realtime", Usage{InputTokens: 1_000_000, OutputTokens: 200_000})
	if !ok || cost != 6 {
		t.Fatalf("realtime cost = %v ok=%v, want 6", cost, ok)
	}
	cost, ok = table.Expected("batch", Usage{InputTokens: 333, OutputTokens: 777})
	if !ok || !almostEqual(cost, 0.006327, 1e-12) {
		t.Fatalf("batch cost = %v ok=%v, want 0.006327", cost, ok)
	}
	if _, ok := table.Expected("unknown", Usage{InputTokens: 1}); ok {
		t.Fatal("unknown provider returned ok")
	}
	if _, ok := table.Expected("batch", Usage{InputTokens: -1}); ok {
		t.Fatal("negative tokens returned ok")
	}
	if got := RoundMicro(0.0000005); got != 0.000001 {
		t.Fatalf("RoundMicro(5e-7) = %v", got)
	}
	if got := RoundMicro(-0.0000005); got != -0.000001 {
		t.Fatalf("RoundMicro(-5e-7) = %v", got)
	}
	if got := Estimate(Usage{InputTokens: 1}, Price{InputPerMillion: 1.2345675}); got != 0.000001 {
		t.Fatalf("Estimate rounding = %v", got)
	}
}
