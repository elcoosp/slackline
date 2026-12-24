package estimate

import (
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"
)

func TestSketchQuantileErrorBound(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const n = 10000
	samples := make([]time.Duration, n)
	sk, err := NewSketch(0.02)
	if err != nil {
		t.Fatal(err)
	}
	for i := range samples {
		// Log-uniform between 1ms and 10s.
		v := math.Pow(10, 6+rng.Float64()*4) // 1ms..10s in ns
		d := time.Duration(v)
		samples[i] = d
		sk.Observe(d)
	}
	if sk.Count() != n {
		t.Fatalf("count = %d, want %d", sk.Count(), n)
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	for _, q := range []float64{0.01, 0.1, 0.5, 0.9, 0.99} {
		rank := int(math.Ceil(q * n))
		if rank < 1 {
			rank = 1
		}
		exact := samples[rank-1]
		got := sk.Quantile(q)
		relErr := math.Abs(float64(got-exact)) / float64(exact)
		if relErr > 0.02+1e-9 {
			t.Errorf("q=%v: got %v exact %v relErr %.4f > alpha 0.02", q, got, exact, relErr)
		}
	}
}

func TestSketchDecodeRoundTripAndCorruption(t *testing.T) {
	sk, _ := NewSketch(0.01)
	for i := 1; i <= 100; i++ {
		sk.Observe(time.Duration(i) * time.Millisecond)
	}
	data := sk.Encode()
	got, err := DecodeSketch(data)
	if err != nil {
		t.Fatal(err)
	}
	if got.Count() != sk.Count() || got.Quantile(0.9) != sk.Quantile(0.9) {
		t.Fatalf("round trip mismatch: %v vs %v", got.Quantile(0.9), sk.Quantile(0.9))
	}
	if _, err := DecodeSketch(data[:8]); err == nil {
		t.Fatal("short buffer accepted")
	}
	bad := append([]byte(nil), data...)
	bad[15] = 0xff // inflate declared count
	if _, err := DecodeSketch(bad); err == nil {
		t.Fatal("inflated count accepted")
	}
	if _, err := NewSketch(0); err == nil {
		t.Fatal("zero alpha accepted")
	}
}

func TestEstimatorColdStartUsesConservativePrior(t *testing.T) {
	e := New(Config{Priors: map[Key]time.Duration{{Provider: "rt", Class: "m"}: 750 * time.Millisecond}})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	got, ok := e.Estimate(now, "rt", "m", 0.9)
	if ok || got != 750*time.Millisecond {
		t.Fatalf("cold estimate = %v ok=%v, want prior 750ms ok=false", got, ok)
	}
	got, ok = e.Estimate(now, "rt", "other", 0.9)
	if ok || got != 2*time.Second {
		t.Fatalf("default prior = %v ok=%v, want 2s", got, ok)
	}
}

func TestEstimatorWarmsUpAndSlides(t *testing.T) {
	e := New(Config{Window: 4, BucketDuration: time.Second, MinSamples: 20})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 30; i++ {
		e.Observe(now, "rt", "m", time.Duration(100+i)*time.Millisecond)
	}
	got, ok := e.Estimate(now, "rt", "m", 0.5)
	if !ok {
		t.Fatal("series did not warm up")
	}
	if rel := math.Abs(float64(got-114*time.Millisecond)) / float64(114*time.Millisecond); rel > 0.05 {
		t.Fatalf("warm estimate = %v, want near 114ms", got)
	}
	if _, ok := e.Estimate(now, "bt", "m", 0.5); ok {
		t.Fatal("different provider must stay cold")
	}
	// Move past the window: all samples expire.
	later := now.Add(5 * time.Second)
	if _, ok := e.Quantile(later, "rt", "m", 0.5); ok {
		t.Fatal("expired samples still warm")
	}
	if got, ok := e.Estimate(later, "rt", "m", 0.5); ok || got != 2*time.Second {
		t.Fatalf("expired estimate = %v ok=%v, want prior", got, ok)
	}
}

func TestSketchMerge(t *testing.T) {
	a, _ := NewSketch(0.01)
	b, _ := NewSketch(0.01)
	for i := 0; i < 50; i++ {
		a.Observe(time.Duration(100+i) * time.Millisecond)
		b.Observe(time.Duration(500+i) * time.Millisecond)
	}
	a.Merge(b)
	if a.Count() != 100 {
		t.Fatalf("merged count = %d, want 100", a.Count())
	}
	q := a.Quantile(0.9)
	if q < 200*time.Millisecond || q > 620*time.Millisecond {
		t.Fatalf("merged q90 = %v", q)
	}
}
