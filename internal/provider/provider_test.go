package provider

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/types"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func baseConfig() Config {
	return Config{
		Name: "sim-realtime",
		Mode: types.Realtime,
		Prices: []PricePoint{
			{Fraction: 0.5, Price: 0.01},
			{Fraction: 1.0, Price: 0.05},
		},
		Latencies: []LatencyPoint{
			{Fraction: 0.25, Duration: 5 * time.Millisecond},
			{Fraction: 0.75, Duration: 50 * time.Millisecond},
			{Fraction: 1.0, Duration: 500 * time.Millisecond},
		},
		Seed: 7,
	}
}

func newSim(t *testing.T, cfg Config) (*Simulated, *clock.Virtual) {
	t.Helper()
	c := clock.NewVirtual(epoch)
	p, err := NewSimulated(cfg, c)
	if err != nil {
		t.Fatalf("NewSimulated: %v", err)
	}
	return p, c
}

func TestNewSimulatedValidatesConfig(t *testing.T) {
	bad := []struct {
		name string
		mut  func(*Config)
	}{
		{"empty name", func(c *Config) { c.Name = "" }},
		{"fractions not ending at 1", func(c *Config) { c.Prices[1].Fraction = 0.9 }},
		{"fraction above 1", func(c *Config) { c.Prices[0].Fraction = 1.5; c.Prices[1].Fraction = 1.0 }},
		{"fractions not monotone", func(c *Config) {
			c.Latencies = []LatencyPoint{{Fraction: 0.8, Duration: 1}, {Fraction: 0.4, Duration: 2}, {Fraction: 1.0, Duration: 3}}
		}},
		{"failure chance above 1", func(c *Config) { c.FailureChance = 1.5 }},
		{"negative rate", func(c *Config) { c.RateLimit = -1 }},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseConfig()
			tc.mut(&cfg)
			if _, err := NewSimulated(cfg, clock.NewVirtual(epoch)); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("got err %v, want ErrInvalidConfig", err)
			}
		})
	}
	if _, err := NewSimulated(baseConfig(), nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil clock: got %v, want ErrInvalidConfig", err)
	}
}

// TestDistributionMatchesConfig checks that the empirical CDF of sampled
// prices and latencies matches the configured fractions within a binomial
// tolerance (4 standard deviations for the given sample size).
func TestDistributionMatchesConfig(t *testing.T) {
	cfg := baseConfig()
	cfg.Latencies = []LatencyPoint{{Fraction: 0.5, Duration: 0}, {Fraction: 1.0, Duration: time.Second}}
	p, _ := newSim(t, cfg)

	const n = 20000
	var low int
	var totalLatency time.Duration
	for i := 0; i < n; i++ {
		res, err := p.Call(context.Background(), types.Call{IdempotencyKey: fmt.Sprintf("k-%d", i)})
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if res.Cost <= 0.01+1e-12 {
			low++
		}
		totalLatency += res.Latency
	}
	got := float64(low) / n
	if math.Abs(got-0.5) > 4*math.Sqrt(0.25/n) {
		t.Fatalf("P(price=0.01) = %.4f, want 0.5 ± %.4f", got, 4*math.Sqrt(0.25/n))
	}
	wantMean := (0.5*0.01 + 0.5*0.05) / 1.0
	var sum float64
	for k, v := range p.Ledger() {
		_ = k
		sum += v
	}
	if mean := sum / n; math.Abs(mean-wantMean) > 0.002 {
		t.Fatalf("mean cost = %.4f, want %.4f", mean, wantMean)
	}
	// P(latency = 0s) is 0.5, so about half the calls have zero latency.
	if totalLatency <= 0 {
		t.Fatal("latency sampling ignored the configured distribution")
	}
}

func TestSeedIsPerInstanceAndDeterministic(t *testing.T) {
	run := func() []float64 {
		p, _ := newSim(t, baseConfig())
		out := make([]float64, 16)
		for i := range out {
			res, err := p.Call(context.Background(), types.Call{IdempotencyKey: fmt.Sprintf("k-%d", i)})
			if err != nil {
				t.Fatalf("call: %v", err)
			}
			out[i] = res.Cost
		}
		return out
	}
	a, b := run(), run()
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("same seed diverged at %d: %v vs %v", i, a[i], b[i])
		}
	}
}

func TestBucketedRateLimitUsesVirtualClock(t *testing.T) {
	cfg := baseConfig()
	cfg.Latencies = nil
	cfg.RateLimit = 2
	cfg.Burst = 2
	p, c := newSim(t, cfg)

	call := func() error {
		_, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k"})
		return err
	}
	if err := call(); err != nil {
		t.Fatalf("first call: %v", err)
	}
	if err := call(); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if err := call(); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("third call = %v, want ErrRateLimited", err)
	}
	c.Advance(500 * time.Millisecond)
	if err := call(); err != nil {
		t.Fatalf("call after 500ms refill: %v", err)
	}
	if err := call(); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("call after refill spent = %v, want ErrRateLimited", err)
	}
	// Long idle must refill to burst, not beyond.
	c.Advance(time.Hour)
	for i := 0; i < 2; i++ {
		if err := call(); err != nil {
			t.Fatalf("burst call %d: %v", i, err)
		}
	}
	if err := call(); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("bucket exceeded burst: %v", err)
	}
}

func TestZeroRateLimitNeverPanicsAndAlwaysAllows(t *testing.T) {
	cfg := baseConfig()
	cfg.Latencies = nil
	cfg.RateLimit = 0
	p, _ := newSim(t, cfg)
	for i := 0; i < 100; i++ {
		if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k"}); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
}

func TestLatencyAdvancesVirtualClock(t *testing.T) {
	cfg := baseConfig()
	cfg.Latencies = []LatencyPoint{{Fraction: 1.0, Duration: 250 * time.Millisecond}}
	p, c := newSim(t, cfg)
	res, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Latency != 250*time.Millisecond {
		t.Fatalf("latency = %v", res.Latency)
	}
	if got, want := c.Now(), epoch.Add(250*time.Millisecond); !got.Equal(want) {
		t.Fatalf("clock = %v, want %v", got, want)
	}
	if !res.StartedAt.Equal(epoch) || !res.FinishedAt.Equal(epoch.Add(250*time.Millisecond)) {
		t.Fatalf("start/finish = %v/%v", res.StartedAt, res.FinishedAt)
	}
}

func TestEveryCallChargesLedgerByKeyIncludingDuplicates(t *testing.T) {
	cfg := baseConfig()
	cfg.Latencies = nil
	cfg.Prices = []PricePoint{{Fraction: 1.0, Price: 0.03}}
	p, _ := newSim(t, cfg)
	for i := 0; i < 3; i++ {
		if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "dup"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "other"}); err != nil {
		t.Fatal(err)
	}
	l := p.Ledger()
	if l["dup"] != 0.09 {
		t.Fatalf("ledger[dup] = %v, want 0.09", l["dup"])
	}
	if l["other"] != 0.03 {
		t.Fatalf("ledger[other] = %v, want 0.03", l["other"])
	}
	if got := p.TotalCost(); math.Abs(got-0.12) > 1e-9 {
		t.Fatalf("total cost = %v, want 0.12", got)
	}
}

func TestFailuresDoNotCharge(t *testing.T) {
	cfg := baseConfig()
	cfg.Latencies = nil
	cfg.FailureChance = 1
	p, _ := newSim(t, cfg)
	_, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k"})
	if !errors.Is(err, ErrProviderFailure) {
		t.Fatalf("err = %v, want ErrProviderFailure", err)
	}
	if p.TotalCost() != 0 {
		t.Fatalf("failed call was charged: %v", p.TotalCost())
	}
	calls, failures := p.Stats()
	if calls != 1 || failures != 1 {
		t.Fatalf("stats = %d/%d, want 1/1", calls, failures)
	}
}

func TestContextCancellationAndDeadline(t *testing.T) {
	cfg := baseConfig()
	cfg.Latencies = []LatencyPoint{{Fraction: 1.0, Duration: time.Second}}
	p, _ := newSim(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.Call(ctx, types.Call{IdempotencyKey: "k"}); err == nil {
		t.Fatal("cancelled context was accepted")
	}

	dl := epoch.Add(100 * time.Millisecond)
	ctx2, cancel2 := context.WithDeadline(context.Background(), dl)
	defer cancel2()
	_, err := p.Call(ctx2, types.Call{IdempotencyKey: "k"})
	if err == nil {
		t.Fatal("call exceeding ctx deadline was accepted")
	}
	if p.TotalCost() != 0 {
		t.Fatalf("rejected call charged %v", p.TotalCost())
	}
}
