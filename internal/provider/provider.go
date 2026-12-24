// Package provider implements the simulated LLM providers used by slackline.
// Price and latency are sampled by inverse-CDF from configured quantile points,
// rate limits use a token bucket driven by the injected clock, and every
// successful call is charged into a ledger keyed by idempotency key.
package provider

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/types"
)

// PricePoint is one point of a price CDF: a uniform draw in (0,1] maps to
// Price when it falls in (previous.Fraction, Fraction].
type PricePoint struct {
	Fraction float64
	Price    float64
}

// LatencyPoint is one point of a latency CDF, expressed like PricePoint.
type LatencyPoint struct {
	Fraction float64
	Duration time.Duration
}

// Config configures a simulated provider.
type Config struct {
	Name          string
	Mode          types.Mode
	Prices        []PricePoint
	Latencies     []LatencyPoint
	FailureChance float64
	// RateLimit is the sustained rate in calls per second. Zero (or negative)
	// disables rate limiting.
	RateLimit float64
	// Burst is the token bucket capacity. When RateLimit > 0 and Burst <= 0 it
	// defaults to 1.
	Burst int
	// Seed seeds the per-instance rng. Zero means seed 1, never the global source.
	Seed int64
}

// CallResult describes one completed provider call.
type CallResult struct {
	ProviderID     string        `json:"provider_id"`
	IdempotencyKey string        `json:"idempotency_key"`
	Cost           float64       `json:"cost"`
	Latency        time.Duration `json:"latency"`
	StartedAt      time.Time     `json:"started_at"`
	FinishedAt     time.Time     `json:"finished_at"`
}

// Provider is implemented by realtime and batch providers.
type Provider interface {
	Name() string
	Mode() types.Mode
	// Call performs the call starting at the clock's current time and advances
	// the clock by the sampled latency.
	Call(ctx context.Context, call types.Call) (CallResult, error)
	// CallAt performs the call starting at an explicit time without moving the
	// clock. Callers that plan a timeline (dispatcher, simulator) use it to
	// launch concurrent work deterministically.
	CallAt(ctx context.Context, at time.Time, call types.Call) (CallResult, error)
	Close() error
}

// Sentinel errors returned by Call.
var (
	ErrRateLimited      = errors.New("provider: rate limit exceeded")
	ErrProviderFailure  = errors.New("provider: simulated failure")
	ErrInvalidConfig    = errors.New("provider: invalid config")
	ErrContextCancelled = errors.New("provider: cancelled")
)

// Simulated is a deterministic simulated provider.
type Simulated struct {
	cfg    Config
	prices []PricePoint
	lats   []LatencyPoint

	mu        sync.Mutex
	rng       *rand.Rand
	bucket    bucket
	ledger    map[string]float64
	calls     int
	failures  int
	clk       clock.Clock
	startedAt time.Time
}

type bucket struct {
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// NewSimulated validates cfg and returns a provider driven by clk.
func NewSimulated(cfg Config, clk clock.Clock) (*Simulated, error) {
	if cfg.Name == "" {
		return nil, fmt.Errorf("%w: empty name", ErrInvalidConfig)
	}
	if clk == nil {
		return nil, fmt.Errorf("%w: nil clock", ErrInvalidConfig)
	}
	if math.IsNaN(cfg.FailureChance) || math.IsInf(cfg.FailureChance, 0) || cfg.FailureChance < 0 || cfg.FailureChance > 1 {
		return nil, fmt.Errorf("%w: failure chance %v outside [0,1]", ErrInvalidConfig, cfg.FailureChance)
	}
	if math.IsNaN(cfg.RateLimit) || math.IsInf(cfg.RateLimit, 0) || cfg.RateLimit < 0 {
		return nil, fmt.Errorf("%w: invalid rate limit %v", ErrInvalidConfig, cfg.RateLimit)
	}
	if err := validatePrices(cfg.Prices); err != nil {
		return nil, err
	}
	if err := validateLatencies(cfg.Latencies); err != nil {
		return nil, err
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = 1
	}
	burst := float64(cfg.Burst)
	if cfg.RateLimit > 0 && burst <= 0 {
		burst = 1
	}
	prices := append([]PricePoint(nil), cfg.Prices...)
	lats := append([]LatencyPoint(nil), cfg.Latencies...)
	cfg.Prices = nil
	cfg.Latencies = nil
	s := &Simulated{
		cfg:    cfg,
		prices: prices,
		lats:   lats,
		rng:    rand.New(rand.NewSource(seed)),
		bucket: bucket{rate: cfg.RateLimit, burst: burst, tokens: burst},
		ledger: make(map[string]float64),
		clk:    clk,
	}
	s.startedAt = clk.Now()
	return s, nil
}

func validatePrices(pts []PricePoint) error {
	fs := make([]float64, len(pts))
	for i, p := range pts {
		if math.IsNaN(p.Price) || math.IsInf(p.Price, 0) || p.Price < 0 {
			return fmt.Errorf("%w: price[%d]=%v invalid", ErrInvalidConfig, i, p.Price)
		}
		fs[i] = p.Fraction
	}
	return validateFractions("price", fs)
}

func validateLatencies(pts []LatencyPoint) error {
	fs := make([]float64, len(pts))
	for i, p := range pts {
		if p.Duration < 0 {
			return fmt.Errorf("%w: latency[%d]=%v must be non-negative", ErrInvalidConfig, i, p.Duration)
		}
		fs[i] = p.Fraction
	}
	return validateFractions("latency", fs)
}

func validateFractions(kind string, fs []float64) error {
	if len(fs) == 0 {
		return nil
	}
	prev := 0.0
	for i, f := range fs {
		if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f > 1 {
			return fmt.Errorf("%w: %s fraction[%d]=%v outside [0,1]", ErrInvalidConfig, kind, i, f)
		}
		if i > 0 && f < prev {
			return fmt.Errorf("%w: %s fractions not monotone at %d", ErrInvalidConfig, kind, i)
		}
		prev = f
	}
	if last := fs[len(fs)-1]; last != 1.0 {
		return fmt.Errorf("%w: %s last fraction must be 1.0, got %v", ErrInvalidConfig, kind, last)
	}
	return nil
}

// Name returns the configured provider name.
func (s *Simulated) Name() string { return s.cfg.Name }

// Mode returns the configured execution mode.
func (s *Simulated) Mode() types.Mode { return s.cfg.Mode }

// Close releases resources (nothing to release for the simulated provider).
func (s *Simulated) Close() error { return nil }

// Call performs one simulated call. It checks ctx, consumes a token, samples
// failure/price/latency, advances the virtual clock by the latency, and charges
// the sampled cost into the ledger under the call's idempotency key.
func (s *Simulated) Call(ctx context.Context, call types.Call) (CallResult, error) {
	res, err := s.CallAt(ctx, s.clk.Now(), call)
	if err != nil {
		return CallResult{}, err
	}
	s.clk.Sleep(res.Latency)
	return res, nil
}

// CallAt is Call with an explicit start time: the clock is not advanced.
func (s *Simulated) CallAt(ctx context.Context, at time.Time, call types.Call) (CallResult, error) {
	if err := ctx.Err(); err != nil {
		return CallResult{}, fmt.Errorf("%w: %w", ErrContextCancelled, err)
	}
	s.mu.Lock()
	now := at
	if !s.allowLocked(now) {
		s.mu.Unlock()
		return CallResult{}, ErrRateLimited
	}
	s.calls++
	if s.cfg.FailureChance > 0 && s.rng.Float64() < s.cfg.FailureChance {
		s.failures++
		s.mu.Unlock()
		return CallResult{}, fmt.Errorf("%w: %s", ErrProviderFailure, s.cfg.Name)
	}
	price := s.samplePriceLocked()
	latency := s.sampleLatencyLocked()
	s.mu.Unlock()

	finish := now.Add(latency)
	if err := ctx.Err(); err != nil {
		return CallResult{}, fmt.Errorf("%w: %w", ErrContextCancelled, err)
	}
	if dl, ok := ctx.Deadline(); ok && !finish.Before(dl) {
		return CallResult{}, fmt.Errorf("%w: deadline %v not after finish %v", ErrContextCancelled, dl, finish)
	}

	s.mu.Lock()
	s.ledger[call.IdempotencyKey] += price
	s.mu.Unlock()

	return CallResult{
		ProviderID:     s.cfg.Name,
		IdempotencyKey: call.IdempotencyKey,
		Cost:           price,
		Latency:        latency,
		StartedAt:      now,
		FinishedAt:     finish,
	}, nil
}

func (s *Simulated) allowLocked(now time.Time) bool {
	b := &s.bucket
	if b.rate <= 0 {
		return true
	}
	if b.last.IsZero() {
		b.last = now
	}
	if elapsed := now.Sub(b.last); elapsed > 0 {
		if add := elapsed.Seconds() * b.rate; add >= b.burst-b.tokens {
			b.tokens = b.burst
		} else {
			b.tokens += add
		}
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

func (s *Simulated) samplePriceLocked() float64 {
	if len(s.prices) == 0 {
		return 0
	}
	u := 1 - s.rng.Float64()
	for _, p := range s.prices {
		if u <= p.Fraction {
			return p.Price
		}
	}
	return s.prices[len(s.prices)-1].Price
}

func (s *Simulated) sampleLatencyLocked() time.Duration {
	if len(s.lats) == 0 {
		return 0
	}
	u := 1 - s.rng.Float64()
	for _, p := range s.lats {
		if u <= p.Fraction {
			return p.Duration
		}
	}
	return s.lats[len(s.lats)-1].Duration
}

// Ledger returns a copy of the per-idempotency-key charge ledger.
func (s *Simulated) Ledger() map[string]float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]float64, len(s.ledger))
	for k, v := range s.ledger {
		out[k] = v
	}
	return out
}

// TotalCost returns the sum of all charged calls, including duplicates.
func (s *Simulated) TotalCost() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total float64
	for _, v := range s.ledger {
		total += v
	}
	return total
}

// Stats returns call and failure counters.
func (s *Simulated) Stats() (calls, failures int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, s.failures
}
