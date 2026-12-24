package provider

import (
	"errors"
	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/types"
	"math"
	"math/rand"
	"time"
)

// Provider is the interface for model providers (realtime or batch).
type Provider interface {
	Name() string
	Mode() types.Mode
	Call(clock.Caller, types.Call) (types.Decision, error)
	Close() error
}

// Caller is an interface for the virtual clock.
type Caller interface {
	Now() time.Time
}

type simulatedProvider struct {
	name              string
	mode              types.Mode
	priceDistribution []struct {
		Fraction float64
		Price    float64
	}
	latencyQuantiles []struct {
		Fraction float64
		Duration time.Duration
	}
	failureChance   float64
	rateLimitTokens int
	rateInterval    time.Duration
	lastRefill      time.Time
	rng             *rand.Rand
}

// NewSimulatedProvider creates a simulated provider with price/latency distributions.
func NewSimulatedProvider(name string, mode types.Mode, pricePoints []struct {
	Fraction float64
	Price    float64
}, latencyQuantiles []struct {
	Fraction float64
	Duration time.Duration
}, failureChance float64, rateLimit int) *simulatedProvider {
	priceSorted := make([]struct {
		Fraction float64
		Price    float64
	}, len(pricePoints))
	copy(priceSorted, pricePoints)
	for i := 0; i < len(priceSorted)-1; i++ {
		for j := i + 1; j < len(priceSorted); j++ {
			if priceSorted[i].Fraction > priceSorted[j].Fraction {
				priceSorted[i], priceSorted[j] = priceSorted[j], priceSorted[i]
			}
		}
	}

	latencySorted := make([]struct {
		Fraction float64
		Duration time.Duration
	}, len(latencyQuantiles))
	copy(latencySorted, latencyQuantiles)
	for i := 0; i < len(latencySorted)-1; i++ {
		for j := i + 1; j < len(latencySorted); j++ {
			if latencySorted[i].Fraction > latencySorted[j].Fraction {
				latencySorted[i], latencySorted[j] = latencySorted[j], latencySorted[i]
			}
		}
	}

	interval := time.Second / time.Duration(rateLimit)
	if rateLimit <= 0 {
		interval = math.MaxInt64
	}

	return &simulatedProvider{
		name:              name,
		mode:              mode,
		priceDistribution: priceSorted,
		latencyQuantiles:  latencySorted,
		failureChance:     failureChance,
		rateLimitTokens:   rateLimit,
		rateInterval:      interval,
		lastRefill:        time.Now(),
		rng:               rand.New(rand.NewSource(42)),
	}
}

func (p *simulatedProvider) allowRateLimit() bool {
	now := time.Now()
	elapsed := now.Sub(p.lastRefill)
	tokensToAdd := int(elapsed / p.rateInterval)
	if tokensToAdd > 0 {
		if tokensToAdd > p.rateLimitTokens {
			// cap at rateLimit, do nothing since rateLimitTokens already reflects the cap
		} else {
			p.rateLimitTokens = p.rateLimitTokens + tokensToAdd
		}
		p.lastRefill = now
	}
	if p.rateLimitTokens > 0 {
		p.rateLimitTokens--
		return true
	}
	return false
}

func (p *simulatedProvider) Call(_ clock.Caller, call types.Call) (types.Decision, error) {
	if !p.allowRateLimit() {
		return types.Decision{}, errors.New("rate limit exceeded")
	}
	if p.failureChance > 0 && p.rng.Float64() < p.failureChance {
		return types.Decision{}, errors.New("provider failure: " + p.name)
	}
	price := p.samplePrice()
	latency := p.sampleLatency()
	decision := types.Decision{Mode: p.mode, Reason: "simulated provider call"}
	_ = price
	_ = latency
	return decision, nil
}

func (p *simulatedProvider) samplePrice() float64 {
	if len(p.priceDistribution) == 0 {
		return 0.0
	}
	idx := p.rng.Intn(len(p.priceDistribution))
	return p.priceDistribution[idx].Price
}

func (p *simulatedProvider) sampleLatency() time.Duration {
	if len(p.latencyQuantiles) == 0 {
		return 0
	}
	idx := p.rng.Intn(len(p.latencyQuantiles))
	return p.latencyQuantiles[idx].Duration
}

func (p *simulatedProvider) Close() error { return nil }
