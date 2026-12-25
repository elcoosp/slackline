// Package costanomaly detects provider calls whose actual cost exceeds the
// estimate by more than a learned sigma threshold. Per provider it keeps
// Welford mean/stddev over the estimate residual (actual - estimated) and the
// actual cost, over a bounded sliding window of recent observations.
package costanomaly

import (
	"math"
	"sort"
	"sync"
)

// Defaults used when Config fields are zero.
const (
	DefaultSigma      = 2.0
	DefaultMinSamples = 8
	DefaultMaxHistory = 128
	DefaultEpsilon    = 1e-9
)

// Price is USD per one million tokens.
type Price struct {
	InputPerMillion  float64 `json:"input_per_million"`
	OutputPerMillion float64 `json:"output_per_million"`
}

// Usage is the token usage of one provider call.
type Usage struct {
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
}

// PriceTable maps provider names to their token prices.
type PriceTable map[string]Price

// Estimate returns the USD cost of usage under price, rounded half away from
// zero to micro-USD (6 decimal places).
func Estimate(usage Usage, price Price) float64 {
	cost := (float64(usage.InputTokens)*price.InputPerMillion + float64(usage.OutputTokens)*price.OutputPerMillion) / 1_000_000
	return RoundMicro(cost)
}

// Expected returns the estimated cost of usage for provider, rounded to
// micro-USD. It reports false for an unknown provider or negative token counts.
func (t PriceTable) Expected(provider string, usage Usage) (float64, bool) {
	price, ok := t[provider]
	if !ok || usage.InputTokens < 0 || usage.OutputTokens < 0 {
		return 0, false
	}
	return Estimate(usage, price), true
}

// RoundMicro rounds v half away from zero to micro-USD.
func RoundMicro(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return v
	}
	return math.Round(v*1e6) / 1e6
}

// Config configures a Detector. Zero values select the package defaults.
type Config struct {
	// Sigma is the upper deviation threshold in standard deviations.
	Sigma float64
	// MinSamples is the number of baseline observations required before a call
	// can be flagged.
	MinSamples int
	// MaxHistory bounds the number of observations retained per provider.
	MaxHistory int
	// Epsilon is the relative floor applied to the standard deviation so an
	// identical baseline does not equate to a zero-width band.
	Epsilon float64
}

// Reason explains a Result.
type Reason string

// Result reasons.
const (
	ReasonWarmup  Reason = "warmup"
	ReasonWithin  Reason = "within_threshold"
	ReasonSigma   Reason = "above_threshold"
	ReasonInvalid Reason = "invalid"
)

// Stats is a snapshot of one provider's Welford statistics.
type Stats struct {
	Provider     string  `json:"provider"`
	Samples      int     `json:"samples"`
	Observations uint64  `json:"observations"`
	Anomalies    uint64  `json:"anomalies"`
	Mean         float64 `json:"mean_residual"`
	StdDev       float64 `json:"stddev_residual"`
	MeanActual   float64 `json:"mean_actual"`
	StdDevActual float64 `json:"stddev_actual"`
	MinResidual  float64 `json:"min_residual"`
	MaxResidual  float64 `json:"max_residual"`
}

// Summary is the counter-friendly aggregate view of a Detector. Clean is
// Observations - Anomalies.
type Summary struct {
	Providers    int    `json:"providers"`
	Observations uint64 `json:"observations"`
	Anomalies    uint64 `json:"anomalies"`
	Clean        uint64 `json:"clean"`
}

// Result is the outcome of one Observe call.
type Result struct {
	Provider  string  `json:"provider"`
	Estimated float64 `json:"estimated"`
	Actual    float64 `json:"actual"`
	Delta     float64 `json:"delta"`
	ZScore    float64 `json:"zscore"`
	Anomaly   bool    `json:"anomaly"`
	Reason    Reason  `json:"reason"`
	Stats     Stats   `json:"stats"`
}

type sample struct {
	estimated float64
	actual    float64
}

type providerState struct {
	ring         []sample
	next         int
	observations uint64
	anomalies    uint64

	residualMean float64
	residualM2   float64
	residualMin  float64
	residualMax  float64

	actualMean float64
	actualM2   float64
}

func (s *providerState) add(smp sample, maxHistory int) {
	s.observations++
	if len(s.ring) < maxHistory {
		s.ring = append(s.ring, smp)
		s.updateWelford(smp, len(s.ring))
		return
	}
	s.ring[s.next] = smp
	s.next = (s.next + 1) % maxHistory
	s.recompute()
}

func (s *providerState) updateWelford(smp sample, n int) {
	fn := float64(n)
	residual := smp.actual - smp.estimated
	dr := residual - s.residualMean
	s.residualMean += dr / fn
	s.residualM2 += dr * (residual - s.residualMean)
	if n == 1 {
		s.residualMin = residual
		s.residualMax = residual
	} else {
		if residual < s.residualMin {
			s.residualMin = residual
		}
		if residual > s.residualMax {
			s.residualMax = residual
		}
	}
	da := smp.actual - s.actualMean
	s.actualMean += da / fn
	s.actualM2 += da * (smp.actual - s.actualMean)
}

func (s *providerState) recompute() {
	s.residualMean, s.residualM2 = 0, 0
	s.actualMean, s.actualM2 = 0, 0
	s.residualMin, s.residualMax = math.Inf(1), math.Inf(-1)
	n := 0.0
	for _, smp := range s.ring {
		n++
		residual := smp.actual - smp.estimated
		dr := residual - s.residualMean
		s.residualMean += dr / n
		s.residualM2 += dr * (residual - s.residualMean)
		da := smp.actual - s.actualMean
		s.actualMean += da / n
		s.actualM2 += da * (smp.actual - s.actualMean)
		if residual < s.residualMin {
			s.residualMin = residual
		}
		if residual > s.residualMax {
			s.residualMax = residual
		}
	}
}

func (s *providerState) stats(provider string) Stats {
	st := Stats{
		Provider:     provider,
		Samples:      len(s.ring),
		Observations: s.observations,
		Anomalies:    s.anomalies,
	}
	if len(s.ring) == 0 {
		return st
	}
	st.Mean = s.residualMean
	st.StdDev = math.Sqrt(s.residualM2 / float64(len(s.ring)))
	st.MeanActual = s.actualMean
	st.StdDevActual = math.Sqrt(s.actualM2 / float64(len(s.ring)))
	st.MinResidual = s.residualMin
	st.MaxResidual = s.residualMax
	return st
}

// Detector learns per-provider cost residuals and flags upper outliers.
type Detector struct {
	cfg       Config
	mu        sync.Mutex
	providers map[string]*providerState
	observed  uint64
	anomalies uint64
}

// New returns a Detector with defaults applied.
func New(cfg Config) *Detector {
	if cfg.Sigma <= 0 || math.IsNaN(cfg.Sigma) || math.IsInf(cfg.Sigma, 0) {
		cfg.Sigma = DefaultSigma
	}
	if cfg.MinSamples <= 0 {
		cfg.MinSamples = DefaultMinSamples
	}
	if cfg.MaxHistory <= 0 {
		cfg.MaxHistory = DefaultMaxHistory
	}
	if cfg.MinSamples > cfg.MaxHistory {
		cfg.MinSamples = cfg.MaxHistory
	}
	if cfg.Epsilon <= 0 || math.IsNaN(cfg.Epsilon) || math.IsInf(cfg.Epsilon, 0) {
		cfg.Epsilon = DefaultEpsilon
	}
	return &Detector{cfg: cfg, providers: make(map[string]*providerState)}
}

// Observe records one provider call and decides whether actual is anomalous
// relative to the estimate and the provider's recent residual distribution.
// The decision uses the baseline before this sample; Stats reflects the window
// after the sample has been added.
func (d *Detector) Observe(provider string, estimated, actual float64) Result {
	if provider == "" {
		provider = "unknown"
	}
	res := Result{
		Provider:  provider,
		Estimated: estimated,
		Actual:    actual,
		Delta:     actual - estimated,
	}
	if !finite(estimated) || !finite(actual) || estimated < 0 || actual < 0 {
		res.Reason = ReasonInvalid
		return res
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st := d.providers[provider]
	if st == nil {
		st = &providerState{}
		d.providers[provider] = st
	}

	residual := actual - estimated
	if len(st.ring) >= d.cfg.MinSamples {
		n := float64(len(st.ring))
		mean := st.residualMean
		std := math.Sqrt(st.residualM2 / n)
		scale := math.Max(math.Abs(mean), 1)
		sigma := math.Max(std, d.cfg.Epsilon*scale)
		excess := residual - mean
		res.ZScore = cleanZ(excess / sigma)
		if excess > 0 && excess > d.cfg.Sigma*sigma {
			res.Anomaly = true
			res.Reason = ReasonSigma
		} else {
			res.Reason = ReasonWithin
		}
	} else {
		res.Reason = ReasonWarmup
	}

	st.add(sample{estimated: estimated, actual: actual}, d.cfg.MaxHistory)
	d.observed++
	if res.Anomaly {
		d.anomalies++
		st.anomalies++
	}
	res.Stats = st.stats(provider)
	return res
}

// Stats returns the current statistics for provider.
func (d *Detector) Stats(provider string) (Stats, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	st := d.providers[provider]
	if st == nil {
		return Stats{}, false
	}
	return st.stats(provider), true
}

// AllStats returns one Stats per observed provider, sorted by provider name.
func (d *Detector) AllStats() []Stats {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]Stats, 0, len(d.providers))
	for name, st := range d.providers {
		out = append(out, st.stats(name))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Provider < out[j].Provider })
	return out
}

// Summary returns aggregate counters suitable for metrics wiring.
func (d *Detector) Summary() Summary {
	d.mu.Lock()
	defer d.mu.Unlock()
	return Summary{
		Providers:    len(d.providers),
		Observations: d.observed,
		Anomalies:    d.anomalies,
		Clean:        d.observed - d.anomalies,
	}
}

// Reset drops all provider history and counters.
func (d *Detector) Reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.providers = make(map[string]*providerState)
	d.observed = 0
	d.anomalies = 0
}

func finite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func cleanZ(z float64) float64 {
	if math.Abs(z) < 1e-12 {
		return 0
	}
	return z
}
