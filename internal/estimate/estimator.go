package estimate

import (
	"math"
	"math/big"
	"sync"
	"time"
)

// Key identifies an estimator series.
type Key struct {
	Provider string
	Class    string
}

// Config configures an Estimator.
type Config struct {
	// Alpha is the sketch relative error (default 0.01).
	Alpha float64
	// Window is the number of buckets retained (default 12).
	Window int
	// BucketDuration is the duration of one window slot (default 10s).
	BucketDuration time.Duration
	// MinSamples is the number of in-window samples below which the prior is
	// returned instead of a measured quantile (default 24).
	MinSamples int64
	// Priors overrides the conservative prior per series.
	Priors map[Key]time.Duration
	// DefaultPrior is used for series without an entry in Priors (default 2s).
	DefaultPrior time.Duration
}

type slotSeries struct {
	slots []*Sketch
	epoch []int64
}

func (s *slotSeries) bucket(idx int64, alpha float64, window int) *Sketch {
	pos := int(((idx % int64(window)) + int64(window)) % int64(window))
	if s.slots == nil {
		s.slots = make([]*Sketch, window)
		s.epoch = make([]int64, window)
	}
	if s.slots[pos] == nil {
		sk, err := NewSketch(alpha)
		if err != nil {
			return nil
		}
		s.slots[pos] = sk
		s.epoch[pos] = idx
	}
	if s.epoch[pos] != idx {
		// Never let a late observation overwrite a newer bucket that happens
		// to share the same ring slot.
		if idx < s.epoch[pos] {
			return nil
		}
		sk, err := NewSketch(alpha)
		if err != nil {
			return nil
		}
		s.slots[pos] = sk
		s.epoch[pos] = idx
	}
	return s.slots[pos]
}

// Estimator keeps sliding-window sketches per (provider, class).
type Estimator struct {
	cfg    Config
	mu     sync.Mutex
	series map[Key]*slotSeries
}

// New creates an Estimator with defaults applied.
func New(cfg Config) *Estimator {
	if cfg.Alpha <= 0 || cfg.Alpha >= 1 || math.IsNaN(cfg.Alpha) {
		cfg.Alpha = 0.01
	}
	if cfg.Window <= 0 {
		cfg.Window = 12
	}
	if cfg.BucketDuration <= 0 {
		cfg.BucketDuration = 10 * time.Second
	}
	if cfg.MinSamples <= 0 {
		cfg.MinSamples = 24
	}
	if cfg.DefaultPrior <= 0 {
		cfg.DefaultPrior = 2 * time.Second
	}
	if len(cfg.Priors) > 0 {
		priors := make(map[Key]time.Duration, len(cfg.Priors))
		for k, v := range cfg.Priors {
			priors[k] = v
		}
		cfg.Priors = priors
	}
	return &Estimator{cfg: cfg, series: make(map[Key]*slotSeries)}
}

func (e *Estimator) epochOf(at time.Time) int64 {
	const nsPerSec = int64(time.Second)
	bd := int64(e.cfg.BucketDuration)
	sec := at.Unix()
	nsec := int64(at.Nanosecond())
	if sec > math.MinInt64/nsPerSec && sec < math.MaxInt64/nsPerSec {
		return floorDiv(sec*nsPerSec+nsec, bd)
	}
	// Extreme timestamps can overflow UnixNano; fall back to big integers.
	var total big.Int
	total.SetInt64(sec)
	total.Mul(&total, big.NewInt(nsPerSec))
	total.Add(&total, big.NewInt(nsec))
	den := big.NewInt(bd)
	var q, r big.Int
	q.QuoRem(&total, den, &r)
	// QuoRem truncates toward zero; adjust to floor for negative timestamps.
	if total.Sign() < 0 && r.Sign() != 0 {
		q.Sub(&q, big.NewInt(1))
	}
	if q.IsInt64() {
		return q.Int64()
	}
	if q.Sign() < 0 {
		return math.MinInt64
	}
	return math.MaxInt64
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if r := a % b; r != 0 && (r < 0) != (b < 0) {
		q--
	}
	return q
}

// Observe records one latency sample for a series.
func (e *Estimator) Observe(at time.Time, provider, class string, d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	k := Key{Provider: provider, Class: class}
	s := e.series[k]
	if s == nil {
		s = &slotSeries{}
		e.series[k] = s
	}
	idx := e.epochOf(at)
	b := s.bucket(idx, e.cfg.Alpha, e.cfg.Window)
	if b != nil {
		b.Observe(d)
	}
}

// Quantile returns the measured quantile and whether the series has enough
// recent samples. The returned quantile is 0 when cold.
func (e *Estimator) Quantile(at time.Time, provider, class string, q float64) (time.Duration, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	idx := e.epochOf(at)
	s := e.series[Key{Provider: provider, Class: class}]
	if s == nil {
		return 0, false
	}
	merged, err := NewSketch(e.cfg.Alpha)
	if err != nil {
		return 0, false
	}
	window := int64(e.cfg.Window)
	var minEpoch int64 = math.MinInt64
	if idx > math.MinInt64+window-1 {
		minEpoch = idx - window + 1
	}
	for i, sk := range s.slots {
		if sk == nil || s.epoch[i] < minEpoch || s.epoch[i] > idx {
			continue
		}
		merged.Merge(sk)
	}
	if merged.Count() < e.cfg.MinSamples {
		return 0, false
	}
	return merged.Quantile(q), true
}

// Prior returns the configured conservative prior for a series.
func (e *Estimator) Prior(provider, class string) time.Duration {
	if p, ok := e.cfg.Priors[Key{Provider: provider, Class: class}]; ok && p > 0 {
		return p
	}
	return e.cfg.DefaultPrior
}

// Estimate returns the measured quantile when warm, otherwise the prior.
func (e *Estimator) Estimate(at time.Time, provider, class string, q float64) (time.Duration, bool) {
	if d, ok := e.Quantile(at, provider, class, q); ok {
		return d, true
	}
	return e.Prior(provider, class), false
}
