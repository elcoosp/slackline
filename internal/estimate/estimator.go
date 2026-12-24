package estimate

import (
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
	if s.slots[pos] == nil || s.epoch[pos] != idx {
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
	nowIdx int64
}

// New creates an Estimator with defaults applied.
func New(cfg Config) *Estimator {
	if cfg.Alpha <= 0 || cfg.Alpha >= 1 {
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
	return &Estimator{cfg: cfg, series: make(map[Key]*slotSeries)}
}

func (e *Estimator) epochOf(at time.Time) int64 {
	return at.UnixNano() / int64(e.cfg.BucketDuration)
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
	if idx > e.nowIdx {
		e.nowIdx = idx
	}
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
	if idx := e.epochOf(at); idx > e.nowIdx {
		e.nowIdx = idx
	}
	s := e.series[Key{Provider: provider, Class: class}]
	if s == nil {
		return 0, false
	}
	merged, err := NewSketch(e.cfg.Alpha)
	if err != nil {
		return 0, false
	}
	minEpoch := e.nowIdx - int64(e.cfg.Window) + 1
	for i, sk := range s.slots {
		if sk == nil || s.epoch[i] < minEpoch {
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
