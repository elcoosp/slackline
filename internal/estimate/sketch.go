// Package estimate provides a bounded-memory quantile sketch (log-linear,
// DDSketch-style) with a proven relative error bound, plus a sliding-window
// estimator per (provider, size class) with conservative cold-start priors.
package estimate

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// Errors returned by sketch operations.
var (
	ErrInvalidAlpha = errors.New("estimate: alpha must be in (0,1)")
	ErrCorruptData  = errors.New("estimate: corrupt sketch encoding")
)

// Sketch is a mergeable quantile sketch over time.Duration values with a
// relative error bound of alpha.
type Sketch struct {
	alpha    float64
	gamma    float64
	logGamma float64
	counts   map[int32]int64
	n        int64
}

// NewSketch creates a sketch with relative error <= alpha (0 < alpha < 1).
func NewSketch(alpha float64) (*Sketch, error) {
	if !(alpha > 0 && alpha < 1) {
		return nil, fmt.Errorf("%w: %v", ErrInvalidAlpha, alpha)
	}
	gamma := (1 + alpha) / (1 - alpha)
	logGamma := math.Log(gamma)
	if !(gamma > 1) || !(logGamma > 0) || math.IsInf(gamma, 0) {
		return nil, fmt.Errorf("%w: %v is below the representable resolution", ErrInvalidAlpha, alpha)
	}
	return &Sketch{
		alpha:    alpha,
		gamma:    gamma,
		logGamma: logGamma,
		counts:   make(map[int32]int64),
	}, nil
}

// Alpha returns the sketch's relative error bound.
func (s *Sketch) Alpha() float64 { return s.alpha }

func (s *Sketch) keyOf(v float64) int32 {
	if v < 1 {
		v = 1
	}
	k := math.Ceil(math.Log(v) / s.logGamma)
	if !(k > float64(math.MinInt32)) {
		return math.MinInt32
	}
	if k > float64(math.MaxInt32) {
		return math.MaxInt32
	}
	return int32(k)
}

func (s *Sketch) valueOf(key int32) float64 {
	return math.Pow(s.gamma, float64(key)) / math.Sqrt(s.gamma)
}

// Observe records one duration.
func (s *Sketch) Observe(d time.Duration) {
	v := float64(d.Nanoseconds())
	if v < 1 {
		v = 1
	}
	s.counts[s.keyOf(v)]++
	s.n++
}

// Count returns the number of observations.
func (s *Sketch) Count() int64 { return s.n }

// Merge folds other into s.
func (s *Sketch) Merge(other *Sketch) {
	if other == nil || other == s {
		return
	}
	if other.alpha != s.alpha {
		// Re-bucket each observed count conservatively at the midpoint.
		for k, c := range other.counts {
			v := other.valueOf(k)
			s.counts[s.keyOf(v)] += c
			s.n += c
		}
		return
	}
	for k, c := range other.counts {
		s.counts[k] += c
		s.n += c
	}
}

// Reset clears the sketch.
func (s *Sketch) Reset() {
	for k := range s.counts {
		delete(s.counts, k)
	}
	s.n = 0
}

// Quantile returns the estimated q-quantile (0 < q <= 1); 0 when empty.
func (s *Sketch) Quantile(q float64) time.Duration {
	if s.n == 0 {
		return 0
	}
	if math.IsNaN(q) || q > 1 {
		q = 1
	}
	if q <= 0 {
		q = 1.0 / float64(s.n)
	}
	keys := make([]int32, 0, len(s.counts))
	for k := range s.counts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	rank := int64(math.Ceil(q * float64(s.n)))
	if rank < 1 {
		rank = 1
	}
	var cum int64
	for _, k := range keys {
		cum += s.counts[k]
		if cum >= rank {
			return time.Duration(s.valueOf(k))
		}
	}
	return time.Duration(s.valueOf(keys[len(keys)-1]))
}

// Encode serialises the sketch deterministically.
func (s *Sketch) Encode() []byte {
	keys := make([]int32, 0, len(s.counts))
	for k := range s.counts {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	buf := make([]byte, 0, 16+len(keys)*12)
	buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(s.alpha))
	buf = binary.BigEndian.AppendUint64(buf, uint64(len(keys)))
	for _, k := range keys {
		buf = binary.BigEndian.AppendUint32(buf, uint32(k))           //nolint:gosec // k is a sketch bucket index, round-tripped through DecodeSketch
		buf = binary.BigEndian.AppendUint64(buf, uint64(s.counts[k])) //nolint:gosec // observation counts are non-negative
	}
	return buf
}

// DecodeSketch parses a sketch produced by Encode. It validates bounds so a
// fuzzed input cannot allocate unbounded memory.
func DecodeSketch(data []byte) (*Sketch, error) {
	if len(data) < 16 {
		return nil, ErrCorruptData
	}
	alpha := math.Float64frombits(binary.BigEndian.Uint64(data[0:8]))
	s, err := NewSketch(alpha)
	if err != nil {
		return nil, errors.Join(ErrCorruptData, err)
	}
	count := binary.BigEndian.Uint64(data[8:16])
	if count > uint64((len(data)-16)/12) { //nolint:gosec // len(data) >= 16 checked above
		return nil, ErrCorruptData
	}
	off := 16
	for i := uint64(0); i < count; i++ {
		if off+12 > len(data) {
			return nil, ErrCorruptData
		}
		k := int32(binary.BigEndian.Uint32(data[off : off+4])) //nolint:gosec // bucket indices are 32-bit signed values by construction
		raw := binary.BigEndian.Uint64(data[off+4 : off+12])
		off += 12
		if k < 0 {
			return nil, ErrCorruptData
		}
		if raw > math.MaxInt64/2 {
			return nil, ErrCorruptData
		}
		c := int64(raw)
		if s.n > math.MaxInt64-c {
			return nil, ErrCorruptData
		}
		if c == 0 {
			continue
		}
		s.counts[k] += c
		if s.counts[k] < 0 {
			return nil, ErrCorruptData
		}
		s.n += c
	}
	return s, nil
}
