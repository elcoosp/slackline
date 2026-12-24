package estimate

import (
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"testing"
	"time"
)

func TestNewSketchRejectsUnrepresentableAlpha(t *testing.T) {
	if _, err := NewSketch(1e-300); !errors.Is(err, ErrInvalidAlpha) {
		t.Fatalf("tiny alpha err = %v, want ErrInvalidAlpha", err)
	}
	if _, err := NewSketch(math.NaN()); !errors.Is(err, ErrInvalidAlpha) {
		t.Fatalf("NaN alpha err = %v, want ErrInvalidAlpha", err)
	}
}

func TestSketchExtremeValuesAndNaNQuantile(t *testing.T) {
	sk, err := NewSketch(1e-12)
	if err != nil {
		t.Fatalf("NewSketch(1e-12): %v", err)
	}
	sk.Observe(time.Duration(math.MaxInt64))
	sk.Observe(time.Duration(math.MinInt64))
	sk.Observe(0)
	sk.Observe(time.Nanosecond)
	if sk.Count() != 4 {
		t.Fatalf("count = %d, want 4", sk.Count())
	}
	for _, q := range []float64{0, 0.5, 0.9, 1, math.NaN(), math.Inf(1), -1} {
		if got := sk.Quantile(q); got < 0 {
			t.Fatalf("Quantile(%v) = %v, want non-negative", q, got)
		}
	}
	data := sk.Encode()
	got, err := DecodeSketch(data)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	if got.Count() != sk.Count() {
		t.Fatalf("round trip count = %d, want %d", got.Count(), sk.Count())
	}
}

func TestDecodeSketchRejectsNegativeBucketKey(t *testing.T) {
	buf := make([]byte, 16+12)
	binary.BigEndian.PutUint64(buf[0:8], math.Float64bits(0.01))
	binary.BigEndian.PutUint64(buf[8:16], 1)
	binary.BigEndian.PutUint32(buf[16:20], 0xffffffff)
	binary.BigEndian.PutUint64(buf[20:28], 1)
	if _, err := DecodeSketch(buf); !errors.Is(err, ErrCorruptData) {
		t.Fatalf("negative key err = %v, want ErrCorruptData", err)
	}
}

func TestEstimatorWindowUsesQueryTimePerSeries(t *testing.T) {
	e := New(Config{Window: 4, BucketDuration: time.Second, MinSamples: 5})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 6; i++ {
		e.Observe(now, "a", "c", 100*time.Millisecond)
	}
	// An observation far in the future for another series must not expire the
	// first series' samples when queried at the original time.
	e.Observe(now.Add(100*time.Second), "b", "c", 200*time.Millisecond)
	if _, ok := e.Quantile(now, "a", "c", 0.5); !ok {
		t.Fatal("unrelated future observation expired another series")
	}
}

func TestEstimatorStaleObservationDoesNotOverwriteNewerBucket(t *testing.T) {
	e := New(Config{Window: 2, BucketDuration: time.Second, MinSamples: 5})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 6; i++ {
		e.Observe(now, "a", "c", 100*time.Millisecond)
	}
	// Same ring slot as now, but an older epoch: must be dropped, not replace
	// the current bucket.
	e.Observe(now.Add(-2*time.Second), "a", "c", 5*time.Second)
	got, ok := e.Quantile(now, "a", "c", 0.9)
	if !ok {
		t.Fatal("stale observation evicted the current bucket")
	}
	if got > 500*time.Millisecond {
		t.Fatalf("quantile = %v, stale sample leaked into window", got)
	}
}

func TestEstimatorExtremeTimestampsDoNotOverflow(t *testing.T) {
	e := New(Config{Window: 4, BucketDuration: time.Second, MinSamples: 1})
	ancient := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	future := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	e.Observe(ancient, "a", "c", time.Millisecond)
	e.Observe(future, "a", "c", time.Millisecond)
	_, _ = e.Quantile(ancient, "a", "c", 0.5)
	_, _ = e.Quantile(future, "a", "c", 0.5)
}

func TestEstimatorCopiesPriors(t *testing.T) {
	priors := map[Key]time.Duration{{Provider: "rt", Class: "c"}: 5 * time.Second}
	e := New(Config{Priors: priors})
	priors[Key{Provider: "rt", Class: "c"}] = time.Hour
	if got := e.Prior("rt", "c"); got != 5*time.Second {
		t.Fatalf("prior = %v, want defensively copied 5s", got)
	}
}

func TestEstimatorConcurrentObserveAndQuantile(t *testing.T) {
	e := New(Config{Window: 4, BucketDuration: time.Second, MinSamples: 1})
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				e.Observe(now, "p", "c", time.Duration(w*10+i+1)*time.Millisecond)
				_, _ = e.Quantile(now, "p", "c", 0.9)
				_, _ = e.Estimate(now, "p", "c", 0.9)
			}
		}(w)
	}
	wg.Wait()
}
