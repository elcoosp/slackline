// Package loadgen is an open-loop load generator: arrival times are drawn from
// a seeded Poisson process independently of service completions, so queueing
// delay (coordinated omission) is measured honestly.
package loadgen

import (
	"context"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

// Config configures a load run.
type Config struct {
	Rate     float64
	Duration time.Duration
	Workers  int
	Seed     int64
}

// Result summarises a run.
type Result struct {
	Scheduled   int           `json:"scheduled"`
	Completed   int           `json:"completed"`
	Errors      int           `json:"errors"`
	AddedP50    time.Duration `json:"added_p50_ns"`
	AddedP99    time.Duration `json:"added_p99_ns"`
	AddedP999   time.Duration `json:"added_p999_ns"`
	ServiceP99  time.Duration `json:"service_p99_ns"`
	ServiceP999 time.Duration `json:"service_p999_ns"`
	Throughput  float64       `json:"throughput_rps"`
	Elapsed     time.Duration `json:"elapsed_ns"`
}

// Run schedules Poisson arrivals at cfg.Rate for cfg.Duration and calls fn for
// each, measuring completion_actual - arrival_scheduled.
func Run(ctx context.Context, cfg Config, fn func(context.Context) error) Result {
	if cfg.Rate <= 0 {
		cfg.Rate = 1000
	}
	if cfg.Duration <= 0 {
		cfg.Duration = time.Second
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 64
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = 1
	}
	rng := rand.New(rand.NewSource(seed))
	clk := clock.NewReal()

	start := clk.Now()
	var arrivals []time.Time
	t := 0.0
	for {
		t += rng.ExpFloat64() / cfg.Rate
		if t > cfg.Duration.Seconds() {
			break
		}
		arrivals = append(arrivals, start.Add(time.Duration(t*float64(time.Second))))
	}
	added := make([]time.Duration, len(arrivals))
	service := make([]time.Duration, len(arrivals))
	var completed, errs atomic.Int64
	var wg sync.WaitGroup
	sem := make(chan struct{}, cfg.Workers)

	for i, at := range arrivals {
		wg.Add(1)
		go func(i int, at time.Time) {
			defer wg.Done()
			for {
				d := at.Sub(clk.Now())
				if d <= 0 {
					break
				}
				if d > time.Millisecond {
					d = time.Millisecond
				}
				clk.Sleep(d)
			}
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()
			svcStart := clk.Now()
			if err := fn(ctx); err != nil {
				errs.Add(1)
			}
			service[i] = clk.Now().Sub(svcStart)
			added[i] = clk.Now().Sub(at)
			completed.Add(1)
		}(i, at)
	}
	wg.Wait()
	elapsed := clk.Now().Sub(start)
	return Result{
		Scheduled:   len(arrivals),
		Completed:   int(completed.Load()),
		Errors:      int(errs.Load()),
		AddedP50:    percentile(added, 0.50),
		AddedP99:    percentile(added, 0.99),
		AddedP999:   percentile(added, 0.999),
		ServiceP99:  percentile(service, 0.99),
		ServiceP999: percentile(service, 0.999),
		Throughput:  float64(completed.Load()) / math.Max(elapsed.Seconds(), 1e-9),
		Elapsed:     elapsed,
	}
}

func percentile(ds []time.Duration, q float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
