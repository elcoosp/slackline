package loadgen

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestOpenLoopRunMeasuresErrorsAndPercentiles(t *testing.T) {
	cfg := Config{Rate: 2000, Duration: 50 * time.Millisecond, Workers: 8, Seed: 7}
	res := Run(context.Background(), cfg, func(context.Context) error { return nil })
	if res.Scheduled == 0 || res.Completed != res.Scheduled {
		t.Fatalf("scheduled=%d completed=%d", res.Scheduled, res.Completed)
	}
	if res.AddedP99 < res.AddedP50 {
		t.Fatalf("p99 %v < p50 %v", res.AddedP99, res.AddedP50)
	}
	errRes := Run(context.Background(), cfg, func(context.Context) error { return errors.New("boom") })
	if errRes.Errors != errRes.Scheduled {
		t.Fatalf("errors = %d, scheduled = %d", errRes.Errors, errRes.Scheduled)
	}
}

func TestPercentile(t *testing.T) {
	ds := []time.Duration{5, 1, 4, 2, 3}
	if got := percentile(ds, 0.5); got != 3 {
		t.Fatalf("p50 = %v", got)
	}
	if got := percentile(ds, 1.0); got != 5 {
		t.Fatalf("p100 = %v", got)
	}
	if got := percentile(nil, 0.9); got != 0 {
		t.Fatalf("empty = %v", got)
	}
}
