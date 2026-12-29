package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/metrics"
)

func testRateParser(h http.Header, now time.Time) RateLimit {
	var rl RateLimit
	if v := h.Get("x-test-remaining"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			rl.HasRemaining, rl.Remaining = true, n
		}
	}
	if v := h.Get("x-test-reset-ms"); v != "" {
		if ms, err := strconv.Atoi(v); err == nil {
			rl.HasReset, rl.Reset = true, now.Add(time.Duration(ms)*time.Millisecond)
		}
	}
	return rl
}

func TestRateLimitProactiveWaitAndGauge(t *testing.T) {
	reg := metrics.NewRegistry()
	var calls atomic.Int32
	var secondCallAt atomic.Int64
	start := time.Now()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 2 {
			secondCallAt.Store(time.Since(start).Milliseconds())
			w.Header().Set("x-test-remaining", "5")
		} else {
			w.Header().Set("x-test-remaining", "0")
			w.Header().Set("x-test-reset-ms", "40")
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	c := NewClient(ClientConfig{
		Timeout: time.Second, Clock: clock.NewReal(), Metrics: reg,
		Retry:           RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: 200 * time.Millisecond},
		RateLimitParser: testRateParser,
	})
	do := func() error {
		return c.Do(context.Background(), "p", "op", func(ctx context.Context) (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		}, nil, func(resp *http.Response) error { return nil })
	}
	if err := do(); err != nil {
		t.Fatal(err)
	}
	if got := reg.GaugeVec("rate_limit_remaining", "").ValueLabels(map[string]string{"provider": "p"}); got != 0 {
		t.Fatalf("gauge = %v, want 0", got)
	}
	if err := do(); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if got := secondCallAt.Load(); got < 30 {
		t.Fatalf("proactive wait did not delay the request: second call at %dms", got)
	}
	if got := reg.GaugeVec("rate_limit_remaining", "").ValueLabels(map[string]string{"provider": "p"}); got != 5 {
		t.Fatalf("gauge = %v, want 5", got)
	}
}

func TestRateLimitFarResetFailsFast(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("x-test-remaining", "0")
		w.Header().Set("x-test-reset-ms", "3600000")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	c := NewClient(ClientConfig{
		Timeout: time.Second, Clock: clock.NewReal(),
		Retry:           RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: 50 * time.Millisecond},
		RateLimitParser: testRateParser,
	})
	do := func() error {
		return c.Do(context.Background(), "p", "op", func(ctx context.Context) (*http.Request, error) {
			return http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		}, nil, func(resp *http.Response) error { return nil })
	}
	if err := do(); err != nil {
		t.Fatal(err)
	}
	before := calls.Load()
	err := do()
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("err = %v, want ErrRateLimited", err)
	}
	if calls.Load() != before {
		t.Fatal("far reset still hit the network instead of failing fast")
	}
}
