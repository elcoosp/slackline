package anthropic

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/httpx"
	"github.com/elcoosp/slackline/internal/metrics"
	"github.com/elcoosp/slackline/internal/types"
)

const testKey = "sk-ant-test-secret"

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newAdapter(t *testing.T, baseURL string, mut func(*Config)) *Provider {
	t.Helper()
	cfg := Config{
		APIKey: testKey, BaseURL: baseURL, Model: "claude-3-5-sonnet-latest",
		Prices:  httpx.PriceTable{InputPer1M: 3, OutputPer1M: 15},
		Clock:   clock.NewReal(),
		Retry:   httpx.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond, Seed: 2},
		Timeout: 2 * time.Second,
	}
	if mut != nil {
		mut(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCallGoldenCostAndHeaders(t *testing.T) {
	body := fixture(t, "message.json")
	var gotKey, gotVersion, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-api-key")
		gotVersion = r.Header.Get("anthropic-version")
		gotPath = r.URL.Path
		_, _ = io.ReadAll(r.Body)
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	res, err := p.CallAt(context.Background(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if gotKey != testKey || gotVersion != APIVersion || gotPath != "/messages" {
		t.Fatalf("headers key=%q version=%q path=%q", gotKey, gotVersion, gotPath)
	}
	// 12 input tokens * $3/1M + 34 output * $15/1M
	const want = 12*3.0/1e6 + 34*15.0/1e6
	if diff := res.Cost - want; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("cost = %v, want %v", res.Cost, want)
	}
	if res.ProviderID != "anthropic" {
		t.Fatalf("provider = %q", res.ProviderID)
	}
}

func TestStreaming(t *testing.T) {
	stream := fixture(t, "stream.txt")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(stream)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	var deltas []string
	res, err := p.CallStream(context.Background(), types.Call{IdempotencyKey: "s", Prompt: "hi"}, func(text string) error {
		deltas = append(deltas, text)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(deltas, "") != "Hello" {
		t.Fatalf("deltas = %v", deltas)
	}
	want := 10*3.0/1e6 + 5*15.0/1e6
	if diff := res.Cost - want; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("stream cost = %v, want %v", res.Cost, want)
	}
}

func TestAuthErrorAndNoKeyLeak(t *testing.T) {
	body := fixture(t, "error_401.json")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	_, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if !errors.Is(err, httpx.ErrTokenExpired) {
		t.Fatalf("err = %v, want ErrTokenExpired", err)
	}
	if strings.Contains(err.Error(), testKey) {
		t.Fatal("error leaked API key")
	}
}

func TestRetryAndBreaker(t *testing.T) {
	var attempts atomic.Int32
	var fail atomic.Bool
	fail.Store(true)
	body := fixture(t, "message.json")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if fail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, func(c *Config) {
		c.Clock = clock.NewReal()
		c.Retry.MaxAttempts = 2
		c.Breaker = httpx.BreakerConfig{Threshold: 2, OpenFor: 40 * time.Millisecond, MaxOpenFor: time.Second}
	})
	_, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if !errors.Is(err, httpx.ErrUpstream) {
		t.Fatalf("err = %v, want ErrUpstream", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
	_, err = p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if !errors.Is(err, httpx.ErrUpstream) {
		t.Fatalf("second call err = %v, want ErrUpstream", err)
	}
	before := attempts.Load()
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); !errors.Is(err, httpx.ErrCircuitOpen) {
		t.Fatalf("breaker err = %v, want ErrCircuitOpen", err)
	}
	if attempts.Load() != before {
		t.Fatal("open breaker hit the network")
	}
	time.Sleep(50 * time.Millisecond)
	fail.Store(false)
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); err != nil {
		t.Fatalf("half-open probe: %v", err)
	}
}

func TestPing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models" {
			t.Errorf("path = %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"data":[]}`))
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	if err := p.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestRateLimitHeadersPublishGauge(t *testing.T) {
	body := fixture(t, "message.json")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("anthropic-ratelimit-requests-limit", "50")
		w.Header().Set("anthropic-ratelimit-requests-remaining", "7")
		w.Header().Set("anthropic-ratelimit-requests-reset", "2026-12-29T16:00:00Z")
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	reg := metrics.NewRegistry()
	p := newAdapter(t, srv.URL, func(c *Config) { c.Metrics = reg })
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); err != nil {
		t.Fatal(err)
	}
	if got := reg.GaugeVec("rate_limit_remaining", "").ValueLabels(map[string]string{"provider": "anthropic"}); got != 7 {
		t.Fatalf("rate_limit_remaining = %v, want 7", got)
	}
}
