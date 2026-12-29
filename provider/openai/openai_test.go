package openai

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

const testKey = "sk-test-secret-never-log"

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func prices() httpx.PriceTable {
	return httpx.PriceTable{InputPer1M: 0.15, OutputPer1M: 0.60}
}

func newServer(t *testing.T, fn http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(fn)
	t.Cleanup(srv.Close)
	return srv
}

func newAdapter(t *testing.T, baseURL string, mut func(*Config)) *Provider {
	t.Helper()
	cfg := Config{
		APIKey: testKey, BaseURL: baseURL, Model: "gpt-4o-mini",
		Prices:  prices(),
		Clock:   clock.NewReal(),
		Retry:   httpx.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond, Seed: 1},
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

func TestCallUsesUsageForCostAndSendsAuth(t *testing.T) {
	body := readFixture(t, "chat.json")
	var gotAuth, gotPath string
	var gotPrompt string
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		raw, _ := io.ReadAll(r.Body)
		gotPrompt = string(raw)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	p := newAdapter(t, srv.URL, nil)
	res, err := p.CallAt(context.Background(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), types.Call{IdempotencyKey: "k1", Prompt: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer "+testKey || gotPath != "/chat/completions" {
		t.Fatalf("auth=%q path=%q", gotAuth, gotPath)
	}
	if !strings.Contains(gotPrompt, `"hi"`) || !strings.Contains(gotPrompt, `"gpt-4o-mini"`) {
		t.Fatalf("request body missing model/prompt: %s", gotPrompt)
	}
	want := prices().Cost(12, 34)
	if res.Cost != want {
		t.Fatalf("cost = %.12f, want %.12f", res.Cost, want)
	}
	if res.ProviderID != "openai" || res.IdempotencyKey != "k1" {
		t.Fatalf("result = %+v", res)
	}
}

func TestCostMatchesExpectedLiteral(t *testing.T) {
	res := prices().Cost(12, 34)
	const want = 0.0000222
	if diff := res - want; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("cost = %v, want %v", res, want)
	}
}

func TestCostEstimatesWhenUsageMissing(t *testing.T) {
	body := readFixture(t, "chat_no_usage.json")
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) })
	p := newAdapter(t, srv.URL, nil)
	res, err := p.CallAt(context.Background(), time.Now(), types.Call{IdempotencyKey: "k", Prompt: "some prompt text here"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Cost <= 0 {
		t.Fatalf("expected estimated positive cost, got %v", res.Cost)
	}
}

func TestStreamingDeltasAndFinalCost(t *testing.T) {
	stream := readFixture(t, "stream.txt")
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(stream)
	})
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
	want := prices().Cost(10, 5)
	if res.Cost != want {
		t.Fatalf("stream cost = %v, want %v", res.Cost, want)
	}
}

func TestUnauthorizedIsTokenExpiredWithoutRetryAndNoKeyLeak(t *testing.T) {
	body := readFixture(t, "error_401.json")
	var attempts atomic.Int32
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write(body)
	})
	p := newAdapter(t, srv.URL, nil)
	_, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if !errors.Is(err, httpx.ErrTokenExpired) {
		t.Fatalf("err = %v, want ErrTokenExpired", err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("401 was retried: %d attempts", attempts.Load())
	}
	if strings.Contains(err.Error(), testKey) {
		t.Fatalf("error leaked API key: %v", err)
	}
}

func TestRateLimitRetriesThenSucceeds(t *testing.T) {
	limitBody := readFixture(t, "error_429.json")
	okBody := readFixture(t, "chat.json")
	var attempts atomic.Int32
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write(limitBody)
			return
		}
		_, _ = w.Write(okBody)
	})
	p := newAdapter(t, srv.URL, nil)
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); err != nil {
		t.Fatalf("call failed after retry: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
}

func TestUpstreamFailureExhaustsRetries(t *testing.T) {
	var attempts atomic.Int32
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"message":"boom"}}`))
	})
	p := newAdapter(t, srv.URL, func(c *Config) { c.Retry.MaxAttempts = 2 })
	_, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if !errors.Is(err, httpx.ErrUpstream) {
		t.Fatalf("err = %v, want ErrUpstream", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
}

func TestCircuitBreakerOpensAndHalfOpenRecovers(t *testing.T) {
	clk := clock.NewVirtual(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	var fail atomic.Bool
	fail.Store(true)
	var calls atomic.Int32
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if fail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(readFixture(t, "chat.json"))
	})
	p := newAdapter(t, srv.URL, func(c *Config) {
		c.Clock = clk
		c.Retry.MaxAttempts = 1
		c.Breaker = httpx.BreakerConfig{Threshold: 2, OpenFor: 50 * time.Millisecond, MaxOpenFor: time.Second}
	})
	for i := 0; i < 2; i++ {
		if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); !errors.Is(err, httpx.ErrUpstream) {
			t.Fatalf("call %d: err = %v", i, err)
		}
	}
	before := calls.Load()
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); !errors.Is(err, httpx.ErrCircuitOpen) {
		t.Fatalf("open breaker err = %v, want ErrCircuitOpen", err)
	}
	if calls.Load() != before {
		t.Fatal("open breaker still hit the network")
	}
	clk.Advance(60 * time.Millisecond)
	fail.Store(false)
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); err != nil {
		t.Fatalf("half-open probe failed: %v", err)
	}
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); err != nil {
		t.Fatalf("closed breaker failed: %v", err)
	}
}

func TestPing(t *testing.T) {
	var status atomic.Int32
	status.Store(200)
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models" {
			t.Errorf("ping path = %s", r.URL.Path)
		}
		w.WriteHeader(int(status.Load()))
		_, _ = w.Write([]byte(`{"data":[]}`))
	})
	p := newAdapter(t, srv.URL, nil)
	if err := p.Ping(context.Background()); err != nil {
		t.Fatalf("ping: %v", err)
	}
	status.Store(401)
	if err := p.Ping(context.Background()); !errors.Is(err, httpx.ErrTokenExpired) {
		t.Fatalf("ping 401 = %v, want ErrTokenExpired", err)
	}
}

func TestNewRequiresAPIKey(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("missing API key accepted")
	}
}

func TestRateLimitHeadersPublishGauge(t *testing.T) {
	body := readFixture(t, "chat.json")
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-ratelimit-limit-requests", "100")
		w.Header().Set("x-ratelimit-remaining-requests", "42")
		w.Header().Set("x-ratelimit-reset-requests", "2s")
		_, _ = w.Write(body)
	})
	reg := metrics.NewRegistry()
	p := newAdapter(t, srv.URL, func(c *Config) { c.Metrics = reg })
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); err != nil {
		t.Fatal(err)
	}
	if got := reg.GaugeVec("rate_limit_remaining", "").ValueLabels(map[string]string{"provider": "openai"}); got != 42 {
		t.Fatalf("rate_limit_remaining = %v, want 42", got)
	}
}
