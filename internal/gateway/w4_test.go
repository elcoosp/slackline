package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/metrics"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

func TestCORSPreflightBypassesProviderAndRateLimit(t *testing.T) {
	g, rt, _ := newTestGateway(t, func(c *Config) {
		c.AllowedOrigins = []string{"https://app.example"}
		c.AllowedMethods = []string{http.MethodPost, http.MethodOptions}
		c.AllowedHeaders = []string{"Content-Type", "X-API-Key"}
		c.MaxAge = 123
		c.Rate = 1
		c.Burst = 1
	})
	req := httptest.NewRequest(http.MethodOptions, "/decide", nil)
	req.Header.Set("Origin", "https://app.example")
	req.Header.Set("Access-Control-Request-Method", http.MethodPost)
	req.Header.Set("Access-Control-Request-Headers", "content-type")
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("preflight status = %d, want 204 body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example" {
		t.Fatalf("allow-origin = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(got, http.MethodPost) {
		t.Fatalf("allow-methods = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Headers"); !strings.Contains(got, "X-API-Key") {
		t.Fatalf("allow-headers = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Max-Age"); got != "123" {
		t.Fatalf("max-age = %q", got)
	}
	if rt.calls.Load() != 0 {
		t.Fatalf("preflight reached provider: %d calls", rt.calls.Load())
	}

	// Preflight is not rate limited: repeated preflights still succeed.
	for i := 0; i < 3; i++ {
		r := httptest.NewRequest(http.MethodOptions, "/decide", nil)
		r.Header.Set("Origin", "https://app.example")
		r.Header.Set("Access-Control-Request-Method", http.MethodPost)
		w := httptest.NewRecorder()
		g.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusNoContent {
			t.Fatalf("repeat preflight %d status = %d", i, w.Code)
		}
	}

	// A normal request from an allowed origin gets CORS headers.
	req = httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "cors")))
	req.Header.Set("Origin", "https://app.example")
	req.Header.Set("X-API-Key", "cors-key")
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("simple request status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://app.example" {
		t.Fatalf("simple allow-origin = %q", got)
	}

	// Disallowed origin preflight is rejected without reaching the provider.
	req = httptest.NewRequest(http.MethodOptions, "/decide", nil)
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Access-Control-Request-Method", http.MethodPost)
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("disallowed origin status = %d, want 403", rec.Code)
	}
	if rt.calls.Load() != 1 {
		t.Fatalf("provider calls = %d, want 1", rt.calls.Load())
	}
}

func TestAPIKeyRateLimitSeparateBucketsAndExemptPaths(t *testing.T) {
	g, rt, _ := newTestGateway(t, func(c *Config) {
		c.Rate = 1
		c.Burst = 1
	})
	send := func(key string, useBearer bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "rl-"+key)))
		if useBearer {
			req.Header.Set("Authorization", "Bearer "+key)
		} else {
			req.Header.Set("X-API-Key", key)
		}
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		return rec
	}
	if rec := send("key-one", false); rec.Code != http.StatusOK {
		t.Fatalf("first request status = %d body=%s", rec.Code, rec.Body.String())
	}
	rec := send("key-one", false)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got == "" || got == "0" {
		t.Fatalf("Retry-After = %q", got)
	}
	assertErrorBody(t, rec)

	if rec := send("key-two", false); rec.Code != http.StatusOK {
		t.Fatalf("distinct key status = %d, want 200", rec.Code)
	}
	if rec := send("key-three", true); rec.Code != http.StatusOK {
		t.Fatalf("bearer key status = %d, want 200", rec.Code)
	}

	// The raw API key must never be stored as a bucket key.
	wantHash := apiKeyHash("key-one")
	for k := range g.limiter.buckets {
		if k == "key-one" || strings.Contains(k, "key-one") {
			t.Fatalf("raw API key stored as limiter bucket key: %q", k)
		}
	}
	if _, ok := g.limiter.buckets[wantHash]; !ok {
		t.Fatalf("expected hashed bucket %q", wantHash)
	}

	// Rate-limited key still reaches maintenance endpoints.
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-API-Key", "key-one")
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", path, rec.Code)
		}
	}
	if rt.calls.Load() != 3 {
		t.Fatalf("provider calls = %d, want 3", rt.calls.Load())
	}
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "api_key_rate_limited_total 1") {
		t.Fatalf("rate limit metric missing:\n%s", rec.Body.String())
	}
}

func TestAPIKeyRateLimitRefillsOverTime(t *testing.T) {
	clk := clock.NewVirtual(epoch)
	rt := &stubProvider{name: "rt", mode: types.Realtime}
	cfg := Config{
		Policy:    policy.New(),
		Providers: map[types.Mode]provider.Provider{types.Realtime: rt},
		Clock:     clk,
		Rate:      1,
		Burst:     1,
	}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(5*time.Second), false, "refill-1")))
	req.Header.Set("X-API-Key", "refill-key")
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("first status = %d body=%s", rec.Code, rec.Body.String())
	}
	clk.Sleep(1100 * time.Millisecond)
	req = httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(5*time.Second), false, "refill-2")))
	req.Header.Set("X-API-Key", "refill-key")
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("refilled status = %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestResponseBodyCapReturns502WithoutPartialWrite(t *testing.T) {
	g, _, _ := newTestGateway(t, func(c *Config) { c.MaxResponseBytes = 32 })
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "cap")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("decide status = %d, want 502 body=%s", rec.Code, rec.Body.String())
	}
	assertErrorBody(t, rec)

	req = httptest.NewRequest(http.MethodPost, "/dispatch", strings.NewReader(`{"call":{"TaskID":"t","Step":1,"IdempotencyKey":"dcap"}}`))
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("dispatch status = %d, want 502 body=%s", rec.Code, rec.Body.String())
	}
	assertErrorBody(t, rec)

	g2, _, _ := newTestGateway(t, func(c *Config) { c.MaxResponseBytes = 1 << 20 })
	req = httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "cap-ok")))
	rec = httptest.NewRecorder()
	g2.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("generous cap status = %d body=%s", rec.Code, rec.Body.String())
	}
}

type pingerProvider struct {
	*stubProvider
	pingErr error
}

func (p *pingerProvider) Ping(context.Context) error { return p.pingErr }

func TestReadyzChecksJournalAndProviders(t *testing.T) {
	path := t.TempDir() + "/ready.wal"
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	rt := &pingerProvider{stubProvider: &stubProvider{name: "rt", mode: types.Realtime}}
	cfg := Config{
		Policy:    policy.New(),
		Providers: map[types.Mode]provider.Provider{types.Realtime: rt},
		Journal:   j,
		Clock:     clock.NewVirtual(epoch),
	}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready status = %d body=%s", rec.Code, rec.Body.String())
	}
	var ready struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ready); err != nil {
		t.Fatal(err)
	}
	if ready.Status != "ready" || ready.Checks["journal"] != "ok" || ready.Checks["provider:rt"] != "ok" {
		t.Fatalf("ready body = %+v", ready)
	}

	rt.pingErr = errors.New("provider unreachable")
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("failing ping status = %d, want 503", rec.Code)
	}
	ready = struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}{}
	if err := json.Unmarshal(rec.Body.Bytes(), &ready); err != nil {
		t.Fatal(err)
	}
	if ready.Status == "ready" || ready.Checks["provider:rt"] == "ok" {
		t.Fatalf("failing ping body = %+v", ready)
	}

	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	rt.pingErr = nil
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("closed journal status = %d, want 503", rec.Code)
	}
	ready = struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}{}
	if err := json.Unmarshal(rec.Body.Bytes(), &ready); err != nil {
		t.Fatal(err)
	}
	if ready.Checks["journal"] == "" || ready.Checks["journal"] == "ok" {
		t.Fatalf("closed journal checks = %+v", ready.Checks)
	}

	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/readyz", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /readyz status = %d, want 405", rec.Code)
	}
}

func TestSharedRegistryMetricsIncludeHardeningFamilies(t *testing.T) {
	reg := metrics.NewRegistry()
	g, _, _ := newTestGateway(t, func(c *Config) { c.Metrics = reg })
	body := decideBody(epoch.Add(2*time.Second), false, "shared-metric")
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "shared-metric")
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d", i, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := rec.Body.String()
	for _, want := range []string{
		`decisions_total{mode="realtime"} 1`,
		`provider_calls_total{provider="rt"} 1`,
		"cache_replays_total 1",
		"dedup_hits_total 1",
		"decision_latency_seconds_count 1",
		"decision_latency_seconds_bucket",
		`circuit_breaker_state{provider="rt"} 0`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics missing %q:\n%s", want, out)
		}
	}

	rt := g.cfg.Providers[types.Realtime].(*stubProvider)
	rt.onCall = func(context.Context, types.Call) (provider.CallResult, error) {
		return provider.CallResult{}, errors.New("down")
	}
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "shared-fail")))
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("failing provider status = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out = rec.Body.String()
	for _, want := range []string{
		`provider_errors_total{provider="rt"} 1`,
		`circuit_breaker_state{provider="rt"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics missing %q:\n%s", want, out)
		}
	}
}

type streamingStubProvider struct {
	*stubProvider
	deltas    []string
	streamErr error
}

func (s *streamingStubProvider) CallStream(ctx context.Context, call types.Call, onDelta func(string) error) (provider.CallResult, error) {
	for _, d := range s.deltas {
		if err := onDelta(d); err != nil {
			return provider.CallResult{}, err
		}
	}
	if s.streamErr != nil {
		return provider.CallResult{}, s.streamErr
	}
	return s.Call(ctx, call)
}

func TestSSEStreamsProviderDeltasThenResult(t *testing.T) {
	sp := &streamingStubProvider{
		stubProvider: &stubProvider{name: "rt", mode: types.Realtime},
		deltas:       []string{"Hel", "lo"},
	}
	g, _, _ := newTestGateway(t, func(c *Config) {
		c.Providers[types.Realtime] = sp
	})
	req := httptest.NewRequest(http.MethodPost, "/decide?stream=1", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "stream-delta")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	out := rec.Body.String()
	for _, want := range []string{
		"event: decision",
		"event: delta",
		`"delta":"Hel"`,
		`"delta":"lo"`,
		"event: result",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("SSE output missing %q:\n%s", want, out)
		}
	}
	if strings.Count(out, "event: delta") != 2 {
		t.Fatalf("delta event count:\n%s", out)
	}
}

func TestSSEStreamingProviderErrorEmitsErrorEvent(t *testing.T) {
	sp := &streamingStubProvider{
		stubProvider: &stubProvider{name: "rt", mode: types.Realtime},
		deltas:       []string{"partial"},
		streamErr:    errors.New("stream failed"),
	}
	g, _, _ := newTestGateway(t, func(c *Config) {
		c.Providers[types.Realtime] = sp
	})
	req := httptest.NewRequest(http.MethodPost, "/decide?stream=1", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "stream-err")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	out := rec.Body.String()
	if !strings.Contains(out, "event: delta") || !strings.Contains(out, "event: error") || strings.Contains(out, "event: result") {
		t.Fatalf("unexpected SSE output:\n%s", out)
	}
}

func TestNonStreamingRequestDoesNotUseStreamingCall(t *testing.T) {
	sp := &streamingStubProvider{
		stubProvider: &stubProvider{name: "rt", mode: types.Realtime},
		deltas:       []string{"should-not-stream"},
	}
	g, _, _ := newTestGateway(t, func(c *Config) {
		c.Providers[types.Realtime] = sp
	})
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "no-stream")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "should-not-stream") {
		t.Fatalf("deltas leaked into JSON response: %s", rec.Body.String())
	}
	if sp.calls.Load() != 1 {
		t.Fatalf("Call calls = %d, want 1", sp.calls.Load())
	}
}
