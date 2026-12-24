package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

func TestHealthz(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content-type = %q", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["status"] != "ok" {
		t.Fatalf("body = %v", body)
	}

	req = httptest.NewRequest(http.MethodPost, "/healthz", nil)
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", rec.Code)
	}
	if rec.Header().Get("Allow") != http.MethodGet {
		t.Fatalf("Allow = %q, want GET", rec.Header().Get("Allow"))
	}
	assertErrorBody(t, rec)
}

func TestRequestIDEchoAndGeneration(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)

	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "rid")))
	req.Header.Set("Idempotency-Key", "rid")
	req.Header.Set("X-Request-Id", "req-abc-123")
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Request-Id"); got != "req-abc-123" {
		t.Fatalf("X-Request-Id = %q, want echoed id", got)
	}

	errReq := httptest.NewRequest(http.MethodGet, "/decide", nil)
	errReq.Header.Set("X-Request-Id", "req-on-error")
	errRec := httptest.NewRecorder()
	g.Handler().ServeHTTP(errRec, errReq)
	if errRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", errRec.Code)
	}
	if got := errRec.Header().Get("X-Request-Id"); got != "req-on-error" {
		t.Fatalf("error response X-Request-Id = %q, want echoed id", got)
	}

	var ids []string
	for i := 0; i < 2; i++ {
		r := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		w := httptest.NewRecorder()
		g.Handler().ServeHTTP(w, r)
		id := w.Header().Get("X-Request-Id")
		if id == "" {
			t.Fatal("generated X-Request-Id is empty")
		}
		ids = append(ids, id)
	}
	if ids[0] == ids[1] {
		t.Fatalf("generated request ids collided: %q", ids[0])
	}
}

func TestMetricsAfterDecide(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	body := decideBody(epoch.Add(2*time.Second), false, "m1")
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "m1")
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d status = %d", i, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("metrics content-type = %q", ct)
	}
	out := rec.Body.String()
	for _, want := range []string{
		`decisions_total{mode="realtime"} 1`,
		`provider_calls_total{provider="rt"} 1`,
		"cache_replays_total 1",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, `provider_errors_total{provider="rt"}`) {
		t.Fatalf("unexpected provider error series:\n%s", out)
	}

	g2, _, _ := newTestGateway(t, nil)
	g2.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(context.Context, types.Call) (provider.CallResult, error) {
		return provider.CallResult{}, errors.New("boom")
	}
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "m2")))
	rec = httptest.NewRecorder()
	g2.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	rec = httptest.NewRecorder()
	g2.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out = rec.Body.String()
	for _, want := range []string{
		`provider_calls_total{provider="rt"} 1`,
		`provider_errors_total{provider="rt"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics missing %q:\n%s", want, out)
		}
	}

	rec = httptest.NewRecorder()
	g2.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /metrics status = %d, want 405", rec.Code)
	}
}

func TestUnsupportedMediaType(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	for _, path := range []string{"/decide", "/dispatch"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "ct")))
		req.Header.Set("Content-Type", "text/plain")
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("%s status = %d, want 415", path, rec.Code)
		}
		assertErrorBody(t, rec)
	}

	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "ct-json")))
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("json charset status = %d, want 200 body=%s", rec.Code, rec.Body.String())
	}
}

func TestErrorBodyShape(t *testing.T) {
	provErrGate, _, _ := newTestGateway(t, nil)
	provErrGate.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(context.Context, types.Call) (provider.CallResult, error) {
		return provider.CallResult{}, errors.New("provider down")
	}
	smallGate, _, _ := newTestGateway(t, func(c *Config) { c.MaxBodyBytes = 32 })
	noProvGate, _, _ := newTestGateway(t, func(c *Config) { c.Providers = nil })

	cases := []struct {
		name   string
		gate   *Gateway
		method string
		path   string
		body   string
		ct     string
		want   int
	}{
		{"not found", provErrGate, http.MethodGet, "/does-not-exist", "", "", http.StatusNotFound},
		{"method not allowed", provErrGate, http.MethodGet, "/decide", "", "", http.StatusMethodNotAllowed},
		{"invalid json", provErrGate, http.MethodPost, "/decide", `{"task":`, "application/json", http.StatusBadRequest},
		{"missing key", provErrGate, http.MethodPost, "/decide", `{}`, "application/json", http.StatusBadRequest},
		{"unsupported media type", provErrGate, http.MethodPost, "/decide", `{}`, "text/plain", http.StatusUnsupportedMediaType},
		{"too large", smallGate, http.MethodPost, "/decide", decideBody(epoch.Add(time.Second), false, "big"), "application/json", http.StatusRequestEntityTooLarge},
		{"no provider", noProvGate, http.MethodPost, "/decide", decideBody(epoch.Add(2*time.Second), false, "np"), "application/json", http.StatusBadGateway},
		{"provider error", provErrGate, http.MethodPost, "/decide", decideBody(epoch.Add(2*time.Second), false, "pe"), "application/json", http.StatusBadGateway},
		{"dispatch provider error", provErrGate, http.MethodPost, "/dispatch", `{"call":{"TaskID":"t","Step":1,"IdempotencyKey":"d"}}`, "application/json", http.StatusBadGateway},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.ct != "" {
				req.Header.Set("Content-Type", tc.ct)
			}
			rec := httptest.NewRecorder()
			tc.gate.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d body=%s", rec.Code, tc.want, rec.Body.String())
			}
			assertErrorBody(t, rec)
		})
	}
}

func assertErrorBody(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("content-type = %q, want application/json", ct)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("error body is not JSON: %v body=%q", err, rec.Body.String())
	}
	msg, ok := body["error"].(string)
	if !ok || msg == "" {
		t.Fatalf("error body missing non-empty \"error\": %v", body)
	}
}

func TestServeShutsDownGracefully(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	started := make(chan struct{})
	release := make(chan struct{})
	g.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(_ context.Context, call types.Call) (provider.CallResult, error) {
		close(started)
		<-release
		return provider.CallResult{ProviderID: "rt", IdempotencyKey: call.IdempotencyKey, Cost: 0.05}, nil
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- g.Serve(ctx, ln) }()

	type result struct {
		status int
		body   string
		err    error
	}
	done := make(chan result, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://"+ln.Addr().String()+"/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "grace")))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- result{err: err}
			return
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		done <- result{status: resp.StatusCode, body: string(b)}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request never reached the provider")
	}
	cancel()
	time.Sleep(20 * time.Millisecond)
	close(release)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("in-flight request failed: %v", r.err)
		}
		if r.status != http.StatusOK {
			t.Fatalf("in-flight status = %d body=%s", r.status, r.body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight request did not complete during shutdown")
	}
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("Serve = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not return after graceful shutdown")
	}
	if conn, err := net.DialTimeout("tcp", ln.Addr().String(), 100*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("listener still accepting connections after shutdown")
	}
}

func TestServeShutdownTimeout(t *testing.T) {
	g, _, _ := newTestGateway(t, func(c *Config) { c.ShutdownTimeout = 50 * time.Millisecond })
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	g.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(_ context.Context, call types.Call) (provider.CallResult, error) {
		close(started)
		<-release
		return provider.CallResult{ProviderID: "rt", IdempotencyKey: call.IdempotencyKey}, nil
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- g.Serve(ctx, ln) }()
	go func() {
		req, _ := http.NewRequest(http.MethodPost, "http://"+ln.Addr().String()+"/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "stuck")))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("request never reached the provider")
	}
	cancel()
	select {
	case err := <-serveErr:
		if err == nil {
			t.Fatal("Serve = nil, want shutdown timeout error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not enforce the shutdown timeout")
	}
}

func TestMetricsConcurrent(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				key := fmt.Sprintf("c-%d-%d", i, j)
				req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, key)))
				req.Header.Set("Idempotency-Key", key)
				rec := httptest.NewRecorder()
				g.Handler().ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Errorf("status = %d", rec.Code)
				}
			}
		}(i)
	}
	wg.Wait()
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), `decisions_total{mode="realtime"} 40`) {
		t.Fatalf("metrics:\n%s", rec.Body.String())
	}
}
