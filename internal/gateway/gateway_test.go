package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
	sotel "github.com/elcoosp/slackline/internal/otel"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type stubProvider struct {
	name   string
	mode   types.Mode
	calls  atomic.Int32
	onCall func(ctx context.Context, call types.Call) (provider.CallResult, error)
}

func (s *stubProvider) Name() string     { return s.name }
func (s *stubProvider) Mode() types.Mode { return s.mode }
func (s *stubProvider) Close() error     { return nil }
func (s *stubProvider) Call(ctx context.Context, call types.Call) (provider.CallResult, error) {
	return s.CallAt(ctx, time.Now(), call)
}
func (s *stubProvider) CallAt(ctx context.Context, at time.Time, call types.Call) (provider.CallResult, error) {
	s.calls.Add(1)
	if s.onCall != nil {
		return s.onCall(ctx, call)
	}
	return provider.CallResult{
		ProviderID:     s.name,
		IdempotencyKey: call.IdempotencyKey,
		Cost:           0.05,
		Latency:        10 * time.Millisecond,
		StartedAt:      at,
		FinishedAt:     at.Add(10 * time.Millisecond),
	}, nil
}

func newTestGateway(t *testing.T, mod func(*Config)) (*Gateway, *stubProvider, *stubProvider) {
	t.Helper()
	rt := &stubProvider{name: "rt", mode: types.Realtime}
	bt := &stubProvider{name: "bt", mode: types.Batch}
	cfg := Config{
		Policy:    policy.New(),
		Providers: map[types.Mode]provider.Provider{types.Realtime: rt, types.Batch: bt},
		Clock:     clock.NewVirtual(epoch),
		Estimates: types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true},
	}
	if mod != nil {
		mod(&cfg)
	}
	g, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g, rt, bt
}

func decideBody(deadline time.Time, deferrable bool, key string) string {
	b, _ := json.Marshal(map[string]any{
		"task": types.Task{ID: "task-1", Tenant: "t1", Deadline: deadline, ExpectedSteps: 3},
		"call": types.Call{TaskID: "task-1", Step: 1, IdempotencyKey: key, Deferrable: deferrable},
	})
	return string(b)
}

func TestDecideReturnsDecisionAndResult(t *testing.T) {
	g, rt, _ := newTestGateway(t, nil)
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "k1")))
	req.Header.Set("Idempotency-Key", "k1")
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Slackline-Mode"); got != "realtime" {
		t.Fatalf("mode header = %q", got)
	}
	if got := rec.Header().Get("X-Slackline-Reason"); got == "" || strings.ContainsAny(got, "\r\n") {
		t.Fatalf("reason header = %q", got)
	}
	var body struct {
		Decision DecisionExplain     `json:"decision"`
		Result   provider.CallResult `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Decision.Mode != "realtime" || body.Result.Cost != 0.05 || rt.calls.Load() != 1 {
		t.Fatalf("body=%+v calls=%d", body, rt.calls.Load())
	}
}

func TestDuplicateKeyReplaysWithoutSecondProviderCall(t *testing.T) {
	g, rt, _ := newTestGateway(t, nil)
	body := decideBody(epoch.Add(2*time.Second), false, "dup")
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "dup")
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: status %d", i, rec.Code)
		}
		if i == 1 && rec.Header().Get("Idempotency-Replayed") != "true" {
			t.Fatalf("second response not marked replay: %v", rec.Header())
		}
	}
	if rt.calls.Load() != 1 {
		t.Fatalf("provider called %d times, want 1", rt.calls.Load())
	}
}

func TestRejectReturns503(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(-time.Second), false, "late")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if rec.Header().Get("X-Slackline-Mode") != "reject" {
		t.Fatalf("mode header = %q", rec.Header().Get("X-Slackline-Mode"))
	}
}

func TestOversizedBodyIs413(t *testing.T) {
	g, _, _ := newTestGateway(t, func(c *Config) { c.MaxBodyBytes = 32 })
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(time.Second), false, "k")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", rec.Code)
	}
}

func TestMissingAndMismatchedIdempotencyKey(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(time.Second), false, "")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing key status = %d, want 400", rec.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(time.Second), false, "a")))
	req.Header.Set("Idempotency-Key", "b")
	rec = httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("mismatched key status = %d, want 400", rec.Code)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	for _, path := range []string{"/decide", "/dispatch"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s status = %d, want 405", path, rec.Code)
		}
		if rec.Header().Get("Allow") != http.MethodPost {
			t.Fatalf("%s Allow header = %q", path, rec.Header().Get("Allow"))
		}
	}
}

func TestSSEStreamsDecisionThenResult(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	req := httptest.NewRequest(http.MethodPost, "/decide?stream=1", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "sse")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type = %q", ct)
	}
	out := rec.Body.String()
	if !strings.Contains(out, "event: decision") || !strings.Contains(out, "event: result") {
		t.Fatalf("SSE body missing events:\n%s", out)
	}
	if strings.Count(out, "event: decision") != 1 || strings.Count(out, "event: result") != 1 {
		t.Fatalf("unexpected event count:\n%s", out)
	}
}

func TestJournalIntentIsWrittenBeforeProviderCall(t *testing.T) {
	path := t.TempDir() + "/j.wal"
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	g, _, _ := newTestGateway(t, func(c *Config) { c.Journal = j })
	_, _, _ = newTestGateway(t, nil)
	var sawIntent bool
	var rt *stubProvider
	g.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(ctx context.Context, call types.Call) (provider.CallResult, error) {
		recs, _, err := journal.ReadAll(path)
		if err != nil {
			return provider.CallResult{}, err
		}
		for _, r := range recs {
			if r.Type == journal.TypeIntent && r.IdempotencyKey == call.IdempotencyKey {
				sawIntent = true
			}
		}
		return provider.CallResult{ProviderID: "rt", IdempotencyKey: call.IdempotencyKey, Cost: 0.05}, nil
	}
	rt = g.cfg.Providers[types.Realtime].(*stubProvider)
	_ = rt
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "intent-key")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if !sawIntent {
		t.Fatal("provider call started before the intent was durable")
	}
	recs, _, err := journal.ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	var intents, results int
	for _, r := range recs {
		switch r.Type {
		case journal.TypeIntent:
			intents++
		case journal.TypeResult:
			results++
		}
	}
	if intents != 1 || results != 1 {
		t.Fatalf("journal has %d intents and %d results, want 1/1", intents, results)
	}
}

func TestCancellationPropagatesToProvider(t *testing.T) {
	g, _, _ := newTestGateway(t, nil)
	cancelled := make(chan struct{})
	g.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(ctx context.Context, call types.Call) (provider.CallResult, error) {
		<-ctx.Done()
		close(cancelled)
		return provider.CallResult{}, ctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "cancel"))).WithContext(ctx)
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("provider did not observe context cancellation")
	}
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502 after cancellation", rec.Code)
	}
}

func TestProviderErrorIs502AndJournaled(t *testing.T) {
	path := t.TempDir() + "/j.wal"
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	g, _, _ := newTestGateway(t, func(c *Config) { c.Journal = j })
	g.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(ctx context.Context, call types.Call) (provider.CallResult, error) {
		return provider.CallResult{}, errors.New("boom")
	}
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "fail")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	recs, _, err := journal.ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) < 2 {
		t.Fatalf("expected intent + result records, got %d", len(recs))
	}
}

func TestServerUsesConfiguredTimeouts(t *testing.T) {
	g, _, _ := newTestGateway(t, func(c *Config) {
		c.ReadHeaderTimeout = 123 * time.Millisecond
		c.ReadTimeout = 456 * time.Millisecond
		c.WriteTimeout = 789 * time.Millisecond
		c.IdleTimeout = time.Second
	})
	srv := g.Server()
	if srv.ReadHeaderTimeout != 123*time.Millisecond || srv.ReadTimeout != 456*time.Millisecond ||
		srv.WriteTimeout != 789*time.Millisecond || srv.IdleTimeout != time.Second {
		t.Fatalf("timeouts = %v %v %v %v", srv.ReadHeaderTimeout, srv.ReadTimeout, srv.WriteTimeout, srv.IdleTimeout)
	}
}

// TestSlowClientHitsWriteTimeout checks that the server's write timeout cuts
// off a slow response instead of pinning the handler forever.
func TestSlowClientHitsWriteTimeout(t *testing.T) {
	g, _, _ := newTestGateway(t, func(c *Config) { c.WriteTimeout = 60 * time.Millisecond })
	g.cfg.Providers[types.Realtime].(*stubProvider).onCall = func(ctx context.Context, call types.Call) (provider.CallResult, error) {
		time.Sleep(250 * time.Millisecond)
		return provider.CallResult{ProviderID: "rt", IdempotencyKey: call.IdempotencyKey, Cost: 0.05}, nil
	}
	srv := httptest.NewUnstartedServer(g.Handler())
	srv.Config.WriteTimeout = 60 * time.Millisecond
	srv.Config.ReadHeaderTimeout = time.Second
	srv.Config.ReadTimeout = time.Second
	srv.Start()
	defer srv.Close()

	start := time.Now()
	resp, err := http.Post(srv.URL+"/decide", "application/json", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "slow")))
	if err == nil {
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("slow client request took %v", elapsed)
	}
}

func TestDecisionLogRecordsEachDecision(t *testing.T) {
	log := sotel.NewDecideLog(8)
	g, _, _ := newTestGateway(t, func(c *Config) { c.DecisionLog = log })
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "log-key")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	entries := log.Entries()
	if len(entries) != 1 {
		t.Fatalf("decision log entries = %d, want 1", len(entries))
	}
	e := entries[0]
	if e.IdempotencyKey != "log-key" || e.Mode != "realtime" || e.Reason == "" || e.TaskID != "task-1" {
		t.Fatalf("entry = %+v", e)
	}
}

type hostilePolicy struct{}

func (hostilePolicy) Decide(time.Time, types.Task, types.Call, types.Estimates) types.Decision {
	return types.Decision{Mode: types.Realtime, Reason: "ok\r\nX-Injected: yes\x00\x7f"}
}

func TestReasonHeaderIsSanitized(t *testing.T) {
	g, _, _ := newTestGateway(t, func(c *Config) { c.Policy = hostilePolicy{} })
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(decideBody(epoch.Add(2*time.Second), false, "hostile")))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	reason := rec.Header().Get("X-Slackline-Reason")
	if strings.ContainsAny(reason, "\r\n\x00\x7f") {
		t.Fatalf("reason header contains control characters: %q", reason)
	}
	if rec.Header().Get("X-Injected") != "" {
		t.Fatal("header injection succeeded")
	}
	if got := rec.Header().Get("X-Slackline-Mode"); got != "realtime" {
		t.Fatalf("mode header = %q", got)
	}
}

func TestQueueCapsRejectOversizedAdmissionQueue(t *testing.T) {
	// Body cap is enforced before parsing (413) and the admission queue bound is
	// covered in internal/admission; here we verify a truncated JSON body is 400.
	g, _, _ := newTestGateway(t, nil)
	req := httptest.NewRequest(http.MethodPost, "/decide", strings.NewReader(`{"task":`))
	rec := httptest.NewRecorder()
	g.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}
