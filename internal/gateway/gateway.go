// Package gateway is the HTTP entry point. It validates requests, caps bodies,
// makes history-independent policy decisions, journals the intent before any
// provider call, propagates cancellation into providers and answers either
// with one JSON document or an SSE stream.
package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/metrics"
	sotel "github.com/elcoosp/slackline/internal/otel"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
	"go.opentelemetry.io/otel/attribute"
)

// Default limits.
const (
	DefaultMaxBodyBytes      = 1 << 20
	DefaultMaxResponseBytes  = 1 << 20
	DefaultReadHeaderTimeout = 5 * time.Second
	DefaultReadTimeout       = 10 * time.Second
	DefaultWriteTimeout      = 30 * time.Second
	DefaultIdleTimeout       = 60 * time.Second
	DefaultShutdownTimeout   = 10 * time.Second
)

// Config configures a Gateway.
type Config struct {
	Policy            types.Policy
	Providers         map[types.Mode]provider.Provider
	Journal           *journal.Journal
	DecisionLog       *sotel.DecideLog
	Clock             clock.Clock
	Estimates         types.Estimates
	EstimatesFunc     func() types.Estimates
	MaxBodyBytes      int64
	MaxResponseBytes  int64
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ShutdownTimeout   time.Duration
	AllowedOrigins    []string
	AllowedMethods    []string
	AllowedHeaders    []string
	MaxAge            int
	Rate              float64
	Burst             float64
	Metrics           *metrics.Registry
}

// DecisionExplain is the decision part of every response.
type DecisionExplain struct {
	Mode      string        `json:"mode"`
	Reason    string        `json:"reason"`
	RescueAt  string        `json:"rescue_at,omitempty"`
	Remaining time.Duration `json:"remaining,omitempty"`
}

// Gateway serves /healthz, /readyz, /metrics, /decide and /dispatch.
type Gateway struct {
	cfg     Config
	mu      sync.Mutex
	results map[string]cachedResult
	metrics *gatewayMetrics
	limiter *keyRateLimiter
}

type cachedResult struct {
	explain DecisionExplain
	result  provider.CallResult
}

// New validates cfg and returns a Gateway.
func New(cfg Config) (*Gateway, error) {
	if cfg.Policy == nil {
		return nil, errors.New("gateway: nil policy")
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.NewReal()
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = DefaultMaxResponseBytes
	}
	if len(cfg.AllowedMethods) == 0 {
		cfg.AllowedMethods = append([]string(nil), defaultCORSMethods...)
	}
	if len(cfg.AllowedHeaders) == 0 {
		cfg.AllowedHeaders = append([]string(nil), defaultCORSHeaders...)
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = DefaultCORSMaxAge
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.NewRegistry()
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = DefaultReadHeaderTimeout
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = DefaultReadTimeout
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = DefaultIdleTimeout
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	g := &Gateway{
		cfg:     cfg,
		results: make(map[string]cachedResult),
		metrics: newGatewayMetrics(cfg.Metrics),
	}
	if cfg.Rate > 0 {
		g.limiter = newKeyRateLimiter(cfg.Rate, cfg.Burst, cfg.Clock)
	}
	for _, p := range cfg.Providers {
		if p != nil {
			g.metrics.setBreakerState(p.Name(), false)
		}
	}
	return g, nil
}

// Handler returns the HTTP router.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", g.handleHealthz)
	mux.HandleFunc("/readyz", g.handleReadyz)
	mux.HandleFunc("/metrics", g.handleMetrics)
	mux.HandleFunc("/decide", g.HandleDecide)
	mux.HandleFunc("/dispatch", g.HandleDispatch)
	mux.HandleFunc("/", handleNotFound)
	return withRequestID(g.corsMiddleware(g.rateLimitMiddleware(mux)))
}

// Server returns an http.Server with the configured timeouts. The caller sets Addr.
func (g *Gateway) Server() *http.Server {
	return &http.Server{
		Handler:           g.Handler(),
		ReadHeaderTimeout: g.cfg.ReadHeaderTimeout,
		ReadTimeout:       g.cfg.ReadTimeout,
		WriteTimeout:      g.cfg.WriteTimeout,
		IdleTimeout:       g.cfg.IdleTimeout,
	}
}

// Serve serves the gateway on ln until ctx is cancelled, then shuts the server
// down gracefully within the configured ShutdownTimeout. It returns nil after a
// clean shutdown or the first server error.
func (g *Gateway) Serve(ctx context.Context, ln net.Listener) error {
	srv := g.Server()
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), g.cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
		return fmt.Errorf("gateway: shutdown: %w", err)
	}
	if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (g *Gateway) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (g *Gateway) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	checks := make(map[string]string)
	failed := false
	if j := g.cfg.Journal; j != nil {
		if err := j.Sync(); err != nil {
			checks["journal"] = err.Error()
			failed = true
		} else {
			checks["journal"] = "ok"
		}
	}
	providers := make(map[string]provider.Provider)
	for _, p := range g.cfg.Providers {
		if p != nil {
			providers[p.Name()] = p
		}
	}
	for name, p := range providers {
		pinger, ok := p.(provider.Pinger)
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		err := pinger.Ping(ctx)
		cancel()
		key := "provider:" + name
		if err != nil {
			checks[key] = err.Error()
			failed = true
		} else {
			checks[key] = "ok"
		}
	}
	status := "ready"
	code := http.StatusOK
	if failed {
		status = "unavailable"
		code = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"status": status, "checks": checks})
}

func handleNotFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "not found")
}

func withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := sanitizeHeader(r.Header.Get("X-Request-Id"))
		if id == "" {
			id = newRequestID()
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r)
	})
}

var requestFallback atomic.Uint64

func newRequestID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("fallback-%016x", requestFallback.Add(1))
	}
	return hex.EncodeToString(b[:])
}

func (g *Gateway) estimates() types.Estimates {
	if g.cfg.EstimatesFunc != nil {
		return g.cfg.EstimatesFunc()
	}
	return g.cfg.Estimates
}

type decideRequest struct {
	Task types.Task `json:"task"`
	Call types.Call `json:"call"`
}

func decodeBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) bool {
	if r.Body != nil && r.ContentLength != 0 && !isJSONContentType(r.Header.Get("Content-Type")) {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported media type: expected application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		default:
			writeError(w, http.StatusBadRequest, "invalid request body")
		}
		return false
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "request body must contain a single JSON object")
		return false
	}
	return true
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func isJSONContentType(ct string) bool {
	if strings.TrimSpace(ct) == "" {
		return true
	}
	mt, _, err := mime.ParseMediaType(ct)
	if err != nil {
		return false
	}
	return mt == "application/json" || strings.HasSuffix(mt, "+json")
}

func sanitizeHeader(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r >= 0x20 && r < 0x7f && r != '"' && r != '\\' {
			b.WriteRune(r)
		} else {
			b.WriteByte(' ')
		}
		if b.Len() >= 120 {
			break
		}
	}
	return strings.TrimSpace(b.String())
}

func wantsSSE(r *http.Request) bool {
	if r.URL.Query().Get("stream") == "1" || r.URL.Query().Get("stream") == "true" {
		return true
	}
	return strings.Contains(r.Header.Get("Accept"), "text/event-stream")
}

func (g *Gateway) idempotencyKey(r *http.Request, bodyKey string) (string, error) {
	hdr := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	switch {
	case hdr == "" && bodyKey == "":
		return "", errors.New("missing Idempotency-Key header or call.idempotency_key")
	case hdr == "":
		return bodyKey, nil
	case bodyKey == "":
		return hdr, nil
	case hdr != bodyKey:
		return "", errors.New("Idempotency-Key header and call.idempotency_key differ")
	default:
		return hdr, nil
	}
}

// HandleDecide makes a policy decision and runs the provider call.
func (g *Gateway) HandleDecide(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req decideRequest
	if !decodeBody(w, r, g.cfg.MaxBodyBytes, &req) {
		return
	}
	key, err := g.idempotencyKey(r, req.Call.IdempotencyKey)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Call.IdempotencyKey = key

	if cached, ok := g.lookup(key); ok {
		g.metrics.incCacheReplay()
		w.Header().Set("Idempotency-Replayed", "true")
		w.Header().Set("X-Slackline-Mode", cached.explain.Mode)
		writeResultJSON(w, map[string]any{
			"decision": cached.explain,
			"result":   cached.result,
		}, g.cfg.MaxResponseBytes)
		return
	}

	now := g.cfg.Clock.Now()
	decisionStart := now
	dec := g.cfg.Policy.Decide(now, req.Task, req.Call, g.estimates())
	g.metrics.observeDecisionLatency(g.cfg.Clock.Now().Sub(decisionStart).Seconds())
	g.metrics.incDecision(dec.Mode.String())
	explain := DecisionExplain{
		Mode:      dec.Mode.String(),
		Reason:    dec.Reason,
		Remaining: req.Task.Deadline.Sub(now),
	}
	if !dec.RescueAt.IsZero() {
		explain.RescueAt = dec.RescueAt.UTC().Format(time.RFC3339Nano)
	}

	w.Header().Set("X-Slackline-Mode", dec.Mode.String())
	w.Header().Set("X-Slackline-Reason", sanitizeHeader(dec.Reason))

	if dec.Mode == types.Reject {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(explain)
		return
	}

	prov := g.cfg.Providers[dec.Mode]
	if prov == nil {
		writeError(w, http.StatusBadGateway, "no provider for mode "+dec.Mode.String())
		return
	}

	entry := sotel.DecideLogEntry{
		TaskID:         req.Task.ID,
		IdempotencyKey: key,
		Mode:           dec.Mode.String(),
		Reason:         dec.Reason,
		Timestamp:      now.UnixNano(),
		Remaining:      req.Task.Deadline.Sub(now),
		Provider:       prov.Name(),
	}
	if g.cfg.DecisionLog != nil {
		g.cfg.DecisionLog.Add(entry)
	}
	callCtx, span := sotel.StartDecisionSpan(r.Context(), entry)
	defer span.End()

	if g.cfg.Journal != nil {
		if _, err := g.cfg.Journal.AppendSync(journal.Record{
			Type:           journal.TypeIntent,
			At:             now.UnixNano(),
			IdempotencyKey: key,
			ClientID:       req.Call.TaskID,
			TaskID:         req.Task.ID,
			Tenant:         req.Task.Tenant,
			Mode:           dec.Mode.String(),
			Provider:       prov.Name(),
			Reason:         dec.Reason,
		}); err != nil {
			writeError(w, http.StatusServiceUnavailable, "journal unavailable")
			return
		}
	}

	sse := wantsSSE(r)
	var flusher http.Flusher
	if sse {
		flusher, _ = w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_ = writeSSE(w, flusher, "decision", explain)
	}

	g.metrics.incProviderCall(prov.Name())
	var res provider.CallResult
	if streamer, ok := prov.(provider.StreamingProvider); ok && sse {
		res, err = streamer.CallStream(callCtx, req.Call, func(text string) error {
			return writeSSE(w, flusher, "delta", map[string]string{"delta": text})
		})
	} else {
		res, err = prov.Call(callCtx, req.Call)
	}
	if err != nil {
		g.metrics.incProviderError(prov.Name())
		g.metrics.setBreakerState(prov.Name(), true)
		if g.cfg.Journal != nil {
			_, _ = g.cfg.Journal.Append(journal.Record{
				Type:           journal.TypeResult,
				At:             g.cfg.Clock.Now().UnixNano(),
				IdempotencyKey: key,
				Provider:       prov.Name(),
				Reason:         "error: " + err.Error(),
				Payload:        map[string]any{"error": err.Error()},
			})
		}
		if sse {
			_ = writeSSE(w, flusher, "error", map[string]string{"error": err.Error()})
			return
		}
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	g.metrics.setBreakerState(prov.Name(), false)

	if g.cfg.Journal != nil {
		_, _ = g.cfg.Journal.Append(journal.Record{
			Type:           journal.TypeResult,
			At:             g.cfg.Clock.Now().UnixNano(),
			IdempotencyKey: key,
			ClientID:       req.Call.TaskID,
			TaskID:         req.Task.ID,
			Tenant:         req.Task.Tenant,
			Mode:           dec.Mode.String(),
			Provider:       res.ProviderID,
			Reason:         dec.Reason,
			Cost:           res.Cost,
			Latency:        int64(res.Latency),
		})
	}
	span.SetAttributes(attribute.Float64("slackline.cost", res.Cost), attribute.String("slackline.provider", res.ProviderID))
	g.store(key, cachedResult{explain: explain, result: res})

	if sse {
		_ = writeSSE(w, flusher, "result", res)
		return
	}
	writeResultJSON(w, map[string]any{
		"decision": explain,
		"result":   res,
	}, g.cfg.MaxResponseBytes)
}

// HandleDispatch bypasses policy and calls the provider directly.
func (g *Gateway) HandleDispatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		Call types.Call `json:"call"`
	}
	if !decodeBody(w, r, g.cfg.MaxBodyBytes, &req) {
		return
	}
	key, err := g.idempotencyKey(r, req.Call.IdempotencyKey)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Call.IdempotencyKey = key
	var prov provider.Provider
	for _, m := range []types.Mode{types.Realtime, types.Batch} {
		if p := g.cfg.Providers[m]; p != nil {
			prov = p
			break
		}
	}
	if prov == nil {
		writeError(w, http.StatusBadGateway, "no provider configured")
		return
	}
	if g.cfg.Journal != nil {
		if _, err := g.cfg.Journal.AppendSync(journal.Record{
			Type:           journal.TypeIntent,
			At:             g.cfg.Clock.Now().UnixNano(),
			IdempotencyKey: key,
			TaskID:         req.Call.TaskID,
			Provider:       prov.Name(),
			Mode:           prov.Mode().String(),
		}); err != nil {
			writeError(w, http.StatusServiceUnavailable, "journal unavailable")
			return
		}
	}
	g.metrics.incProviderCall(prov.Name())
	res, err := prov.Call(r.Context(), req.Call)
	if err != nil {
		g.metrics.incProviderError(prov.Name())
		g.metrics.setBreakerState(prov.Name(), true)
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	g.metrics.setBreakerState(prov.Name(), false)
	if g.cfg.Journal != nil {
		_, _ = g.cfg.Journal.Append(journal.Record{
			Type:           journal.TypeResult,
			At:             g.cfg.Clock.Now().UnixNano(),
			IdempotencyKey: key,
			Provider:       res.ProviderID,
			Cost:           res.Cost,
			Latency:        int64(res.Latency),
		})
	}
	writeResultJSON(w, map[string]provider.CallResult{"result": res}, g.cfg.MaxResponseBytes)
}

func (g *Gateway) lookup(key string) (cachedResult, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	c, ok := g.results[key]
	return c, ok
}

func (g *Gateway) store(key string, c cachedResult) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.results[key]; !exists {
		g.results[key] = c
	}
}

func writeResultJSON(w http.ResponseWriter, payload any, maxBytes int64) {
	b, err := json.Marshal(payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to encode response")
		return
	}
	if maxBytes > 0 && int64(len(b)) > maxBytes {
		writeError(w, http.StatusBadGateway, "response body exceeds configured limit")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(append(b, '\n'))
}

func writeSSE(w http.ResponseWriter, f http.Flusher, event string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b); err != nil {
		return err
	}
	if f != nil {
		f.Flush()
	}
	return nil
}
