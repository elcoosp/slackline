// Package httpx provides the shared HTTP machinery for real LLM provider
// adapters: typed error taxonomy, retry with jittered exponential backoff,
// a per-provider circuit breaker and provider timing through the injected
// clock. API keys are never included in errors or logs.
package httpx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/metrics"
)

// Typed error taxonomy. Callers use errors.Is; no string matching.
var (
	ErrCircuitOpen    = errors.New("provider: circuit open")
	ErrRateLimited    = errors.New("provider: rate limited")
	ErrTokenExpired   = errors.New("provider: token expired or invalid")
	ErrInvalidRequest = errors.New("provider: invalid request")
	ErrUpstream       = errors.New("provider: upstream failure")
	ErrTimeout        = errors.New("provider: timeout")
)

// Error is a structured provider error. It deliberately carries no request
// headers or credentials.
type Error struct {
	Provider   string
	Op         string
	StatusCode int
	RequestID  string
	RetryAfter time.Duration
	Message    string
	Cause      error
}

// Error implements error without echoing credentials.
func (e *Error) Error() string {
	msg := fmt.Sprintf("%s %s", e.Provider, e.Op)
	if e.StatusCode != 0 {
		msg += fmt.Sprintf(": status %d", e.StatusCode)
	}
	if e.Message != "" {
		msg += ": " + e.Message
	}
	if e.Cause != nil {
		msg += ": " + e.Cause.Error()
	}
	return msg
}

// Unwrap exposes the sentinel for errors.Is.
func (e *Error) Unwrap() error { return e.Cause }

// Classify maps an HTTP status to the sentinel taxonomy.
func Classify(status int) error {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return ErrTokenExpired
	case status == http.StatusTooManyRequests:
		return ErrRateLimited
	case status >= 400 && status < 500:
		return ErrInvalidRequest
	case status >= 500:
		return ErrUpstream
	default:
		return nil
	}
}

// Retryable reports whether a sentinel is worth retrying.
func Retryable(err error) bool {
	return errors.Is(err, ErrRateLimited) || errors.Is(err, ErrUpstream) || errors.Is(err, ErrTimeout)
}

// PriceTable converts token counts to USD.
type PriceTable struct {
	InputPer1M  float64
	OutputPer1M float64
}

// Cost returns the USD cost of a call with the given token usage.
func (p PriceTable) Cost(inputTokens, outputTokens int) float64 {
	return float64(inputTokens)*p.InputPer1M/1e6 + float64(outputTokens)*p.OutputPer1M/1e6
}

// EstimateTokens is a conservative heuristic used only when a provider omits
// usage data: roughly four bytes per token.
func EstimateTokens(text string) int {
	if text == "" {
		return 0
	}
	n := (len(text) + 3) / 4
	if n < 1 {
		n = 1
	}
	return n
}

// BreakerConfig configures a circuit breaker.
type BreakerConfig struct {
	// Threshold is the number of consecutive failures that opens the circuit.
	Threshold int
	// OpenFor is the initial open duration; it doubles per re-open up to MaxOpenFor.
	OpenFor time.Duration
	// MaxOpenFor bounds the open duration.
	MaxOpenFor time.Duration
}

// Breaker is a three-state circuit breaker (closed, open, half-open).
type Breaker struct {
	name string
	cfg  BreakerConfig

	mu          sync.Mutex
	state       string
	failures    int
	openUntil   time.Time
	currentOpen time.Duration
	probing     bool
}

// NewBreaker creates a closed breaker.
func NewBreaker(name string, cfg BreakerConfig) *Breaker {
	if cfg.Threshold <= 0 {
		cfg.Threshold = 3
	}
	if cfg.OpenFor <= 0 {
		cfg.OpenFor = time.Second
	}
	if cfg.MaxOpenFor <= 0 {
		cfg.MaxOpenFor = 30 * time.Second
	}
	if cfg.OpenFor > cfg.MaxOpenFor {
		cfg.OpenFor = cfg.MaxOpenFor
	}
	return &Breaker{name: name, cfg: cfg, state: "closed"}
}

// Allow reports whether a request may proceed at time now.
func (b *Breaker) Allow(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case "closed":
		return true
	case "open":
		if now.Before(b.openUntil) {
			return false
		}
		b.state = "half-open"
		b.probing = true
		return true
	default: // half-open
		if b.probing {
			return false
		}
		b.probing = true
		return true
	}
}

// RecordSuccess closes the circuit.
func (b *Breaker) RecordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = "closed"
	b.failures = 0
	b.currentOpen = 0
	b.probing = false
	b.openUntil = time.Time{}
}

// RecordFailure counts a failure and opens the circuit when the threshold is hit.
func (b *Breaker) RecordFailure(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.probing = false
	if b.state == "half-open" || b.state == "open" {
		b.openLocked(now)
		return
	}
	b.failures++
	if b.failures >= b.cfg.Threshold {
		b.openLocked(now)
	}
}

func (b *Breaker) openLocked(now time.Time) {
	b.state = "open"
	if b.currentOpen == 0 {
		b.currentOpen = b.cfg.OpenFor
	} else {
		b.currentOpen *= 2
		if b.currentOpen > b.cfg.MaxOpenFor {
			b.currentOpen = b.cfg.MaxOpenFor
		}
	}
	b.openUntil = now.Add(b.currentOpen)
}

// State returns "closed", "open" or "half-open" at time now.
func (b *Breaker) State(now time.Time) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == "open" && !now.Before(b.openUntil) {
		return "half-open"
	}
	return b.state
}

// RetryPolicy configures retry behaviour.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Seed        int64
}

func (r RetryPolicy) defaults() RetryPolicy {
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = 3
	}
	if r.BaseDelay <= 0 {
		r.BaseDelay = 100 * time.Millisecond
	}
	if r.MaxDelay <= 0 {
		r.MaxDelay = 2 * time.Second
	}
	if r.Seed == 0 {
		r.Seed = 1
	}
	return r
}

// Client executes provider HTTP calls with retries and a circuit breaker.
type Client struct {
	HTTP            *http.Client
	Timeout         time.Duration
	Retry           RetryPolicy
	Breaker         *Breaker
	Clock           clock.Clock
	Metrics         *metrics.Registry
	RateLimitParser RateLimitParser

	rng    *rand.Rand
	rlMu   sync.Mutex
	limits map[string]RateLimit
}

// RateLimit is the provider rate-limit state parsed from response headers.
type RateLimit struct {
	HasLimit     bool
	Limit        int
	HasRemaining bool
	Remaining    int
	HasReset     bool
	Reset        time.Time
}

// RateLimitParser extracts a provider's rate-limit headers.
type RateLimitParser func(h http.Header, now time.Time) RateLimit

// ClientConfig configures a Client.
type ClientConfig struct {
	HTTPClient      *http.Client
	Timeout         time.Duration
	Retry           RetryPolicy
	Breaker         *Breaker
	Clock           clock.Clock
	Metrics         *metrics.Registry
	RateLimitParser RateLimitParser
}

// NewClient builds a Client with defaults.
func NewClient(cfg ClientConfig) *Client {
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{}
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	cfg.Retry = cfg.Retry.defaults()
	if cfg.Clock == nil {
		cfg.Clock = clock.NewReal()
	}
	return &Client{
		HTTP:            cfg.HTTPClient,
		Timeout:         cfg.Timeout,
		Retry:           cfg.Retry,
		Breaker:         cfg.Breaker,
		Clock:           cfg.Clock,
		Metrics:         cfg.Metrics,
		RateLimitParser: cfg.RateLimitParser,
		rng:             rand.New(rand.NewSource(cfg.Retry.Seed)),
		limits:          make(map[string]RateLimit),
	}
}

// ErrorParser extracts a safe provider error message from an error response body.
type ErrorParser func(status int, body []byte) (message string, err error)

// Do executes build until success, a non-retryable error, or the attempt budget
// is spent. consume is called only for 2xx responses and owns resp.Body.
func (c *Client) Do(ctx context.Context, provider, op string, build func(context.Context) (*http.Request, error), parseErr ErrorParser, consume func(*http.Response) error) error {
	attempts := c.Retry.MaxAttempts
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return &Error{Provider: provider, Op: op, Cause: ErrTimeout, Message: err.Error()}
		}
		now := c.Clock.Now()
		if c.Breaker != nil && !c.Breaker.Allow(now) {
			c.recordBreakerState(provider)
			return &Error{Provider: provider, Op: op, Cause: ErrCircuitOpen}
		}
		c.recordBreakerState(provider)
		if err := c.waitForLimit(ctx, provider); err != nil {
			return err
		}
		req, err := build(ctx)
		if err != nil {
			return &Error{Provider: provider, Op: op, Cause: ErrInvalidRequest, Message: err.Error()}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, c.Timeout)
		req = req.WithContext(attemptCtx)
		if c.Metrics != nil {
			c.Metrics.CounterVec("provider_calls_total", "provider HTTP calls").Inc(provider)
		}
		resp, err := c.HTTP.Do(req)
		if err != nil {
			cancel()
			sentinel := ErrUpstream
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(attemptCtx.Err(), context.DeadlineExceeded) {
				sentinel = ErrTimeout
			}
			lastErr = &Error{Provider: provider, Op: op, Cause: sentinel, Message: "transport error"}
			if c.Metrics != nil {
				c.Metrics.CounterVec("provider_errors_total", "provider HTTP errors").Inc(provider)
			}
			if attempt+1 < attempts && c.sleepBackoff(ctx, attempt, 0) {
				continue
			}
			if c.Breaker != nil {
				c.Breaker.RecordFailure(c.Clock.Now())
				c.recordBreakerState(provider)
			}
			return lastErr
		}
		requestID := resp.Header.Get("x-request-id")
		c.observeRateLimit(provider, resp.Header)
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			err := consume(resp)
			closeBody(resp)
			cancel()
			if err != nil {
				lastErr = &Error{Provider: provider, Op: op, RequestID: requestID, Cause: ErrUpstream, Message: "response decode error"}
				if c.Metrics != nil {
					c.Metrics.CounterVec("provider_errors_total", "provider HTTP errors").Inc(provider)
				}
				if c.Breaker != nil {
					c.Breaker.RecordFailure(c.Clock.Now())
				}
				return lastErr
			}
			if c.Breaker != nil {
				c.Breaker.RecordSuccess()
				c.recordBreakerState(provider)
			}
			return nil
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		closeBody(resp)
		cancel()
		msg := ""
		if parseErr != nil {
			msg, _ = parseErr(resp.StatusCode, body)
		}
		retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
		perr := &Error{
			Provider: provider, Op: op, StatusCode: resp.StatusCode,
			RequestID: requestID, RetryAfter: retryAfter, Message: msg, Cause: Classify(resp.StatusCode),
		}
		lastErr = perr
		if c.Metrics != nil {
			c.Metrics.CounterVec("provider_errors_total", "provider HTTP errors").Inc(provider)
		}
		if !Retryable(perr.Cause) || attempt+1 >= attempts {
			if c.Breaker != nil {
				c.Breaker.RecordFailure(c.Clock.Now())
				c.recordBreakerState(provider)
			}
			return perr
		}
		if retryAfter > c.Retry.MaxDelay {
			if c.Breaker != nil {
				c.Breaker.RecordFailure(c.Clock.Now())
				c.recordBreakerState(provider)
			}
			return perr
		}
		if c.Metrics != nil {
			c.Metrics.CounterVec("provider_retries_total", "provider retries").Inc(provider)
		}
		if !c.sleepBackoff(ctx, attempt, retryAfter) {
			return &Error{Provider: provider, Op: op, Cause: ErrTimeout, Message: "retry cancelled"}
		}
	}
	return lastErr
}

// sleepBackoff waits base*2^attempt plus seeded jitter, or retryAfter when set.
// It returns false if the context is cancelled first.
// observeRateLimit stores the parsed rate-limit state and publishes the gauge.
func (c *Client) observeRateLimit(provider string, h http.Header) {
	if c.RateLimitParser == nil {
		return
	}
	rl := c.RateLimitParser(h, c.Clock.Now())
	if !rl.HasLimit && !rl.HasRemaining && !rl.HasReset {
		return
	}
	c.rlMu.Lock()
	c.limits[provider] = rl
	c.rlMu.Unlock()
	if c.Metrics != nil && rl.HasRemaining {
		c.Metrics.GaugeVec("rate_limit_remaining", "Remaining provider rate-limit tokens, by provider.").
			SetLabels(map[string]string{"provider": provider}, float64(rl.Remaining))
	}
}

// waitForLimit waits proactively when the last observed headers reported zero
// remaining requests and a reset time within the retry budget. A reset further
// out fails fast with ErrRateLimited instead of busy-looping.
func (c *Client) waitForLimit(ctx context.Context, provider string) error {
	c.rlMu.Lock()
	rl := c.limits[provider]
	c.rlMu.Unlock()
	if !rl.HasRemaining || rl.Remaining > 0 || !rl.HasReset {
		return nil
	}
	wait := rl.Reset.Sub(c.Clock.Now())
	if wait <= 0 {
		return nil
	}
	if wait > c.Retry.MaxDelay {
		return &Error{Provider: provider, Op: "rate_limit", Cause: ErrRateLimited, RetryAfter: wait, Message: "proactive backoff: rate limit exhausted"}
	}
	t := c.Clock.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C():
		return nil
	case <-ctx.Done():
		return &Error{Provider: provider, Op: "rate_limit", Cause: ErrTimeout, Message: "cancelled while waiting for rate limit reset"}
	}
}

func closeBody(resp *http.Response) {
	_ = resp.Body.Close() //nolint:gosec // best-effort close after reading the response
}

// recordBreakerState publishes the breaker state gauge (0 closed, 1 half-open, 2 open).
func (c *Client) recordBreakerState(provider string) {
	if c.Metrics == nil || c.Breaker == nil {
		return
	}
	v := 0.0
	switch c.Breaker.State(c.Clock.Now()) {
	case "half-open":
		v = 1
	case "open":
		v = 2
	}
	c.Metrics.GaugeVec("circuit_breaker_state", "Circuit breaker state by provider (0 closed, 1 half-open, 2 open).").
		SetLabels(map[string]string{"provider": provider}, v)
}

func (c *Client) sleepBackoff(ctx context.Context, attempt int, retryAfter time.Duration) bool {
	delay := retryAfter
	if delay <= 0 {
		delay = c.Retry.BaseDelay << attempt
		jitterMax := delay / 2
		if jitterMax > 0 {
			delay += time.Duration(c.rng.Int63n(int64(jitterMax)))
		}
	}
	if delay > c.Retry.MaxDelay {
		delay = c.Retry.MaxDelay
	}
	t := c.Clock.NewTimer(delay)
	defer t.Stop()
	select {
	case <-t.C():
		return true
	case <-ctx.Done():
		return false
	}
}

func parseRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(v, 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	return 0
}
