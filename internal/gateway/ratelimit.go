package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

type apiKeyBucket struct {
	tokens float64
	last   time.Time
}

// keyRateLimiter is a per-API-key token bucket. Keys are hashed before use so
// raw API keys are never retained in memory or exposed through metrics.
type keyRateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	clk     clock.Clock
	buckets map[string]*apiKeyBucket
}

func newKeyRateLimiter(rate, burst float64, clk clock.Clock) *keyRateLimiter {
	if burst <= 0 {
		burst = 1
	}
	return &keyRateLimiter{
		rate:    rate,
		burst:   burst,
		clk:     clk,
		buckets: make(map[string]*apiKeyBucket),
	}
}

func (l *keyRateLimiter) allow(keyHash string) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clk.Now()
	b := l.buckets[keyHash]
	if b == nil {
		b = &apiKeyBucket{tokens: l.burst, last: now}
		l.buckets[keyHash] = b
	}
	if elapsed := now.Sub(b.last); elapsed > 0 {
		if add := elapsed.Seconds() * l.rate; add >= l.burst-b.tokens {
			b.tokens = l.burst
		} else {
			b.tokens += add
		}
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	wait := time.Duration((1 - b.tokens) / l.rate * float64(time.Second))
	if wait < time.Second {
		wait = time.Second
	}
	return false, wait
}

func apiKeyHash(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func extractAPIKey(r *http.Request) string {
	if key := strings.TrimSpace(r.Header.Get("X-API-Key")); key != "" {
		return key
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > len("Bearer ") && strings.EqualFold(auth[:len("Bearer ")], "Bearer ") {
		return strings.TrimSpace(auth[len("Bearer "):])
	}
	return ""
}

func isMaintenancePath(path string) bool {
	switch path {
	case "/healthz", "/readyz", "/metrics":
		return true
	default:
		return false
	}
}

func (g *Gateway) rateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g.limiter == nil || isMaintenancePath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		ok, retry := g.limiter.allow(apiKeyHash(extractAPIKey(r)))
		if !ok {
			g.metrics.incRateLimited()
			secs := int(math.Ceil(retry.Seconds()))
			if secs < 1 {
				secs = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}
