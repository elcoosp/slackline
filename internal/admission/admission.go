package admission

import (
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/types"
)

// TokenBucket is a token bucket rate limiter per tenant.
// It controls the rate at which calls can be accepted from a given tenant.
type TokenBucket struct {
	mu         sync.Mutex
	rate       float64     // tokens per second
	capacity   float64     // maximum tokens stored
	tokens     float64     // current tokens
	lastRefill time.Time   // last time tokens were refilled
	tenantID   string      // tenant identifier
	clock      clock.Clock // injected time source
}

// NewTokenBucket creates a new token bucket for the given tenant with the specified rate and capacity.
func NewTokenBucket(tenantID string, rate float64, capacity float64) *TokenBucket {
	c := clock.NewReal()
	return &TokenBucket{
		tenantID:   tenantID,
		rate:       rate,
		capacity:   capacity,
		tokens:     capacity,
		lastRefill: c.Now(),
		clock:      c,
	}
}

// Allow checks if a token can be taken from the bucket.
// It returns true if the token was successfully taken, false otherwise.
// The method is thread-safe.
func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := tb.clock.Now()
	elapsed := now.Sub(tb.lastRefill).Seconds()

	// Refill tokens based on elapsed time
	if elapsed > 0 {
		tb.tokens = tb.tokens + elapsed*tb.rate
		if tb.tokens > tb.capacity {
			tb.tokens = tb.capacity
		}
		tb.lastRefill = now
	}

	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}
	return false
}

// TenantAdmission controls admission for a specific tenant with priority-based scheduling.
type TenantAdmission struct {
	mu sync.Mutex
	// buckets holds the token buckets per tenant
	buckets map[string]*TokenBucket
	// priorities holds the priority per tenant
	priorities map[string]float64
	// maxQueueSize is the maximum number of pending calls per tenant
	maxQueueSize int
	// pending holds the pending calls per tenant
	pending map[string][]types.Call
}

// NewTenantAdmission creates a new TenantAdmission controller.
func NewTenantAdmission(maxQueueSize int) *TenantAdmission {
	return &TenantAdmission{
		maxQueueSize: maxQueueSize,
		buckets:      make(map[string]*TokenBucket),
		priorities:   make(map[string]float64),
		pending:      make(map[string][]types.Call),
	}
}

// SetTenantConfig sets the rate limit and priority for a tenant.
func (ta *TenantAdmission) SetTenantConfig(tenantID string, rate float64, capacity float64, priority float64) {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	ta.buckets[tenantID] = NewTokenBucket(tenantID, rate, capacity)
	ta.priorities[tenantID] = priority
}

// CheckAdmission checks if a call from the given tenant should be admitted.
// It returns true if the call should be admitted, false if it should be shed.
// It also records a journal entry for the decision.
func (ta *TenantAdmission) CheckAdmission(tenantID string, call types.Call) (bool, string) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	// Ensure tenant has configuration
	if _, ok := ta.buckets[tenantID]; !ok {
		ta.buckets[tenantID] = NewTokenBucket(tenantID, 10, 100) // default: 10 tokens/sec, capacity 100
		ta.priorities[tenantID] = 1.0                            // default priority
	}

	// Check token bucket
	tb := ta.buckets[tenantID]
	if !tb.Allow() {
		// Shed: no tokens available
		_ = recordAdmission(tenantID, call, "shed", "rate limit exceeded")
		return false, "shed"
	}

	// Admit the call
	_ = recordAdmission(tenantID, call, "admit", "accepted")
	return true, "admit"
}

// Priority returns the priority score for a tenant.
// Higher priority tenants are served first.
func (ta *TenantAdmission) Priority(tenantID string) float64 {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	if p, ok := ta.priorities[tenantID]; ok {
		return p
	}
	return 1.0 // default priority
}

// recordAdmission writes a journal record for the admission decision.
func recordAdmission(tenantID string, call types.Call, recordType, reason string) error {
	// In a full implementation, this would write to the journal
	_ = tenantID
	_ = call
	_ = recordType
	_ = reason
	return nil
}
