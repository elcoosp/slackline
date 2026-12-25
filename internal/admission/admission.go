// Package admission controls per-tenant call admission with virtual-clock
// token buckets and a bounded priority queue. Interactive calls always
// outrank deferrable ones (invariant I4); deferrable work is delayed in the
// queue instead of consuming interactive headroom.
package admission

import (
	"container/heap"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
)

// Defaults.
const (
	DefaultMaxTenants = 256
	DefaultMaxQueue   = 1024
	DefaultRate       = 10
	DefaultBurst      = 10
)

// quotaWindow is the fixed window length used by TenantConfig.QuotaPerMinute.
const quotaWindow = int64(time.Minute)

// TenantConfig configures one tenant's bucket.
type TenantConfig struct {
	// Rate is tokens per second. Zero or negative disables the rate limit.
	Rate float64
	// Burst is the bucket capacity; zero means DefaultBurst when Rate > 0.
	Burst float64
	// QuotaPerMinute caps admitted calls per fixed one-minute window. Zero
	// disables the quota. Calls over the quota are shed immediately.
	QuotaPerMinute int
}

// Config configures the admission controller.
type Config struct {
	Tenants    map[string]TenantConfig
	Default    TenantConfig
	MaxTenants int
	MaxQueue   int
	Clock      clock.Clock
	Journal    *journal.Journal
}

// Request is one call asking for admission.
type Request struct {
	IdempotencyKey  string
	Tenant          string
	TaskID          string
	Deferrable      bool
	LatestSafeStart int64 // unix nanos; zero means no bound
}

// Outcome enumerates admission results.
type Outcome string

// Outcomes.
const (
	Accepted Outcome = "accepted"
	Queued   Outcome = "queued"
	Deferred Outcome = "deferred"
	Shed     Outcome = "shed"
	Expired  Outcome = "expired"
)

// Result reports what happened to a submission.
type Result struct {
	Outcome Outcome
	Reason  string
	Depth   int
}

// Grant is a queued request released to a token.
type Grant struct {
	Request Request
	At      int64
}

type entry struct {
	req      Request
	seq      uint64
	index    int
	class    int // 0 interactive, 1 deferrable
	deadline int64
}

// requestHeap orders interactive entries before deferrable entries, then by
// latest-safe-start, then by arrival order.
type requestHeap []*entry

func (h requestHeap) Len() int { return len(h) }
func (h requestHeap) Less(i, j int) bool {
	if h[i].class != h[j].class {
		return h[i].class < h[j].class
	}
	di, dj := h[i].deadline, h[j].deadline
	if di == 0 {
		di = 1<<62 - 1
	}
	if dj == 0 {
		dj = 1<<62 - 1
	}
	if di != dj {
		return di < dj
	}
	return h[i].seq < h[j].seq
}
func (h requestHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *requestHeap) Push(x any) {
	e := x.(*entry)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *requestHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}

type bucket struct {
	rate   float64
	burst  float64
	tokens float64
	last   int64

	quota       int
	windowStart int64
	windowCount int
}

func newBucket(cfg TenantConfig, now int64) *bucket {
	rate := cfg.Rate
	burst := cfg.Burst
	if rate > 0 && burst <= 0 {
		burst = DefaultBurst
	}
	return &bucket{
		rate:        rate,
		burst:       burst,
		tokens:      burst,
		last:        now,
		quota:       cfg.QuotaPerMinute,
		windowStart: now,
	}
}

func (b *bucket) allow(now int64) bool {
	if b.rate <= 0 {
		return true
	}
	if now > b.last {
		b.tokens += float64(now-b.last) / 1e9 * b.rate
		if b.tokens > b.burst {
			b.tokens = b.burst
		}
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// quotaAvailable reports whether the tenant still has quota in the current
// minute window, resetting the window when it has elapsed.
func (b *bucket) quotaAvailable(now int64) bool {
	if b.quota <= 0 {
		return true
	}
	if now-b.windowStart >= quotaWindow || now < b.windowStart {
		b.windowStart = now
		b.windowCount = 0
	}
	return b.windowCount < b.quota
}

// consumeQuota records one admitted call in the current window.
func (b *bucket) consumeQuota() { b.windowCount++ }

// Admission is the admission controller. It is safe for concurrent use.
type Admission struct {
	mu       sync.Mutex
	cfg      Config
	buckets  map[string]*bucket
	queue    requestHeap
	seq      uint64
	coalesce map[string]bool
}

// New validates cfg and returns an Admission controller.
func New(cfg Config) (*Admission, error) {
	if cfg.Clock == nil {
		return nil, errors.New("admission: nil clock")
	}
	if cfg.MaxTenants <= 0 {
		cfg.MaxTenants = DefaultMaxTenants
	}
	if cfg.MaxQueue <= 0 {
		cfg.MaxQueue = DefaultMaxQueue
	}
	if cfg.Default.Rate == 0 && cfg.Default.Burst == 0 && cfg.Default.QuotaPerMinute == 0 {
		cfg.Default = TenantConfig{Rate: DefaultRate, Burst: DefaultBurst}
	}
	a := &Admission{
		cfg:      cfg,
		buckets:  make(map[string]*bucket),
		coalesce: make(map[string]bool),
	}
	for tenant, tc := range cfg.Tenants {
		a.buckets[tenant] = newBucket(tc, cfg.Clock.Now().UnixNano())
	}
	return a, nil
}

// SetTenantConfig installs or updates a tenant's bucket and quota at runtime,
// for example after a configuration hot reload. Existing token balance is
// preserved and clamped to the new burst; a rate change restarts refill
// accounting at the current time, and an unlimited tenant that becomes limited
// starts with a full bucket. The change applies to future submissions and to
// queued calls released by Drain.
//
// It returns an error for an empty tenant name, invalid parameters, or when
// creating a new tenant would exceed MaxTenants.
func (a *Admission) SetTenantConfig(tenant string, cfg TenantConfig) error {
	if tenant == "" {
		return errors.New("admission: empty tenant")
	}
	if math.IsNaN(cfg.Rate) || math.IsInf(cfg.Rate, 0) || cfg.Rate < 0 {
		return fmt.Errorf("admission: invalid rate %v", cfg.Rate)
	}
	if math.IsNaN(cfg.Burst) || math.IsInf(cfg.Burst, 0) || cfg.Burst < 0 {
		return fmt.Errorf("admission: invalid burst %v", cfg.Burst)
	}
	if cfg.QuotaPerMinute < 0 {
		return fmt.Errorf("admission: invalid quota %d", cfg.QuotaPerMinute)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cfg.Tenants == nil {
		a.cfg.Tenants = make(map[string]TenantConfig)
	}
	now := a.cfg.Clock.Now().UnixNano()
	b, ok := a.buckets[tenant]
	if !ok {
		if len(a.buckets) >= a.cfg.MaxTenants {
			return fmt.Errorf("admission: tenant cap reached (%d)", a.cfg.MaxTenants)
		}
		a.cfg.Tenants[tenant] = cfg
		a.buckets[tenant] = newBucket(cfg, now)
		return nil
	}
	a.cfg.Tenants[tenant] = cfg
	rate := cfg.Rate
	burst := cfg.Burst
	if rate > 0 && burst <= 0 {
		burst = DefaultBurst
	}
	wasUnlimited := b.rate <= 0
	if b.rate != rate {
		b.last = now
	}
	b.rate = rate
	b.burst = burst
	switch {
	case rate <= 0:
		b.tokens = burst
	case wasUnlimited:
		b.tokens = burst
	case b.tokens > burst:
		b.tokens = burst
	}
	b.quota = cfg.QuotaPerMinute
	return nil
}

// Submit asks for admission of one call.
func (a *Admission) Submit(req Request) Result {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.cfg.Clock.Now().UnixNano()
	b := a.bucketLocked(req.Tenant, now)
	if b == nil {
		a.recordLocked(journal.TypeAdmission, req, "shed", "tenant cap reached")
		return Result{Outcome: Shed, Reason: "tenant cap reached"}
	}
	if !b.quotaAvailable(now) {
		a.recordLocked(journal.TypeAdmission, req, "shed", "tenant quota exceeded")
		return Result{Outcome: Shed, Reason: "tenant quota exceeded"}
	}
	if b.allow(now) {
		b.consumeQuota()
		a.recordLocked(journal.TypeAdmission, req, "accepted", "token granted")
		return Result{Outcome: Accepted, Reason: "token granted"}
	}
	if req.LatestSafeStart != 0 && now > req.LatestSafeStart {
		a.recordLocked(journal.TypeReject, req, "shed", "latest safe start missed")
		return Result{Outcome: Shed, Reason: "latest safe start missed"}
	}
	if len(a.queue) >= a.cfg.MaxQueue {
		a.recordLocked(journal.TypeAdmission, req, "shed", "queue full")
		return Result{Outcome: Shed, Reason: "queue full"}
	}
	if req.IdempotencyKey != "" && a.coalesce[req.IdempotencyKey] {
		a.recordLocked(journal.TypeDefer, req, "coalesced", "duplicate queued key")
		return Result{Outcome: Deferred, Reason: "coalesced", Depth: len(a.queue)}
	}
	a.seq++
	class := 0
	if req.Deferrable {
		class = 1
	}
	heap.Push(&a.queue, &entry{req: req, seq: a.seq, class: class, deadline: req.LatestSafeStart})
	if req.IdempotencyKey != "" {
		a.coalesce[req.IdempotencyKey] = true
	}
	if req.Deferrable {
		a.recordLocked(journal.TypeDefer, req, "deferred", "no tokens; interactive first")
		return Result{Outcome: Deferred, Reason: "no tokens; interactive first", Depth: len(a.queue)}
	}
	a.recordLocked(journal.TypeAdmission, req, "queued", "no tokens; interactive priority")
	return Result{Outcome: Queued, Reason: "no tokens; interactive priority", Depth: len(a.queue)}
}

// Drain releases up to max queued requests that can consume a token, in
// priority order. Entries past their latest-safe-start are expired.
func (a *Admission) Drain(max int) []Grant {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.cfg.Clock.Now().UnixNano()
	var grants []Grant
	if max <= 0 {
		max = len(a.queue)
	}
	var skipped []*entry
	for len(a.queue) > 0 && len(grants) < max {
		e := heap.Pop(&a.queue).(*entry)
		if e.deadline != 0 && now > e.deadline {
			delete(a.coalesce, e.req.IdempotencyKey)
			a.recordLocked(journal.TypeReject, e.req, "expired", "latest safe start missed while queued")
			continue
		}
		b := a.buckets[e.req.Tenant]
		if b == nil || !b.quotaAvailable(now) || !b.allow(now) {
			skipped = append(skipped, e)
			if e.class == 0 {
				// Never let a deferrable call jump ahead of a waiting
				// interactive call (invariant I4).
				break
			}
			continue
		}
		b.consumeQuota()
		delete(a.coalesce, e.req.IdempotencyKey)
		a.recordLocked(journal.TypeAdmission, e.req, "accepted", "queued call released")
		grants = append(grants, Grant{Request: e.req, At: now})
	}
	for _, e := range skipped {
		a.queue = append(a.queue, e)
		e.index = len(a.queue) - 1
	}
	heap.Init(&a.queue)
	return grants
}

// PendingClasses returns the number of queued interactive and deferrable calls.
func (a *Admission) PendingClasses() (interactive, deferrable int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range a.queue {
		if e.class == 0 {
			interactive++
		} else {
			deferrable++
		}
	}
	return interactive, deferrable
}

// Pending returns how many requests are queued.
func (a *Admission) Pending() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.queue)
}

// TenantCount returns how many tenants have buckets (configured + admitted).
func (a *Admission) TenantCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.buckets)
}

func (a *Admission) bucketLocked(tenant string, now int64) *bucket {
	if b, ok := a.buckets[tenant]; ok {
		return b
	}
	if len(a.buckets) >= a.cfg.MaxTenants {
		return nil
	}
	cfg := a.cfg.Default
	if tc, ok := a.cfg.Tenants[tenant]; ok {
		cfg = tc
	}
	b := newBucket(cfg, now)
	a.buckets[tenant] = b
	return b
}

func (a *Admission) recordLocked(typ journal.RecordType, req Request, outcome, reason string) {
	if a.cfg.Journal == nil {
		return
	}
	_, _ = a.cfg.Journal.Append(journal.Record{
		Type:           typ,
		At:             a.cfg.Clock.Now().UnixNano(),
		IdempotencyKey: req.IdempotencyKey,
		ClientID:       req.TaskID,
		TaskID:         req.TaskID,
		Tenant:         req.Tenant,
		Reason:         outcome + ": " + reason,
		Payload:        map[string]any{"outcome": outcome, "reason": reason},
	})
}
