// Package dispatcher turns policy decisions into provider calls. Batch entries
// wait in a bounded queue until the batch is full, the entry ages out, or its
// rescue deadline arrives; when batch and rescue race, the earlier result is
// delivered and both calls stay charged.
package dispatcher

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// Errors returned by the dispatcher.
var (
	ErrRejected    = errors.New("dispatcher: call rejected by policy")
	ErrCircuitOpen = errors.New("dispatcher: provider circuit open")
	ErrNoProvider  = errors.New("dispatcher: missing provider")
	ErrInvalid     = errors.New("dispatcher: invalid config")
)

// Config configures a Dispatcher.
type Config struct {
	// MaxBatch flushes the queue once this many entries are waiting.
	MaxBatch int
	// MaxAge flushes entries that have waited at least this long.
	MaxAge time.Duration
	// BreakerThreshold is the number of consecutive failures that opens a breaker.
	BreakerThreshold int
	// BreakerBase is the first backoff; it doubles per failure up to BreakerMax.
	BreakerBase time.Duration
	BreakerMax  time.Duration
	// Seed seeds the jitter rng.
	Seed int64
	// Sink, when set, receives every lifecycle event.
	Sink func(Event)
}

// Event is a lifecycle notification (enqueue, dispatch, rescue, breaker, reject).
type Event struct {
	Kind           string
	At             time.Time
	IdempotencyKey string
	Mode           types.Mode
	ProviderID     string
	Reason         string
	Cost           float64
}

// Outcome describes what happened to one call.
type Outcome struct {
	IdempotencyKey string
	Queued         bool
	Rejected       bool
	Delivered      types.Mode
	ProviderID     string
	// Cost is the total charged for this call, including a rescue duplicate.
	Cost float64
	// Rescued is true when a realtime duplicate was issued.
	Rescued     bool
	RescuedCost float64
	Result      provider.CallResult
}

type pending struct {
	call       types.Call
	deadline   time.Time
	rescueAt   time.Time
	enqueuedAt time.Time
}

type breaker struct {
	failures  int
	openUntil time.Time
	backoff   time.Duration
}

// Dispatcher routes decisions to providers.
type Dispatcher struct {
	cfg      Config
	clk      clock.Clock
	realtime provider.Provider
	batch    provider.Provider

	mu       sync.Mutex
	emitMu   sync.Mutex
	rng      *rand.Rand
	queue    []*pending
	breakers map[string]*breaker
	events   []Event
}

// New validates cfg and providers and returns a Dispatcher.
func New(cfg Config, clk clock.Clock, realtime, batch provider.Provider) (*Dispatcher, error) {
	if clk == nil || realtime == nil || batch == nil {
		return nil, ErrInvalid
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 64
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = time.Second
	}
	if cfg.BreakerThreshold <= 0 {
		cfg.BreakerThreshold = 3
	}
	if cfg.BreakerBase <= 0 {
		cfg.BreakerBase = 100 * time.Millisecond
	}
	if cfg.BreakerMax <= 0 {
		cfg.BreakerMax = 30 * time.Second
	}
	if cfg.BreakerBase > cfg.BreakerMax {
		cfg.BreakerBase = cfg.BreakerMax
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = 1
	}
	return &Dispatcher{
		cfg:      cfg,
		clk:      clk,
		realtime: realtime,
		batch:    batch,
		rng:      rand.New(rand.NewSource(seed)),
		breakers: make(map[string]*breaker),
	}, nil
}

// QueueLen returns the number of queued batch entries.
func (d *Dispatcher) QueueLen() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.queue)
}

// Submit handles one policy decision for a call. It returns the outcomes it
// produced: just the call's own outcome, or every outcome dispatched when the
// submission filled the batch. A queued call returns a single Queued outcome.
func (d *Dispatcher) Submit(ctx context.Context, call types.Call, deadline time.Time, dec types.Decision) ([]Outcome, error) {
	d.mu.Lock()
	outs, err := d.submitLocked(ctx, call, deadline, dec)
	events := d.drainEventsLocked()
	d.mu.Unlock()
	d.emitAll(events)
	return outs, err
}

func (d *Dispatcher) submitLocked(ctx context.Context, call types.Call, deadline time.Time, dec types.Decision) ([]Outcome, error) {
	switch dec.Mode {
	case types.Reject:
		d.emitLocked(Event{Kind: "reject", At: d.clk.Now(), IdempotencyKey: call.IdempotencyKey, Mode: dec.Mode, Reason: dec.Reason})
		return []Outcome{{IdempotencyKey: call.IdempotencyKey, Rejected: true}}, ErrRejected
	case types.Realtime:
		at := d.clk.Now()
		res, err := d.callRealtime(ctx, call, at, deadline)
		if err != nil {
			d.emitLocked(Event{Kind: "realtime_failed", At: at, IdempotencyKey: call.IdempotencyKey, Mode: dec.Mode, Reason: err.Error()})
			return []Outcome{{IdempotencyKey: call.IdempotencyKey, Rejected: true}}, err
		}
		d.advanceTo(res.FinishedAt)
		d.emitLocked(Event{Kind: "realtime", At: at, IdempotencyKey: call.IdempotencyKey, Mode: dec.Mode, ProviderID: res.ProviderID, Cost: res.Cost})
		return []Outcome{{
			IdempotencyKey: call.IdempotencyKey,
			Delivered:      types.Realtime,
			ProviderID:     res.ProviderID,
			Cost:           res.Cost,
			Result:         res,
		}}, nil
	case types.Batch:
		now := d.clk.Now()
		d.queue = append(d.queue, &pending{
			call:       call,
			deadline:   deadline,
			rescueAt:   dec.RescueAt,
			enqueuedAt: now,
		})
		d.emitLocked(Event{Kind: "enqueue", At: now, IdempotencyKey: call.IdempotencyKey, Mode: dec.Mode, Reason: dec.Reason})
		if len(d.queue) >= d.cfg.MaxBatch {
			return d.flushLocked(ctx), nil
		}
		return []Outcome{{IdempotencyKey: call.IdempotencyKey, Queued: true}}, nil
	default:
		return []Outcome{{IdempotencyKey: call.IdempotencyKey, Rejected: true}}, ErrRejected
	}
}

// Flush dispatches every queued entry that is ready (batch full, aged out, or
// at its rescue deadline) in FIFO order.
func (d *Dispatcher) Flush(ctx context.Context) []Outcome {
	d.mu.Lock()
	outcomes := d.flushLocked(ctx)
	events := d.drainEventsLocked()
	d.mu.Unlock()
	d.emitAll(events)
	return outcomes
}

func (d *Dispatcher) flushLocked(ctx context.Context) []Outcome {
	var outcomes []Outcome
	full := len(d.queue) >= d.cfg.MaxBatch
	for i := 0; i < len(d.queue); {
		now := d.clk.Now()
		p := d.queue[i]
		ready := full || now.Sub(p.enqueuedAt) >= d.cfg.MaxAge || (!p.rescueAt.IsZero() && !now.Before(p.rescueAt))
		if !ready {
			i++
			continue
		}
		d.queue = append(d.queue[:i], d.queue[i+1:]...)
		outcomes = append(outcomes, d.dispatchBatch(ctx, p))
	}
	return outcomes
}

// FlushAll drains the queue regardless of readiness.
func (d *Dispatcher) FlushAll(ctx context.Context) []Outcome {
	d.mu.Lock()
	outcomes := d.flushAllLocked(ctx)
	events := d.drainEventsLocked()
	d.mu.Unlock()
	d.emitAll(events)
	return outcomes
}

func (d *Dispatcher) flushAllLocked(ctx context.Context) []Outcome {
	var outcomes []Outcome
	for len(d.queue) > 0 {
		p := d.queue[0]
		d.queue[0] = nil
		d.queue = d.queue[1:]
		outcomes = append(outcomes, d.dispatchBatch(ctx, p))
	}
	return outcomes
}

// NextReady returns the earliest time at which Flush will dispatch something
// (an entry's age deadline or rescue time), or the zero time when empty.
func (d *Dispatcher) NextReady() (time.Time, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.queue) == 0 {
		return time.Time{}, false
	}
	if len(d.queue) >= d.cfg.MaxBatch {
		return d.clk.Now(), true
	}
	var earliest time.Time
	for _, p := range d.queue {
		cands := []time.Time{p.enqueuedAt.Add(d.cfg.MaxAge)}
		if !p.rescueAt.IsZero() {
			cands = append(cands, p.rescueAt)
		}
		for _, c := range cands {
			if earliest.IsZero() || c.Before(earliest) {
				earliest = c
			}
		}
	}
	return earliest, true
}

func (d *Dispatcher) dispatchBatch(ctx context.Context, p *pending) Outcome {
	t0 := d.clk.Now()
	out := Outcome{IdempotencyKey: p.call.IdempotencyKey}

	if !d.allow(d.batch.Name(), t0) {
		d.emitLocked(Event{Kind: "breaker_open", At: t0, IdempotencyKey: p.call.IdempotencyKey, ProviderID: d.batch.Name(), Mode: types.Batch})
		res, err := d.callRealtime(ctx, p.call, t0, p.deadline)
		if err != nil {
			out.Rejected = true
			return out
		}
		d.advanceTo(res.FinishedAt)
		out.Delivered = types.Realtime
		out.ProviderID = res.ProviderID
		out.Cost = res.Cost
		out.Result = res
		return out
	}

	bres, berr := d.batch.CallAt(ctx, t0, p.call)
	if berr != nil {
		d.recordFailure(d.batch.Name(), types.Batch, t0, p.deadline)
		d.emitLocked(Event{Kind: "batch_failed", At: t0, IdempotencyKey: p.call.IdempotencyKey, ProviderID: d.batch.Name(), Reason: berr.Error()})
		res, err := d.callRealtime(ctx, p.call, t0, p.deadline)
		if err != nil {
			out.Rejected = true
			return out
		}
		d.advanceTo(res.FinishedAt)
		out.Delivered = types.Realtime
		out.ProviderID = res.ProviderID
		out.Cost = res.Cost
		out.Result = res
		return out
	}
	d.recordSuccess(d.batch.Name())

	out.Delivered = types.Batch
	out.ProviderID = bres.ProviderID
	out.Cost = bres.Cost
	out.Result = bres
	end := bres.FinishedAt

	if !p.rescueAt.IsZero() && bres.FinishedAt.After(p.rescueAt) {
		rescueTime := p.rescueAt
		if rescueTime.Before(t0) {
			rescueTime = t0
		}
		// A rescue that would start at or after the task deadline cannot help
		// and only adds a charge.
		rescueBeforeDeadline := p.deadline.IsZero() || rescueTime.Before(p.deadline)
		if rescueBeforeDeadline && d.allow(d.realtime.Name(), rescueTime) {
			rres, rerr := d.realtime.CallAt(ctx, rescueTime, p.call)
			if rerr != nil {
				d.recordFailure(d.realtime.Name(), types.Realtime, rescueTime, p.deadline)
				d.emitLocked(Event{Kind: "rescue_failed", At: rescueTime, IdempotencyKey: p.call.IdempotencyKey, ProviderID: d.realtime.Name(), Reason: rerr.Error()})
			} else {
				d.recordSuccess(d.realtime.Name())
				out.Rescued = true
				out.RescuedCost = rres.Cost
				out.Cost += rres.Cost
				d.emitLocked(Event{Kind: "rescue", At: rescueTime, IdempotencyKey: p.call.IdempotencyKey, ProviderID: rres.ProviderID, Mode: types.Realtime, Cost: rres.Cost})
				if rres.FinishedAt.Before(bres.FinishedAt) {
					out.Delivered = types.Realtime
					out.ProviderID = rres.ProviderID
					out.Result = rres
				}
				if rres.FinishedAt.After(end) {
					end = rres.FinishedAt
				}
			}
		}
	}

	d.advanceTo(end)
	d.emitLocked(Event{Kind: "batch", At: t0, IdempotencyKey: p.call.IdempotencyKey, ProviderID: bres.ProviderID, Mode: types.Batch, Cost: bres.Cost})
	return out
}

func (d *Dispatcher) callRealtime(ctx context.Context, call types.Call, at, deadline time.Time) (provider.CallResult, error) {
	if !d.allow(d.realtime.Name(), at) {
		return provider.CallResult{}, ErrCircuitOpen
	}
	res, err := d.realtime.CallAt(ctx, at, call)
	if err != nil {
		d.recordFailure(d.realtime.Name(), types.Realtime, at, deadline)
		return provider.CallResult{}, err
	}
	d.recordSuccess(d.realtime.Name())
	return res, nil
}

func (d *Dispatcher) advanceTo(t time.Time) {
	now := d.clk.Now()
	if t.After(now) {
		d.clk.Sleep(t.Sub(now))
	}
}

func (d *Dispatcher) allow(pid string, now time.Time) bool {
	b := d.breakers[pid]
	if b == nil {
		return true
	}
	return !now.Before(b.openUntil)
}

func (d *Dispatcher) recordSuccess(pid string) {
	if b := d.breakers[pid]; b != nil {
		b.failures = 0
		b.openUntil = time.Time{}
		b.backoff = 0
	}
}

func (d *Dispatcher) recordFailure(pid string, mode types.Mode, now, deadline time.Time) {
	b := d.breakers[pid]
	if b == nil {
		b = &breaker{}
		d.breakers[pid] = b
	}
	b.failures++
	if b.failures < d.cfg.BreakerThreshold {
		return
	}
	if b.backoff == 0 {
		b.backoff = d.cfg.BreakerBase
	} else if b.backoff < d.cfg.BreakerMax {
		if b.backoff > d.cfg.BreakerMax/2 {
			b.backoff = d.cfg.BreakerMax
		} else {
			b.backoff *= 2
			if b.backoff > d.cfg.BreakerMax {
				b.backoff = d.cfg.BreakerMax
			}
		}
	}
	if b.backoff > d.cfg.BreakerMax {
		b.backoff = d.cfg.BreakerMax
	}
	jitter := time.Duration(0)
	if quarter := int64(b.backoff / 4); quarter > 0 {
		jitter = time.Duration(d.rng.Int63n(quarter + 1))
	}
	until := now.Add(addDuration(b.backoff, jitter))
	if !deadline.IsZero() && until.After(deadline) {
		until = deadline
	}
	if until.Before(now) {
		until = now
	}
	b.openUntil = until
	d.emitLocked(Event{Kind: "breaker_tripped", At: now, ProviderID: pid, Reason: "consecutive failures", Mode: mode})
}

func addDuration(a, b time.Duration) time.Duration {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func (d *Dispatcher) emitLocked(ev Event) {
	d.events = append(d.events, ev)
}

func (d *Dispatcher) drainEventsLocked() []Event {
	events := d.events
	d.events = nil
	return events
}

func (d *Dispatcher) emitAll(events []Event) {
	if d.cfg.Sink == nil || len(events) == 0 {
		return
	}
	d.emitMu.Lock()
	defer d.emitMu.Unlock()
	for _, ev := range events {
		d.cfg.Sink(ev)
	}
}
