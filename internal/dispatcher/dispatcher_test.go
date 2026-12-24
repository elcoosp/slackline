package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func fixedProvider(t *testing.T, name string, mode types.Mode, latency time.Duration, price float64, failure float64, c clock.Clock, seed int64) *provider.Simulated {
	t.Helper()
	p, err := provider.NewSimulated(provider.Config{
		Name:          name,
		Mode:          mode,
		Prices:        []provider.PricePoint{{Fraction: 1.0, Price: price}},
		Latencies:     []provider.LatencyPoint{{Fraction: 1.0, Duration: latency}},
		FailureChance: failure,
		Seed:          seed,
	}, c)
	if err != nil {
		t.Fatalf("provider %s: %v", name, err)
	}
	return p
}

func TestBatchFlushesBySize(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, 10*time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 100*time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{MaxBatch: 3, MaxAge: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(time.Hour), Reason: "defer"}
	var last []Outcome
	for i := 0; i < 3; i++ {
		out, err := d.Submit(ctx, types.Call{TaskID: "t", Step: i, IdempotencyKey: fmt.Sprintf("k%d", i)}, t0.Add(time.Minute), dec)
		if err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
		last = out
	}
	if len(last) != 3 || last[0].Queued {
		t.Fatalf("third submit should have flushed the batch, got %+v", last)
	}
	if d.QueueLen() != 0 {
		t.Fatalf("queue len = %d, want 0", d.QueueLen())
	}
	if bt.TotalCost() != 0.03 {
		t.Fatalf("batch cost = %v, want 0.03", bt.TotalCost())
	}
}

func TestBatchFlushesByAge(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, 10*time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 100*time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{MaxBatch: 64, MaxAge: time.Second}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(time.Hour), Reason: "defer"}
	out, err := d.Submit(ctx, types.Call{IdempotencyKey: "k"}, t0.Add(time.Minute), dec)
	if err != nil || len(out) != 1 || !out[0].Queued {
		t.Fatalf("submit: out=%+v err=%v", out, err)
	}
	if got := d.Flush(ctx); len(got) != 0 {
		t.Fatalf("flushed before age: %+v", got)
	}
	next, ok := d.NextReady()
	if !ok || !next.Equal(t0.Add(time.Second)) {
		t.Fatalf("NextReady = %v ok=%v, want %v", next, ok, t0.Add(time.Second))
	}
	c.Advance(time.Second)
	got := d.Flush(ctx)
	if len(got) != 1 || got[0].Delivered != types.Batch {
		t.Fatalf("age flush = %+v", got)
	}
}

// TestGoldenRescueTimeline: batch latency 300ms, rescue at +100ms, realtime
// latency 20ms. Batch finishes at +400ms, rescue finishes at +120ms, so the
// call is delivered by realtime while both calls stay charged.
func TestGoldenRescueTimeline(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, 20*time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 300*time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{MaxBatch: 64, MaxAge: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(100 * time.Millisecond), Reason: "defer"}
	out, err := d.Submit(ctx, types.Call{IdempotencyKey: "k"}, t0.Add(time.Minute), dec)
	if err != nil || len(out) != 1 || !out[0].Queued {
		t.Fatalf("submit: out=%+v err=%v", out, err)
	}
	next, ok := d.NextReady()
	if !ok || !next.Equal(t0.Add(100*time.Millisecond)) {
		t.Fatalf("NextReady = %v, want rescue time", next)
	}
	c.Advance(100 * time.Millisecond)
	outs := d.Flush(ctx)
	if len(outs) != 1 {
		t.Fatalf("flush returned %d outcomes", len(outs))
	}
	got := outs[0]
	if !got.Rescued {
		t.Fatal("expected rescue")
	}
	if got.Delivered != types.Realtime {
		t.Fatalf("delivered = %v, want realtime (finishes at +120ms before batch +400ms)", got.Delivered)
	}
	if math.Abs(got.Cost-0.06) > 1e-9 || math.Abs(got.RescuedCost-0.05) > 1e-9 {
		t.Fatalf("cost = %v (rescued %v), want 0.06 (0.05)", got.Cost, got.RescuedCost)
	}
	if rt.TotalCost() != 0.05 || bt.TotalCost() != 0.01 {
		t.Fatalf("ledgers rt=%v bt=%v, want 0.05/0.01", rt.TotalCost(), bt.TotalCost())
	}
	if want := t0.Add(400 * time.Millisecond); !c.Now().Equal(want) {
		t.Fatalf("clock = %v, want %v", c.Now(), want)
	}
}

func TestBatchWinsWhenItFinishesBeforeRescue(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, 20*time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 100*time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{MaxBatch: 64, MaxAge: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(500 * time.Millisecond), Reason: "defer"}
	if _, err := d.Submit(context.Background(), types.Call{IdempotencyKey: "k"}, t0.Add(time.Minute), dec); err != nil {
		t.Fatal(err)
	}
	outs := d.FlushAll(context.Background())
	if len(outs) != 1 || outs[0].Rescued || outs[0].Delivered != types.Batch {
		t.Fatalf("outcome = %+v, want unrescued batch", outs)
	}
	if rt.TotalCost() != 0 || bt.TotalCost() != 0.01 {
		t.Fatalf("costs rt=%v bt=%v", rt.TotalCost(), bt.TotalCost())
	}
}

func TestRescueDeliversBatchWhenBatchFinishesFirst(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, 400*time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 300*time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{MaxBatch: 64, MaxAge: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(100 * time.Millisecond), Reason: "defer"}
	if _, err := d.Submit(context.Background(), types.Call{IdempotencyKey: "k"}, t0.Add(time.Minute), dec); err != nil {
		t.Fatal(err)
	}
	c.Advance(100 * time.Millisecond)
	outs := d.Flush(context.Background())
	got := outs[0]
	if !got.Rescued {
		t.Fatal("expected rescue duplicate to be charged")
	}
	if got.Delivered != types.Batch {
		t.Fatalf("delivered = %v, want batch (finishes at +400ms, rescue at +500ms)", got.Delivered)
	}
	if math.Abs(got.Cost-0.06) > 1e-9 {
		t.Fatalf("cost = %v, want 0.06", got.Cost)
	}
	if want := t0.Add(500 * time.Millisecond); !c.Now().Equal(want) {
		t.Fatalf("clock = %v, want %v (rescue completion)", c.Now(), want)
	}
}

func TestRejectReturnsErrRejected(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, time.Millisecond, 0.01, 0, c, 1)
	d, _ := New(Config{}, c, rt, bt)
	out, err := d.Submit(context.Background(), types.Call{IdempotencyKey: "k"}, t0, types.Decision{Mode: types.Reject, Reason: "deadline exceeded"})
	if !errors.Is(err, ErrRejected) || len(out) != 1 || !out[0].Rejected {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	if rt.TotalCost() != 0 || bt.TotalCost() != 0 {
		t.Fatal("rejected call was charged")
	}
}

func TestRealtimeBreakerOpensAndRecovers(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, time.Millisecond, 0.05, 1, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{BreakerThreshold: 2, BreakerBase: 100 * time.Millisecond}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	dec := types.Decision{Mode: types.Realtime, Reason: "rt"}
	for i := 0; i < 2; i++ {
		if _, err := d.Submit(ctx, types.Call{IdempotencyKey: fmt.Sprintf("k%d", i)}, t0.Add(time.Hour), dec); !errors.Is(err, provider.ErrProviderFailure) {
			t.Fatalf("call %d: err=%v, want simulated failure", i, err)
		}
	}
	if _, err := d.Submit(ctx, types.Call{IdempotencyKey: "k2"}, t0.Add(time.Hour), dec); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("open breaker: err=%v, want ErrCircuitOpen", err)
	}
	// Backoff is at most base + 25% jitter, bounded by the deadline.
	c.Advance(200 * time.Millisecond)
	if _, err := d.Submit(ctx, types.Call{IdempotencyKey: "k3"}, t0.Add(time.Hour), dec); !errors.Is(err, provider.ErrProviderFailure) {
		t.Fatalf("after backoff: err=%v, want provider failure (breaker closed)", err)
	}
}

func TestBatchBreakerFallsBackToRealtime(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, 10*time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 10*time.Millisecond, 0.01, 1, c, 1)
	var events []Event
	d, err := New(Config{BreakerThreshold: 1, BreakerBase: time.Second, Sink: func(e Event) { events = append(events, e) }}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(time.Second), Reason: "defer"}
	for i := 0; i < 2; i++ {
		if _, err := d.Submit(context.Background(), types.Call{IdempotencyKey: fmt.Sprintf("k%d", i)}, t0.Add(time.Hour), dec); err != nil {
			t.Fatal(err)
		}
		outs := d.FlushAll(context.Background())
		if len(outs) != 1 || outs[0].Delivered != types.Realtime {
			t.Fatalf("call %d: outcome %+v, want realtime fallback", i, outs)
		}
	}
	sawOpen := false
	for _, e := range events {
		if e.Kind == "breaker_open" {
			sawOpen = true
		}
	}
	if !sawOpen {
		t.Fatalf("breaker_open event not emitted: %+v", events)
	}
	if rt.TotalCost() != 0.10 {
		t.Fatalf("realtime cost = %v, want 0.10", rt.TotalCost())
	}
}

func TestBreakerBackoffBoundedByDeadline(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, time.Millisecond, 0.05, 1, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{BreakerThreshold: 1, BreakerBase: time.Hour, BreakerMax: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	deadline := t0.Add(time.Second)
	dec := types.Decision{Mode: types.Realtime, Reason: "rt"}
	if _, err := d.Submit(context.Background(), types.Call{IdempotencyKey: "k"}, deadline, dec); err == nil {
		t.Fatal("expected failure")
	}
	b := d.breakers["rt"]
	if b.openUntil.After(deadline) {
		t.Fatalf("breaker open until %v, past deadline %v", b.openUntil, deadline)
	}
}

// TestInvariantI3CostEqualsLedger runs many random decisions and checks that
// the recorded outcome costs equal the provider-side charges.
func TestInvariantI3CostEqualsLedger(t *testing.T) {
	for seed := int64(1); seed <= 25; seed++ {
		c := clock.NewVirtual(t0)
		rng := rand.New(rand.NewSource(seed * 97))
		rt, err := provider.NewSimulated(provider.Config{
			Name: "rt", Mode: types.Realtime,
			Prices:        []provider.PricePoint{{Fraction: 0.5, Price: 0.01}, {Fraction: 1.0, Price: 0.05}},
			Latencies:     []provider.LatencyPoint{{Fraction: 0.5, Duration: 10 * time.Millisecond}, {Fraction: 1.0, Duration: 80 * time.Millisecond}},
			FailureChance: 0.1, Seed: seed,
		}, c)
		if err != nil {
			t.Fatal(err)
		}
		bt, err := provider.NewSimulated(provider.Config{
			Name: "bt", Mode: types.Batch,
			Prices:        []provider.PricePoint{{Fraction: 0.5, Price: 0.005}, {Fraction: 1.0, Price: 0.02}},
			Latencies:     []provider.LatencyPoint{{Fraction: 0.5, Duration: 100 * time.Millisecond}, {Fraction: 1.0, Duration: 400 * time.Millisecond}},
			FailureChance: 0.05, Seed: seed + 1000,
		}, c)
		if err != nil {
			t.Fatal(err)
		}
		d, err := New(Config{MaxBatch: 4, MaxAge: 50 * time.Millisecond, Seed: seed}, c, rt, bt)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		var recorded float64
		var outcomes []Outcome
		for i := 0; i < 120; i++ {
			now := c.Now()
			deadline := now.Add(time.Duration(100+rng.Intn(2000)) * time.Millisecond)
			call := types.Call{TaskID: fmt.Sprintf("t%d", i), Step: i, IdempotencyKey: fmt.Sprintf("k%d", rng.Intn(40))}
			var dec types.Decision
			switch rng.Intn(10) {
			case 0:
				dec = types.Decision{Mode: types.Reject, Reason: "test reject"}
			case 1, 2, 3:
				dec = types.Decision{Mode: types.Realtime, Reason: "test realtime"}
			default:
				rescue := now.Add(time.Duration(rng.Intn(300)) * time.Millisecond)
				dec = types.Decision{Mode: types.Batch, RescueAt: rescue, Reason: "test batch"}
			}
			outs, _ := d.Submit(ctx, call, deadline, dec)
			for _, out := range outs {
				if !out.Queued && !out.Rejected {
					outcomes = append(outcomes, out)
				}
			}
			if rng.Intn(3) == 0 {
				c.Advance(time.Duration(rng.Intn(100)) * time.Millisecond)
				outcomes = append(outcomes, d.Flush(ctx)...)
			}
		}
		outcomes = append(outcomes, d.FlushAll(ctx)...)
		for _, o := range outcomes {
			recorded += o.Cost
		}
		providerTotal := rt.TotalCost() + bt.TotalCost()
		if math.Abs(recorded-providerTotal) > 1e-9 {
			t.Fatalf("seed %d: recorded %v != provider charges %v", seed, recorded, providerTotal)
		}
		// Per-key: outcomes must sum to the union of both ledgers.
		byKey := map[string]float64{}
		for _, o := range outcomes {
			byKey[o.IdempotencyKey] += o.Cost
		}
		for k, v := range rt.Ledger() {
			if math.Abs(byKey[k]-v-bt.Ledger()[k]) > 1e-9 {
				t.Fatalf("seed %d key %s: outcomes %v != ledgers %v+%v", seed, k, byKey[k], v, bt.Ledger()[k])
			}
		}
	}
}

func TestSubmitErrorOutcomeIsMarkedRejected(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, time.Millisecond, 0.05, 1, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{BreakerThreshold: 1, BreakerBase: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	dec := types.Decision{Mode: types.Realtime, Reason: "rt"}
	outs, err := d.Submit(context.Background(), types.Call{IdempotencyKey: "k"}, t0.Add(time.Hour), dec)
	if !errors.Is(err, provider.ErrProviderFailure) || len(outs) != 1 || !outs[0].Rejected {
		t.Fatalf("provider failure: outs=%+v err=%v, want one rejected outcome", outs, err)
	}
	outs, err = d.Submit(context.Background(), types.Call{IdempotencyKey: "k2"}, t0.Add(time.Hour), dec)
	if !errors.Is(err, ErrCircuitOpen) || len(outs) != 1 || !outs[0].Rejected {
		t.Fatalf("circuit open: outs=%+v err=%v, want one rejected outcome", outs, err)
	}
}

func TestRescueSkippedAtOrPastDeadline(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, 20*time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 300*time.Millisecond, 0.01, 0, c, 1)
	d, err := New(Config{MaxBatch: 64, MaxAge: time.Hour}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(100 * time.Millisecond), Reason: "defer"}
	call := types.Call{IdempotencyKey: "k"}
	if _, err := d.Submit(context.Background(), call, t0.Add(50*time.Millisecond), dec); err != nil {
		t.Fatal(err)
	}
	c.Advance(100 * time.Millisecond)
	outs := d.Flush(context.Background())
	if len(outs) != 1 {
		t.Fatalf("flush returned %d outcomes", len(outs))
	}
	got := outs[0]
	if got.Rescued || got.Delivered != types.Batch {
		t.Fatalf("outcome = %+v, want unrescued batch", got)
	}
	if rt.TotalCost() != 0 {
		t.Fatalf("realtime charged %v for a rescue past the deadline", rt.TotalCost())
	}
	if want := t0.Add(400 * time.Millisecond); !c.Now().Equal(want) {
		t.Fatalf("clock = %v, want %v", c.Now(), want)
	}
}

func TestBreakerBackoffSaturatesInsteadOfOverflowing(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, time.Millisecond, 0.05, 1, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, time.Millisecond, 0.01, 0, c, 1)
	const huge = time.Duration(1) << 62
	d, err := New(Config{BreakerThreshold: 1, BreakerBase: huge, BreakerMax: huge}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	dec := types.Decision{Mode: types.Realtime, Reason: "rt"}
	if _, err := d.Submit(context.Background(), types.Call{IdempotencyKey: "k"}, time.Time{}, dec); err == nil {
		t.Fatal("expected failure")
	}
	b := d.breakers["rt"]
	if !b.openUntil.After(c.Now()) {
		t.Fatalf("first openUntil %v is not after now %v", b.openUntil, c.Now())
	}
	c.Advance(b.openUntil.Sub(c.Now()))
	if _, err := d.Submit(context.Background(), types.Call{IdempotencyKey: "k2"}, time.Time{}, dec); err == nil {
		t.Fatal("expected second failure")
	}
	b = d.breakers["rt"]
	if !b.openUntil.After(c.Now()) {
		t.Fatalf("backoff overflow closed the breaker: openUntil=%v now=%v", b.openUntil, c.Now())
	}
	if b.backoff > d.cfg.BreakerMax {
		t.Fatalf("backoff %v exceeds max %v", b.backoff, d.cfg.BreakerMax)
	}
}

func TestConcurrentSubmitDoesNotLoseOutcomes(t *testing.T) {
	c := clock.NewVirtual(t0)
	rt := fixedProvider(t, "rt", types.Realtime, time.Millisecond, 0.05, 0, c, 1)
	bt := fixedProvider(t, "bt", types.Batch, 2*time.Millisecond, 0.01, 0, c, 1)
	var sinkMu sync.Mutex
	var events []Event
	d, err := New(Config{
		MaxBatch: 4,
		MaxAge:   time.Hour,
		Sink: func(e Event) {
			sinkMu.Lock()
			events = append(events, e)
			sinkMu.Unlock()
		},
	}, c, rt, bt)
	if err != nil {
		t.Fatal(err)
	}
	const workers, perWorker = 8, 40
	ctx := context.Background()
	dec := types.Decision{Mode: types.Batch, RescueAt: t0.Add(time.Hour), Reason: "defer"}
	var wg sync.WaitGroup
	outcomes := make(chan Outcome, workers*perWorker)
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := fmt.Sprintf("w%d-k%d", w, i)
				out, subErr := d.Submit(ctx, types.Call{IdempotencyKey: key}, t0.Add(time.Hour), dec)
				if subErr != nil {
					errs <- subErr
					continue
				}
				for _, o := range out {
					if !o.Queued && !o.Rejected {
						outcomes <- o
					}
				}
			}
		}(w)
	}
	wg.Wait()
	for _, o := range d.FlushAll(ctx) {
		if !o.Queued && !o.Rejected {
			outcomes <- o
		}
	}
	close(outcomes)
	close(errs)
	for err := range errs {
		t.Fatalf("submit failed: %v", err)
	}
	seen := make(map[string]int, workers*perWorker)
	var recorded float64
	for o := range outcomes {
		seen[o.IdempotencyKey]++
		recorded += o.Cost
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("unique outcomes = %d, want %d", len(seen), workers*perWorker)
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("key %s delivered %d times", k, n)
		}
	}
	if total := rt.TotalCost() + bt.TotalCost(); math.Abs(recorded-total) > 1e-9 {
		t.Fatalf("recorded cost %v != provider charges %v", recorded, total)
	}
	if d.QueueLen() != 0 {
		t.Fatalf("queue len = %d, want 0", d.QueueLen())
	}
	sinkMu.Lock()
	defer sinkMu.Unlock()
	if len(events) == 0 {
		t.Fatal("sink received no events")
	}
}
