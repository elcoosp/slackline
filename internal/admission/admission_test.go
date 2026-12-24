package admission

import (
	"fmt"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func newAdmission(t *testing.T, c *clock.Virtual, mutate func(*Config)) *Admission {
	t.Helper()
	cfg := Config{
		Clock:   c,
		Default: TenantConfig{Rate: 2, Burst: 2},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestTokenBucketUsesVirtualClock(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, nil)
	for i := 0; i < 2; i++ {
		if r := a.Submit(Request{IdempotencyKey: string(rune('a' + i)), Tenant: "t"}); r.Outcome != Accepted {
			t.Fatalf("call %d: %+v, want accepted", i, r)
		}
	}
	if r := a.Submit(Request{IdempotencyKey: "c", Tenant: "t"}); r.Outcome != Queued {
		t.Fatalf("third call: %+v, want queued", r)
	}
	c.Advance(500 * time.Millisecond)
	grants := a.Drain(10)
	if len(grants) != 1 {
		t.Fatalf("got %d grants after 500ms, want 1", len(grants))
	}
	if a.Pending() != 0 {
		t.Fatalf("pending = %d", a.Pending())
	}
}

func TestInteractiveNeverWaitsBehindDeferrable(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) { cfg.Default = TenantConfig{Rate: 1, Burst: 1} })
	if r := a.Submit(Request{IdempotencyKey: "i0", Tenant: "t"}); r.Outcome != Accepted {
		t.Fatalf("i0: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "d1", Tenant: "t", Deferrable: true}); r.Outcome != Deferred {
		t.Fatalf("d1: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "i2", Tenant: "t"}); r.Outcome != Queued {
		t.Fatalf("i2: %+v", r)
	}
	c.Advance(time.Second)
	grants := a.Drain(1)
	if len(grants) != 1 || grants[0].Request.IdempotencyKey != "i2" {
		t.Fatalf("grants = %+v, want interactive i2 first", grants)
	}
}

func TestQueueBounded(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Default = TenantConfig{Rate: 1, Burst: 1}
		cfg.MaxQueue = 2
	})
	a.Submit(Request{IdempotencyKey: "tok", Tenant: "t"})
	if r := a.Submit(Request{IdempotencyKey: "q1", Tenant: "t", Deferrable: true}); r.Outcome != Deferred {
		t.Fatalf("q1: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "q2", Tenant: "t", Deferrable: true}); r.Outcome != Deferred {
		t.Fatalf("q2: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "q3", Tenant: "t", Deferrable: true}); r.Outcome != Shed || r.Reason != "queue full" {
		t.Fatalf("q3: %+v, want shed queue full", r)
	}
}

func TestTenantCapStopsAutovivification(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) { cfg.MaxTenants = 2 })
	a.Submit(Request{IdempotencyKey: "a", Tenant: "t1"})
	a.Submit(Request{IdempotencyKey: "b", Tenant: "t2"})
	r := a.Submit(Request{IdempotencyKey: "c", Tenant: "t3"})
	if r.Outcome != Shed || r.Reason != "tenant cap reached" {
		t.Fatalf("t3: %+v, want shed tenant cap", r)
	}
	if a.TenantCount() != 2 {
		t.Fatalf("tenants = %d, want 2", a.TenantCount())
	}
}

func TestCoalescesDuplicateQueuedKey(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) { cfg.Default = TenantConfig{Rate: 1, Burst: 1} })
	a.Submit(Request{IdempotencyKey: "tok", Tenant: "t"})
	a.Submit(Request{IdempotencyKey: "dup", Tenant: "t", Deferrable: true})
	r := a.Submit(Request{IdempotencyKey: "dup", Tenant: "t", Deferrable: true})
	if r.Outcome != Deferred || r.Reason != "coalesced" {
		t.Fatalf("duplicate: %+v, want coalesced", r)
	}
	if a.Pending() != 1 {
		t.Fatalf("pending = %d, want 1", a.Pending())
	}
}

func TestLatestSafeStartExpiresQueuedWork(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) { cfg.Default = TenantConfig{Rate: 1, Burst: 1} })
	a.Submit(Request{IdempotencyKey: "tok", Tenant: "t"})
	safeStart := epoch.Add(time.Second).UnixNano()
	a.Submit(Request{IdempotencyKey: "late", Tenant: "t", Deferrable: true, LatestSafeStart: safeStart})
	c.Advance(2 * time.Second)
	grants := a.Drain(10)
	if len(grants) != 0 {
		t.Fatalf("grants = %+v, want expired", grants)
	}
	if a.Pending() != 0 {
		t.Fatalf("pending = %d, want 0", a.Pending())
	}
}

func TestJournalRecordsShedDeferReject(t *testing.T) {
	path := t.TempDir() + "/adm.wal"
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Default = TenantConfig{Rate: 1, Burst: 1}
		cfg.MaxQueue = 1
		cfg.Journal = j
	})
	a.Submit(Request{IdempotencyKey: "tok", Tenant: "t"})
	a.Submit(Request{IdempotencyKey: "def", Tenant: "t", Deferrable: true})                                     // deferred
	a.Submit(Request{IdempotencyKey: "shed", Tenant: "t", Deferrable: true})                                    // queue full shed
	a.Submit(Request{IdempotencyKey: "late", Tenant: "t", LatestSafeStart: epoch.Add(-time.Second).UnixNano()}) // latest safe start missed
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	recs, _, err := journal.ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	types := map[journal.RecordType]bool{}
	for _, r := range recs {
		types[r.Type] = true
	}
	if !types[journal.TypeDefer] {
		t.Fatalf("no defer record in %+v", recs)
	}
	var sawQueueFull, sawLate bool
	for _, r := range recs {
		if r.IdempotencyKey == "shed" && r.Type == journal.TypeAdmission {
			sawQueueFull = true
		}
		if r.IdempotencyKey == "late" && r.Type == journal.TypeReject {
			sawLate = true
		}
	}
	if !sawQueueFull || !sawLate {
		t.Fatalf("journal missing shed/late records: %+v", recs)
	}
}

// TestInvariantI4Under5xOverload drives an arrival rate 5x the token rate for
// five simulated seconds and checks that no deferrable call is ever granted
// while an interactive call is waiting.
func TestInvariantI4Under5xOverload(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Default = TenantConfig{Rate: 10, Burst: 10} // 10 calls/s
		cfg.MaxQueue = 512
	})
	const (
		ticks        = 500
		tick         = 10 * time.Millisecond
		perTick      = 5 // 500 calls/s = 50/s vs 10/s capacity => 5x overload
		expectedRate = 10.0
	)
	pendingInteractive := 0
	grantedInteractive := 0
	grantedDeferrable := 0
	for i := 0; i < ticks; i++ {
		for _, g := range a.Drain(10) {
			if !g.Request.Deferrable {
				grantedInteractive++
				if pendingInteractive > 0 {
					pendingInteractive--
				}
			} else {
				grantedDeferrable++
				if pendingInteractive > 0 {
					t.Fatalf("tick %d: deferrable %s granted while %d interactive calls wait", i, g.Request.IdempotencyKey, pendingInteractive)
				}
			}
		}
		for j := 0; j < perTick; j++ {
			deferrable := (i+j)%2 == 1
			req := Request{
				IdempotencyKey: fmt.Sprintf("k-%d-%d", i, j),
				Tenant:         "t",
				Deferrable:     deferrable,
				TaskID:         "task",
			}
			res := a.Submit(req)
			if res.Outcome == Queued {
				pendingInteractive++
			}
		}
		c.Advance(tick)
	}
	// Interactive work keeps progressing; deferrable work is allowed to wait
	// (and is shed at the queue bound) while overload lasts.
	if grantedInteractive == 0 {
		t.Fatal("interactive calls made no progress under overload")
	}
	queuedTotal := grantedInteractive + grantedDeferrable + a.Pending()
	if queuedTotal > ticks*perTick {
		t.Fatalf("accounted %d calls, only %d submitted", queuedTotal, ticks*perTick)
	}
	if a.Pending() == 0 {
		t.Fatal("5x overload should have left queued work")
	}
	_ = expectedRate
}

func TestDeferrableIsGrantedWhenNoInteractiveWaits(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) { cfg.Default = TenantConfig{Rate: 1, Burst: 1} })
	a.Submit(Request{IdempotencyKey: "tok", Tenant: "t"})
	a.Submit(Request{IdempotencyKey: "d1", Tenant: "t", Deferrable: true})
	a.Submit(Request{IdempotencyKey: "d2", Tenant: "t", Deferrable: true})
	c.Advance(time.Second)
	grants := a.Drain(1)
	if len(grants) != 1 || !grants[0].Request.Deferrable {
		t.Fatalf("grants = %+v, want one deferrable grant", grants)
	}
}

func TestTenantIsolation(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Tenants = map[string]TenantConfig{
			"t1": {Rate: 1, Burst: 1},
			"t2": {Rate: 1, Burst: 1},
		}
		cfg.MaxTenants = 2
	})
	if r := a.Submit(Request{IdempotencyKey: "a1", Tenant: "t1"}); r.Outcome != Accepted {
		t.Fatalf("t1 first: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "a2", Tenant: "t1"}); r.Outcome == Accepted {
		t.Fatalf("t1 second should be throttled: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "b1", Tenant: "t2"}); r.Outcome != Accepted {
		t.Fatalf("t2 must not be affected by t1 exhaustion: %+v", r)
	}
	// An unknown tenant hits the tenant cap and cannot disturb existing buckets.
	if r := a.Submit(Request{IdempotencyKey: "c1", Tenant: "t3"}); r.Outcome != Shed {
		t.Fatalf("t3 should be shed by tenant cap: %+v", r)
	}
	c.Advance(time.Second)
	if r := a.Submit(Request{IdempotencyKey: "a3", Tenant: "t1"}); r.Outcome != Accepted {
		t.Fatalf("t1 refill broken: %+v", r)
	}
}
