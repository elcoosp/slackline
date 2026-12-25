package admission

import (
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

func TestQuotaPerMinuteEnforcedWithClock(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Default = TenantConfig{Rate: 1, Burst: 2, QuotaPerMinute: 2}
	})
	if r := a.Submit(Request{IdempotencyKey: "a", Tenant: "t"}); r.Outcome != Accepted {
		t.Fatalf("a: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "b", Tenant: "t"}); r.Outcome != Accepted {
		t.Fatalf("b: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "c", Tenant: "t"}); r.Outcome != Shed || r.Reason != "tenant quota exceeded" {
		t.Fatalf("c: %+v, want quota shed", r)
	}
	// A token refills after a second, but the quota still blocks.
	c.Advance(time.Second)
	if r := a.Submit(Request{IdempotencyKey: "d", Tenant: "t"}); r.Outcome != Shed || r.Reason != "tenant quota exceeded" {
		t.Fatalf("d: %+v, want quota shed", r)
	}
	// After a full minute from the window start the quota resets.
	c.Advance(59 * time.Second)
	if r := a.Submit(Request{IdempotencyKey: "e", Tenant: "t"}); r.Outcome != Accepted {
		t.Fatalf("e after window reset: %+v, want accepted", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "f", Tenant: "t"}); r.Outcome != Accepted {
		t.Fatalf("f: %+v, want accepted", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "g", Tenant: "t"}); r.Outcome != Shed || r.Reason != "tenant quota exceeded" {
		t.Fatalf("g: %+v, want quota shed", r)
	}
}

func TestQuotaIndependentPerTenant(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Default = TenantConfig{Rate: 0, QuotaPerMinute: 1}
	})
	if r := a.Submit(Request{IdempotencyKey: "t1a", Tenant: "t1"}); r.Outcome != Accepted {
		t.Fatalf("t1a: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "t1b", Tenant: "t1"}); r.Outcome != Shed {
		t.Fatalf("t1b: %+v, want shed", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "t2a", Tenant: "t2"}); r.Outcome != Accepted {
		t.Fatalf("t2a: %+v, want accepted", r)
	}
}

func TestQuotaAppliesToDrainedCalls(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Default = TenantConfig{Rate: 1, Burst: 1, QuotaPerMinute: 2}
	})
	if r := a.Submit(Request{IdempotencyKey: "a", Tenant: "t"}); r.Outcome != Accepted {
		t.Fatalf("a: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "b", Tenant: "t", Deferrable: true}); r.Outcome != Deferred {
		t.Fatalf("b: %+v, want deferred", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "c", Tenant: "t", Deferrable: true}); r.Outcome != Deferred {
		t.Fatalf("c: %+v, want deferred", r)
	}
	c.Advance(time.Second)
	grants := a.Drain(10)
	if len(grants) != 1 || grants[0].Request.IdempotencyKey != "b" {
		t.Fatalf("grants = %+v, want only b (quota of 2)", grants)
	}
	if a.Pending() != 1 {
		t.Fatalf("pending = %d, want 1", a.Pending())
	}
	c.Advance(60 * time.Second)
	grants = a.Drain(10)
	if len(grants) != 1 || grants[0].Request.IdempotencyKey != "c" {
		t.Fatalf("grants after window reset = %+v, want c", grants)
	}
}

func TestSetTenantConfigHotReload(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.Default = TenantConfig{Rate: 1, Burst: 1}
	})
	if r := a.Submit(Request{IdempotencyKey: "a", Tenant: "t"}); r.Outcome != Accepted {
		t.Fatalf("a: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "b", Tenant: "t"}); r.Outcome != Queued {
		t.Fatalf("b: %+v, want queued", r)
	}

	// Raise the tenant's rate and burst; queued work succeeds after a short
	// refill at the new rate.
	if err := a.SetTenantConfig("t", TenantConfig{Rate: 100, Burst: 100}); err != nil {
		t.Fatal(err)
	}
	c.Advance(10 * time.Millisecond)
	grants := a.Drain(10)
	if len(grants) != 1 || grants[0].Request.IdempotencyKey != "b" {
		t.Fatalf("grants after hot reload = %+v, want b", grants)
	}

	// Tighten the tenant to a quota of one; the next call is shed even though
	// rate limiting alone would allow it.
	if err := a.SetTenantConfig("t", TenantConfig{Rate: 0, QuotaPerMinute: 1}); err != nil {
		t.Fatal(err)
	}
	// The quota window already recorded the two admitted calls above.
	if r := a.Submit(Request{IdempotencyKey: "c", Tenant: "t"}); r.Outcome != Shed {
		t.Fatalf("c: %+v, want quota shed", r)
	}
	c.Advance(time.Minute)

	// Disabling limits entirely admits everything.
	if err := a.SetTenantConfig("t", TenantConfig{}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if r := a.Submit(Request{IdempotencyKey: "u" + string(rune('0'+i)), Tenant: "t"}); r.Outcome != Accepted {
			t.Fatalf("u%d after disabling limits: %+v", i, r)
		}
	}
}

func TestSetTenantConfigNewTenantAndRejections(t *testing.T) {
	c := clock.NewVirtual(epoch)
	a := newAdmission(t, c, func(cfg *Config) {
		cfg.MaxTenants = 2
		cfg.Default = TenantConfig{Rate: 1, Burst: 1}
	})
	if err := a.SetTenantConfig("new", TenantConfig{Rate: 1, Burst: 1, QuotaPerMinute: 1}); err != nil {
		t.Fatal(err)
	}
	if a.TenantCount() != 1 {
		t.Fatalf("tenants = %d, want 1", a.TenantCount())
	}
	if r := a.Submit(Request{IdempotencyKey: "n1", Tenant: "new"}); r.Outcome != Accepted {
		t.Fatalf("n1: %+v", r)
	}
	if r := a.Submit(Request{IdempotencyKey: "n2", Tenant: "new"}); r.Outcome != Shed {
		t.Fatalf("n2: %+v, want quota shed", r)
	}
	if err := a.SetTenantConfig("", TenantConfig{}); err == nil {
		t.Fatal("empty tenant accepted")
	}
	if err := a.SetTenantConfig("new", TenantConfig{Rate: -1}); err == nil {
		t.Fatal("negative rate accepted")
	}
	if err := a.SetTenantConfig("new", TenantConfig{Burst: -1}); err == nil {
		t.Fatal("negative burst accepted")
	}
	if err := a.SetTenantConfig("new", TenantConfig{QuotaPerMinute: -1}); err == nil {
		t.Fatal("negative quota accepted")
	}
	if err := a.SetTenantConfig("second", TenantConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := a.SetTenantConfig("third", TenantConfig{}); err == nil {
		t.Fatal("tenant cap not enforced for new tenant")
	}
}
