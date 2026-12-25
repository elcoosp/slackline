package otel

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/metrics"
)

func TestMetricsRecordDecisionLatencyAndProviderErrors(t *testing.T) {
	reg := metrics.NewRegistry()
	m := NewMetrics(reg)

	m.RecordDecision("realtime", 20*time.Millisecond)
	m.RecordDecision("realtime", 80*time.Millisecond)
	m.RecordDecision("batch", 400*time.Millisecond)

	m.RecordProviderCall("rt")
	m.RecordProviderCall("rt")
	m.RecordProviderError("rt")
	m.RecordProviderCall("bt")
	m.RecordProviderCost("rt", 0.25)
	m.SetRateLimitRemaining("rt", 9)
	m.SetCircuitBreakerState("rt", 0)
	m.RecordJournalFsyncFailure()
	m.RecordCacheReplay()

	if got := m.Decisions.ValueLabels(map[string]string{"mode": "realtime"}); got != 2 {
		t.Fatalf("realtime decisions = %v, want 2", got)
	}
	if got := m.DecisionLatency.CountLabels(map[string]string{"mode": "batch"}); got != 1 {
		t.Fatalf("batch decision latency count = %d, want 1", got)
	}
	p50 := m.DecisionLatency.QuantileLabels(map[string]string{"mode": "realtime"}, 0.5)
	if p50 <= 0.02 || p50 > 0.025 {
		t.Fatalf("realtime p50 = %v, want within (0.02, 0.025]", p50)
	}
	if got := m.ProviderCalls.ValueLabels(map[string]string{"provider": "rt"}); got != 2 {
		t.Fatalf("rt provider calls = %v, want 2", got)
	}
	if got := m.ProviderErrors.ValueLabels(map[string]string{"provider": "rt"}); got != 1 {
		t.Fatalf("rt provider errors = %v, want 1", got)
	}
	if got := m.ProviderErrorRate("rt"); got != 0.5 {
		t.Fatalf("rt error rate = %v, want 0.5", got)
	}
	if got := m.ProviderErrorRate("bt"); got != 0 {
		t.Fatalf("bt error rate = %v, want 0", got)
	}
	if got := m.ProviderErrorRate("unknown"); got != 0 {
		t.Fatalf("unknown error rate = %v, want 0", got)
	}
	if got := m.CostUSD.ValueLabels(map[string]string{"provider": "rt"}); got != 0.25 {
		t.Fatalf("rt cost = %v, want 0.25", got)
	}
	if got := m.RateLimitRemaining.ValueLabels(map[string]string{"provider": "rt"}); got != 9 {
		t.Fatalf("rt rate limit remaining = %v, want 9", got)
	}
	if got := m.CircuitBreakerState.ValueLabels(map[string]string{"provider": "rt"}); got != 0 {
		t.Fatalf("rt breaker state = %v, want 0", got)
	}
	if got := m.JournalFsyncFailures.Value(""); got != 1 {
		t.Fatalf("journal fsync failures = %v, want 1", got)
	}
	if got := m.CacheReplays.Value(""); got != 1 {
		t.Fatalf("cache replays = %v, want 1", got)
	}

	var buf bytes.Buffer
	reg.Render(&buf)
	out := buf.String()
	for _, want := range []string{
		`decisions_total{mode="realtime"} 2`,
		`decision_latency_seconds_count{mode="realtime"} 2`,
		`provider_calls_total{provider="rt"} 2`,
		`provider_errors_total{provider="rt"} 1`,
		`journal_fsync_failures_total 1`,
		`rate_limit_remaining{provider="rt"} 9`,
		`circuit_breaker_state{provider="rt"} 0`,
		`cache_replays_total 1`,
		`cost_usd_total{provider="rt"} 0.25`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("render missing %q:\n%s", want, out)
		}
	}
}

func BenchmarkRecordDecisionMetrics(b *testing.B) {
	reg := metrics.NewRegistry()
	m := NewMetrics(reg)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.RecordDecision("realtime", time.Duration(i%100)*time.Millisecond)
	}
}

func BenchmarkRecordProviderErrorMetrics(b *testing.B) {
	reg := metrics.NewRegistry()
	m := NewMetrics(reg)
	m.RecordProviderCall("rt")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.RecordProviderCall("rt")
		m.RecordProviderError("rt")
		_ = m.ProviderErrorRate("rt")
	}
}
