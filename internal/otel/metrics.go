package otel

import (
	"time"

	"github.com/elcoosp/slackline/internal/metrics"
)

// Metric names exposed for dashboards and alert rules.
const (
	MetricDecisionsTotal         = "decisions_total"
	MetricDecisionLatencySeconds = "decision_latency_seconds"
	MetricProviderCallsTotal     = "provider_calls_total"
	MetricProviderErrorsTotal    = "provider_errors_total"
	MetricCacheReplaysTotal      = "cache_replays_total"
	MetricJournalFsyncFailures   = "journal_fsync_failures_total"
	MetricRateLimitRemaining     = "rate_limit_remaining"
	MetricCircuitBreakerState    = "circuit_breaker_state"
	MetricCostUSDTotal           = "cost_usd_total"
)

// Metrics instruments the slackline observability series on a metrics.Registry.
// The gateway /metrics endpoint and the OTLP pipeline can both scrape the same
// registry, so panel and alert names stay identical across environments.
type Metrics struct {
	Decisions            *metrics.CounterVec
	DecisionLatency      *metrics.HistogramVec
	ProviderCalls        *metrics.CounterVec
	ProviderErrors       *metrics.CounterVec
	CacheReplays         *metrics.CounterVec
	JournalFsyncFailures *metrics.CounterVec
	RateLimitRemaining   *metrics.GaugeVec
	CircuitBreakerState  *metrics.GaugeVec
	CostUSD              *metrics.CounterVec
}

// NewMetrics registers and returns every slackline observability family.
func NewMetrics(reg *metrics.Registry) *Metrics {
	return &Metrics{
		Decisions:            reg.CounterVec(MetricDecisionsTotal, "Policy decisions by mode."),
		DecisionLatency:      reg.HistogramVec(MetricDecisionLatencySeconds, "Policy decision latency in seconds, by mode.", nil),
		ProviderCalls:        reg.CounterVec(MetricProviderCallsTotal, "Provider calls started, by provider."),
		ProviderErrors:       reg.CounterVec(MetricProviderErrorsTotal, "Provider calls that returned an error, by provider."),
		CacheReplays:         reg.CounterVec(MetricCacheReplaysTotal, "Idempotent decide requests served from cache."),
		JournalFsyncFailures: reg.CounterVec(MetricJournalFsyncFailures, "Journal fsync failures."),
		RateLimitRemaining:   reg.GaugeVec(MetricRateLimitRemaining, "Remaining provider rate-limit tokens, by provider."),
		CircuitBreakerState:  reg.GaugeVec(MetricCircuitBreakerState, "Circuit breaker state by provider (0 closed, 1 half-open, 2 open)."),
		CostUSD:              reg.CounterVec(MetricCostUSDTotal, "Provider call cost in USD, by provider."),
	}
}

func modeLabels(mode string) map[string]string {
	return map[string]string{"mode": mode}
}

func providerLabels(provider string) map[string]string {
	return map[string]string{"provider": provider}
}

// RecordDecision counts a decision and records its latency for mode.
func (m *Metrics) RecordDecision(mode string, latency time.Duration) {
	m.Decisions.AddLabels(modeLabels(mode), 1)
	m.DecisionLatency.ObserveLabels(modeLabels(mode), latency.Seconds())
}

// RecordProviderCall counts a started provider call.
func (m *Metrics) RecordProviderCall(provider string) {
	m.ProviderCalls.AddLabels(providerLabels(provider), 1)
}

// RecordProviderError counts a failed provider call.
func (m *Metrics) RecordProviderError(provider string) {
	m.ProviderErrors.AddLabels(providerLabels(provider), 1)
}

// RecordProviderCost adds cost USD to a provider's cumulative spend.
func (m *Metrics) RecordProviderCost(provider string, usd float64) {
	m.CostUSD.AddLabels(providerLabels(provider), usd)
}

// RecordCacheReplay counts a decide request served from the idempotency cache.
func (m *Metrics) RecordCacheReplay() {
	m.CacheReplays.Add("", 1)
}

// RecordJournalFsyncFailure counts a failed journal fsync.
func (m *Metrics) RecordJournalFsyncFailure() {
	m.JournalFsyncFailures.Add("", 1)
}

// SetRateLimitRemaining records the remaining provider rate-limit tokens.
func (m *Metrics) SetRateLimitRemaining(provider string, remaining float64) {
	m.RateLimitRemaining.SetLabels(providerLabels(provider), remaining)
}

// SetCircuitBreakerState records the breaker state for provider.
func (m *Metrics) SetCircuitBreakerState(provider string, state float64) {
	m.CircuitBreakerState.SetLabels(providerLabels(provider), state)
}

// ProviderErrorRate returns errors divided by calls for provider, or 0 when the
// provider has not been called.
func (m *Metrics) ProviderErrorRate(provider string) float64 {
	labels := providerLabels(provider)
	calls := m.ProviderCalls.ValueLabels(labels)
	if calls == 0 {
		return 0
	}
	return m.ProviderErrors.ValueLabels(labels) / calls
}
