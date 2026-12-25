package gateway

import (
	"bytes"
	"net/http"
	"strings"

	"github.com/elcoosp/slackline/internal/metrics"
)

type gatewayMetrics struct {
	reg             *metrics.Registry
	decisions       *metrics.CounterVec
	providerCalls   *metrics.CounterVec
	providerErrors  *metrics.CounterVec
	cacheReplays    *metrics.CounterVec
	dedupHits       *metrics.CounterVec
	rateLimited     *metrics.CounterVec
	decisionLatency *metrics.HistogramVec
	breakerState    *metrics.GaugeVec
}

func newGatewayMetrics(reg *metrics.Registry) *gatewayMetrics {
	m := &gatewayMetrics{
		reg:             reg,
		decisions:       reg.CounterVec("decisions_total", "Policy decisions by mode."),
		providerCalls:   reg.CounterVec("provider_calls_total", "Provider calls started, by provider."),
		providerErrors:  reg.CounterVec("provider_errors_total", "Provider calls that returned an error, by provider."),
		cacheReplays:    reg.CounterVec("cache_replays_total", "Idempotent decide requests served from cache."),
		dedupHits:       reg.CounterVec("dedup_hits_total", "Idempotent decide requests deduplicated by idempotency key."),
		rateLimited:     reg.CounterVec("api_key_rate_limited_total", "Requests rejected by per-API-key rate limiting."),
		decisionLatency: reg.HistogramVec("decision_latency_seconds", "Policy decision latency in seconds.", nil),
		breakerState:    reg.GaugeVec("circuit_breaker_state", "Provider circuit breaker state (0 closed, 1 open)."),
	}
	m.cacheReplays.Add("", 0)
	m.dedupHits.Add("", 0)
	m.rateLimited.Add("", 0)
	return m
}

func (m *gatewayMetrics) incDecision(mode string)          { m.decisions.Inc(mode) }
func (m *gatewayMetrics) incProviderCall(provider string)  { m.providerCalls.Inc(provider) }
func (m *gatewayMetrics) incProviderError(provider string) { m.providerErrors.Inc(provider) }
func (m *gatewayMetrics) incCacheReplay() {
	m.cacheReplays.Inc("")
	m.dedupHits.Inc("")
}
func (m *gatewayMetrics) incRateLimited() { m.rateLimited.Inc("") }
func (m *gatewayMetrics) observeDecisionLatency(seconds float64) {
	m.decisionLatency.Observe("", seconds)
}
func (m *gatewayMetrics) setBreakerState(provider string, open bool) {
	if open {
		m.breakerState.Set(provider, 1)
		return
	}
	m.breakerState.Set(provider, 0)
}

var metricLabelKeys = map[string]string{
	"decisions_total":       "mode",
	"provider_calls_total":  "provider",
	"provider_errors_total": "provider",
	"circuit_breaker_state": "provider",
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(renderMetrics(g.metrics.reg)))
}

// renderMetrics renders the shared registry and rewrites the registry's generic
// "label" key into the Prometheus label name each gateway family has always
// used, keeping the /metrics exposition stable.
func renderMetrics(reg *metrics.Registry) string {
	var buf bytes.Buffer
	reg.Render(&buf)
	rendered := strings.TrimSuffix(buf.String(), "\n")
	if rendered == "" {
		return ""
	}
	var out strings.Builder
	for _, line := range strings.Split(rendered, "\n") {
		if !strings.HasPrefix(line, "#") && line != "" {
			name := line
			if i := strings.IndexAny(line, "{ "); i >= 0 {
				name = line[:i]
			}
			base := name
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				base = strings.TrimSuffix(base, suffix)
			}
			if key, ok := metricLabelKeys[base]; ok {
				line = strings.Replace(line, "{label=", "{"+key+"=", 1)
			}
		}
		out.WriteString(line)
		out.WriteByte('\n')
	}
	return out.String()
}
