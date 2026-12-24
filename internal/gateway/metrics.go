package gateway

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
)

type metrics struct {
	mu             sync.Mutex
	decisions      map[string]uint64
	providerCalls  map[string]uint64
	providerErrors map[string]uint64
	cacheReplays   uint64
}

func newMetrics() *metrics {
	return &metrics{
		decisions:      make(map[string]uint64),
		providerCalls:  make(map[string]uint64),
		providerErrors: make(map[string]uint64),
	}
}

func (m *metrics) incDecision(mode string) {
	m.mu.Lock()
	m.decisions[mode]++
	m.mu.Unlock()
}

func (m *metrics) incProviderCall(provider string) {
	m.mu.Lock()
	m.providerCalls[provider]++
	m.mu.Unlock()
}

func (m *metrics) incProviderError(provider string) {
	m.mu.Lock()
	m.providerErrors[provider]++
	m.mu.Unlock()
}

func (m *metrics) incCacheReplay() {
	m.mu.Lock()
	m.cacheReplays++
	m.mu.Unlock()
}

type metricsSnapshot struct {
	decisions      map[string]uint64
	providerCalls  map[string]uint64
	providerErrors map[string]uint64
	cacheReplays   uint64
}

func (m *metrics) snapshot() metricsSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := func(src map[string]uint64) map[string]uint64 {
		dst := make(map[string]uint64, len(src))
		for k, v := range src {
			dst[k] = v
		}
		return dst
	}
	return metricsSnapshot{
		decisions:      cp(m.decisions),
		providerCalls:  cp(m.providerCalls),
		providerErrors: cp(m.providerErrors),
		cacheReplays:   m.cacheReplays,
	}
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	snap := g.metrics.snapshot()
	var b strings.Builder
	writeMetricFamily(&b, "decisions_total", "Policy decisions by mode.", "mode", snap.decisions)
	writeMetricFamily(&b, "provider_calls_total", "Provider calls started, by provider.", "provider", snap.providerCalls)
	writeMetricFamily(&b, "provider_errors_total", "Provider calls that returned an error, by provider.", "provider", snap.providerErrors)
	fmt.Fprintf(&b, "# HELP cache_replays_total Idempotent decide requests served from cache.\n")
	fmt.Fprintf(&b, "# TYPE cache_replays_total counter\n")
	fmt.Fprintf(&b, "cache_replays_total %d\n", snap.cacheReplays)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(b.String()))
}

func writeMetricFamily(b *strings.Builder, name, help, label string, values map[string]uint64) {
	fmt.Fprintf(b, "# HELP %s %s\n", name, help)
	fmt.Fprintf(b, "# TYPE %s counter\n", name)
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(b, "%s{%s=\"%s\"} %d\n", name, label, escapeLabel(k), values[k])
	}
}

func escapeLabel(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
