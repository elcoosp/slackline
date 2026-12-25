// Package metrics is a small Prometheus-text-compatible registry used by the
// gateway, providers and journal without adding a client dependency.
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// DefaultBuckets are histogram bounds in seconds.
var DefaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// Registry holds named metric families.
type Registry struct {
	mu       sync.Mutex
	counters map[string]*CounterVec
	gauges   map[string]*GaugeVec
	histos   map[string]*HistogramVec
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		counters: make(map[string]*CounterVec),
		gauges:   make(map[string]*GaugeVec),
		histos:   make(map[string]*HistogramVec),
	}
}

// CounterVec returns (creating if needed) a counter family.
func (r *Registry) CounterVec(name, help string) *CounterVec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &CounterVec{name: name, help: help, values: make(map[string]float64)}
	r.counters[name] = c
	return c
}

// GaugeVec returns (creating if needed) a gauge family.
func (r *Registry) GaugeVec(name, help string) *GaugeVec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g, ok := r.gauges[name]; ok {
		return g
	}
	g := &GaugeVec{name: name, help: help, values: make(map[string]float64)}
	r.gauges[name] = g
	return g
}

// HistogramVec returns (creating if needed) a histogram family.
func (r *Registry) HistogramVec(name, help string, buckets []float64) *HistogramVec {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.histos[name]; ok {
		return h
	}
	if len(buckets) == 0 {
		buckets = DefaultBuckets
	}
	bs := append([]float64(nil), buckets...)
	sort.Float64s(bs)
	h := &HistogramVec{name: name, help: help, buckets: bs, series: make(map[string]*histogram)}
	r.histos[name] = h
	return h
}

// CounterVec is a monotonically increasing counter per label value.
type CounterVec struct {
	name   string
	help   string
	mu     sync.Mutex
	values map[string]float64
}

// Inc adds one to the series for label.
func (c *CounterVec) Inc(label string) { c.Add(label, 1) }

// Add adds v to the series for label.
func (c *CounterVec) Add(label string, v float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[label] += v
}

// Value returns the current value for label.
func (c *CounterVec) Value(label string) float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.values[label]
}

// GaugeVec is a settable value per label.
type GaugeVec struct {
	name   string
	help   string
	mu     sync.Mutex
	values map[string]float64
}

// Set sets the series for label.
func (g *GaugeVec) Set(label string, v float64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.values[label] = v
}

// Value returns the current gauge value for label.
func (g *GaugeVec) Value(label string) float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.values[label]
}

type histogram struct {
	buckets []uint64 // cumulative counts aligned with bounds
	count   uint64
	sum     float64
}

// HistogramVec records observations per label using Prometheus buckets.
type HistogramVec struct {
	name    string
	help    string
	buckets []float64
	mu      sync.Mutex
	series  map[string]*histogram
}

// Observe records v (seconds) for label.
func (h *HistogramVec) Observe(label string, v float64) {
	if math.IsNaN(v) || v < 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.series[label]
	if s == nil {
		s = &histogram{buckets: make([]uint64, len(h.buckets))}
		h.series[label] = s
	}
	s.count++
	s.sum += v
	for i, bound := range h.buckets {
		if v <= bound {
			s.buckets[i]++
		}
	}
}

// Quantile returns the estimated q-quantile for label from the bucket counts.
func (h *HistogramVec) Quantile(label string, q float64) float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.series[label]
	if s == nil || s.count == 0 {
		return 0
	}
	rank := q * float64(s.count)
	var prevBound float64
	var prevCum uint64
	for i, bound := range h.buckets {
		cum := s.buckets[i]
		if float64(cum) >= rank {
			if cum == 0 {
				return bound
			}
			frac := (rank - float64(prevCum)) / float64(cum-prevCum)
			return prevBound + frac*(bound-prevBound)
		}
		prevBound = bound
		prevCum = cum
	}
	return h.buckets[len(h.buckets)-1]
}

// Count returns the number of observations for label.
func (h *HistogramVec) Count(label string) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s := h.series[label]; s != nil {
		return s.count
	}
	return 0
}

// Render writes every metric family in Prometheus text exposition format.
func (r *Registry) Render(w io.Writer) {
	r.mu.Lock()
	cNames := make([]string, 0, len(r.counters))
	for n := range r.counters {
		cNames = append(cNames, n)
	}
	gNames := make([]string, 0, len(r.gauges))
	for n := range r.gauges {
		gNames = append(gNames, n)
	}
	hNames := make([]string, 0, len(r.histos))
	for n := range r.histos {
		hNames = append(hNames, n)
	}
	sort.Strings(cNames)
	sort.Strings(gNames)
	sort.Strings(hNames)
	counters := make([]*CounterVec, 0, len(cNames))
	for _, n := range cNames {
		counters = append(counters, r.counters[n])
	}
	gauges := make([]*GaugeVec, 0, len(gNames))
	for _, n := range gNames {
		gauges = append(gauges, r.gauges[n])
	}
	histos := make([]*HistogramVec, 0, len(hNames))
	for _, n := range hNames {
		histos = append(histos, r.histos[n])
	}
	r.mu.Unlock()

	for _, c := range counters {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", c.name, c.help, c.name)
		for _, label := range c.sortedLabels() {
			fmt.Fprintf(w, "%s%s %s\n", c.name, labels(label), formatFloat(c.Value(label)))
		}
	}
	for _, g := range gauges {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", g.name, g.help, g.name)
		for _, label := range g.sortedLabels() {
			fmt.Fprintf(w, "%s%s %s\n", g.name, labels(label), formatFloat(g.Value(label)))
		}
	}
	for _, h := range histos {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
		h.mu.Lock()
		labelsList := make([]string, 0, len(h.series))
		for label := range h.series {
			labelsList = append(labelsList, label)
		}
		sort.Strings(labelsList)
		for _, label := range labelsList {
			s := h.series[label]
			base := labels(label)
			for i, bound := range h.buckets {
				fmt.Fprintf(w, "%s_bucket%s %d\n", h.name, mergeLabel(base, "le", formatFloat(bound)), s.buckets[i])
			}
			fmt.Fprintf(w, "%s_bucket%s %d\n", h.name, mergeLabel(base, "le", "+Inf"), s.count)
			fmt.Fprintf(w, "%s_sum%s %s\n", h.name, base, formatFloat(s.sum))
			fmt.Fprintf(w, "%s_count%s %d\n", h.name, base, s.count)
		}
		h.mu.Unlock()
	}
}

func (c *CounterVec) sortedLabels() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.values))
	for k := range c.values {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (g *GaugeVec) sortedLabels() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]string, 0, len(g.values))
	for k := range g.values {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func labels(label string) string {
	if label == "" {
		return ""
	}
	return fmt.Sprintf(`{label=%s}`, strconv.Quote(label))
}

func mergeLabel(existing, key, value string) string {
	if existing == "" {
		return fmt.Sprintf(`{%s=%s}`, key, strconv.Quote(value))
	}
	inner := strings.TrimSuffix(strings.TrimPrefix(existing, "{"), "}")
	return fmt.Sprintf(`{%s,%s=%s}`, inner, key, strconv.Quote(value))
}

func formatFloat(v float64) string {
	if v == math.Trunc(v) && math.Abs(v) < 1e15 {
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}
