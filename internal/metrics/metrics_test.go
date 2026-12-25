package metrics

import (
	"bytes"
	"math"
	"strings"
	"sync"
	"testing"
)

func TestCounterVecSingleAndNamedLabels(t *testing.T) {
	r := NewRegistry()
	c := r.CounterVec("decisions_total", "Policy decisions by mode.")
	if again := r.CounterVec("decisions_total", "ignored"); again != c {
		t.Fatal("CounterVec did not return the same family for a repeated name")
	}

	c.Inc("realtime")
	c.Inc("realtime")
	c.Add("batch", 3.5)
	if got := c.Value("realtime"); got != 2 {
		t.Fatalf("Value(realtime) = %v, want 2", got)
	}
	if got := c.Value("batch"); got != 3.5 {
		t.Fatalf("Value(batch) = %v, want 3.5", got)
	}
	if got := c.Value("missing"); got != 0 {
		t.Fatalf("Value(missing) = %v, want 0", got)
	}

	labels := map[string]string{"mode": "realtime", "provider": "rt"}
	c.AddLabels(labels, 4)
	c.AddLabels(labels, 1)
	if got := c.ValueLabels(labels); got != 5 {
		t.Fatalf("ValueLabels = %v, want 5", got)
	}
	if got := c.ValueLabels(map[string]string{"provider": "rt", "mode": "realtime"}); got != 5 {
		t.Fatalf("ValueLabels key order changed the series: %v", got)
	}
}

func TestGaugeVecSetAndOverwrite(t *testing.T) {
	r := NewRegistry()
	g := r.GaugeVec("rate_limit_remaining", "Remaining provider tokens.")
	if again := r.GaugeVec("rate_limit_remaining", "ignored"); again != g {
		t.Fatal("GaugeVec did not return the same family for a repeated name")
	}
	if got := g.Value("rt"); got != 0 {
		t.Fatalf("unset gauge = %v, want 0", got)
	}
	g.Set("rt", 10)
	g.Set("rt", 3)
	if got := g.Value("rt"); got != 3 {
		t.Fatalf("gauge = %v, want 3", got)
	}

	labels := map[string]string{"provider": "rt"}
	g.SetLabels(labels, 7)
	if got := g.ValueLabels(labels); got != 7 {
		t.Fatalf("gauge labels = %v, want 7", got)
	}
}

func TestHistogramQuantile(t *testing.T) {
	r := NewRegistry()
	h := r.HistogramVec("decision_latency_seconds", "Decision latency.", []float64{0.1, 0.5, 1, 5})
	if again := r.HistogramVec("decision_latency_seconds", "ignored", nil); again != h {
		t.Fatal("HistogramVec did not return the same family for a repeated name")
	}
	for _, v := range []float64{0.05, 0.05, 0.2, 0.4, 0.4, 0.4, 0.9, 2.0} {
		h.Observe("realtime", v)
	}
	if got := h.Count("realtime"); got != 8 {
		t.Fatalf("Count = %d, want 8", got)
	}
	if got := h.Quantile("realtime", 0.25); math.Abs(got-0.1) > 1e-9 {
		t.Fatalf("p25 = %v, want 0.1", got)
	}
	if got := h.Quantile("realtime", 0.5); math.Abs(got-0.3) > 1e-9 {
		t.Fatalf("p50 = %v, want 0.3", got)
	}
	got := h.Quantile("realtime", 0.99)
	if got <= 1 || got > 5 {
		t.Fatalf("p99 = %v, want within (1, 5]", got)
	}
	if want := 1 + 0.92*(5-1); math.Abs(got-want) > 1e-9 {
		t.Fatalf("p99 = %v, want %v", got, want)
	}
	if got := h.Quantile("missing", 0.5); got != 0 {
		t.Fatalf("missing quantile = %v, want 0", got)
	}
	if got := h.Count("missing"); got != 0 {
		t.Fatalf("missing count = %d, want 0", got)
	}
}

func TestHistogramNamedLabels(t *testing.T) {
	r := NewRegistry()
	h := r.HistogramVec("decision_latency_seconds", "Decision latency.", []float64{0.25, 1})
	labels := map[string]string{"mode": "realtime"}
	h.ObserveLabels(labels, 0.1)
	h.ObserveLabels(map[string]string{"mode": "batch"}, 0.75)
	if got := h.CountLabels(labels); got != 1 {
		t.Fatalf("realtime count = %d, want 1", got)
	}
	if got := h.QuantileLabels(labels, 0.5); math.Abs(got-0.125) > 1e-9 {
		t.Fatalf("realtime p50 = %v, want 0.125", got)
	}
	if got := h.CountLabels(map[string]string{"mode": "batch"}); got != 1 {
		t.Fatalf("batch count = %d, want 1", got)
	}
	if got := h.Count("batch"); got != 0 {
		t.Fatalf("single-label lookup leaked into named-label series: %d", got)
	}
}

func TestHistogramIgnoresInvalidObservations(t *testing.T) {
	r := NewRegistry()
	h := r.HistogramVec("h", "help", []float64{0.1, 1})
	h.Observe("x", math.NaN())
	h.Observe("x", -1)
	h.Observe("x", -0.001)
	if got := h.Count("x"); got != 0 {
		t.Fatalf("Count = %d, want 0", got)
	}
	if got := h.Quantile("x", 0.5); got != 0 {
		t.Fatalf("Quantile = %v, want 0", got)
	}
	var buf bytes.Buffer
	r.Render(&buf)
	if strings.Contains(buf.String(), "h_bucket") {
		t.Fatalf("invalid observations rendered a series:\n%s", buf.String())
	}
}

func TestHistogramSortsBucketsAndClampsQuantile(t *testing.T) {
	r := NewRegistry()
	h := r.HistogramVec("latency_seconds", "Latency.", []float64{1, 0.1, 0.5})
	h.Observe("op", 0.2)
	var buf bytes.Buffer
	r.Render(&buf)
	out := buf.String()
	for _, want := range []string{
		`latency_seconds_bucket{label="op",le="0.1"} 0`,
		`latency_seconds_bucket{label="op",le="0.5"} 1`,
		`latency_seconds_bucket{label="op",le="1"} 1`,
		`latency_seconds_bucket{label="op",le="+Inf"} 1`,
		`latency_seconds_sum{label="op"} 0.2`,
		`latency_seconds_count{label="op"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("render missing %q:\n%s", want, out)
		}
	}

	over := r.HistogramVec("over_seconds", "Over.", []float64{1})
	over.Observe("op", 100)
	if got := over.Quantile("op", 0.99); got != 1 {
		t.Fatalf("quantile above last bucket = %v, want last bound 1", got)
	}
}

func TestHistogramDefaultBuckets(t *testing.T) {
	r := NewRegistry()
	h := r.HistogramVec("default_seconds", "Default buckets.", nil)
	h.Observe("op", 0.001)
	if got := h.Count("op"); got != 1 {
		t.Fatalf("Count = %d, want 1", got)
	}
	var buf bytes.Buffer
	r.Render(&buf)
	out := buf.String()
	for _, want := range []string{`le="0.001"`, `le="10"`, `le="+Inf"`} {
		if !strings.Contains(out, want) {
			t.Fatalf("default bucket %q missing:\n%s", want, out)
		}
	}
}

func TestRenderDeterministicAndOrdered(t *testing.T) {
	r := NewRegistry()
	r.CounterVec("zeta_total", "Zeta counter.").AddLabels(map[string]string{"mode": "batch", "provider": "bt"}, 2)
	r.CounterVec("alpha_total", "Alpha counter.").Add(`a"b\c`+"\nd", 1)
	r.GaugeVec("gauge_metric", "A gauge.").Set("second", 2)
	r.GaugeVec("gauge_metric", "A gauge.").Set("first", 1)
	h := r.HistogramVec("latency_seconds", "Latency.", []float64{0.1, 1})
	h.ObserveLabels(map[string]string{"mode": "batch", "provider": "bt"}, 0.05)
	h.Observe("realtime", 0.5)

	var first, second bytes.Buffer
	r.Render(&first)
	r.Render(&second)
	if first.String() != second.String() {
		t.Fatalf("Render is not deterministic:\n--- first ---\n%s--- second ---\n%s", first.String(), second.String())
	}

	want := `# HELP alpha_total Alpha counter.
# TYPE alpha_total counter
alpha_total{label="a\"b\\c\nd"} 1
# HELP zeta_total Zeta counter.
# TYPE zeta_total counter
zeta_total{mode="batch",provider="bt"} 2
# HELP gauge_metric A gauge.
# TYPE gauge_metric gauge
gauge_metric{label="first"} 1
gauge_metric{label="second"} 2
# HELP latency_seconds Latency.
# TYPE latency_seconds histogram
latency_seconds_bucket{label="realtime",le="0.1"} 0
latency_seconds_bucket{label="realtime",le="1"} 1
latency_seconds_bucket{label="realtime",le="+Inf"} 1
latency_seconds_sum{label="realtime"} 0.5
latency_seconds_count{label="realtime"} 1
latency_seconds_bucket{mode="batch",provider="bt",le="0.1"} 1
latency_seconds_bucket{mode="batch",provider="bt",le="1"} 1
latency_seconds_bucket{mode="batch",provider="bt",le="+Inf"} 1
latency_seconds_sum{mode="batch",provider="bt"} 0.05
latency_seconds_count{mode="batch",provider="bt"} 1
`
	if first.String() != want {
		t.Fatalf("Render output mismatch:\n--- got ---\n%s--- want ---\n%s", first.String(), want)
	}
}

func TestRenderEmptyRegistry(t *testing.T) {
	var buf bytes.Buffer
	NewRegistry().Render(&buf)
	if buf.Len() != 0 {
		t.Fatalf("empty registry rendered %q", buf.String())
	}
}

func TestRegistryConcurrentUpdatesAndRender(t *testing.T) {
	r := NewRegistry()
	c := r.CounterVec("decisions_total", "Decisions.")
	g := r.GaugeVec("circuit_breaker_state", "Breaker state.")
	h := r.HistogramVec("decision_latency_seconds", "Latency.", []float64{0.01, 0.1, 1})

	const workers = 8
	const iterations = 100
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			labels := map[string]string{"mode": "realtime", "worker": string(rune('a' + w))}
			for i := 0; i < iterations; i++ {
				c.AddLabels(labels, 1)
				g.SetLabels(labels, float64(i))
				h.ObserveLabels(labels, 0.05)
				var buf bytes.Buffer
				r.Render(&buf)
			}
		}(w)
	}
	wg.Wait()

	for w := 0; w < workers; w++ {
		labels := map[string]string{"mode": "realtime", "worker": string(rune('a' + w))}
		if got := c.ValueLabels(labels); got != iterations {
			t.Fatalf("worker %d counter = %v, want %d", w, got, iterations)
		}
		if got := h.CountLabels(labels); got != iterations {
			t.Fatalf("worker %d histogram count = %d, want %d", w, got, iterations)
		}
		if got := g.ValueLabels(labels); got != iterations-1 {
			t.Fatalf("worker %d gauge = %v, want %d", w, got, iterations-1)
		}
	}
}
