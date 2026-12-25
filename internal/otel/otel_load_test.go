package otel

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

type otlpMockCollector struct {
	mu          sync.Mutex
	requests    int
	spans       []*tracepb.Span
	serviceName string
	decodeErrs  []string
}

func (c *otlpMockCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/traces" {
		http.Error(w, "unexpected OTLP request", http.StatusNotFound)
		return
	}
	body, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	req := &collectortrace.ExportTraceServiceRequest{}
	if err := proto.Unmarshal(body, req); err != nil {
		c.mu.Lock()
		c.decodeErrs = append(c.decodeErrs, err.Error())
		c.mu.Unlock()
		http.Error(w, "bad protobuf", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	c.requests++
	for _, rs := range req.GetResourceSpans() {
		for _, attr := range rs.GetResource().GetAttributes() {
			if attr.GetKey() == "service.name" {
				c.serviceName = attr.GetValue().GetStringValue()
			}
		}
		for _, ss := range rs.GetScopeSpans() {
			c.spans = append(c.spans, ss.GetSpans()...)
		}
	}
	c.mu.Unlock()

	resp, err := proto.Marshal(&collectortrace.ExportTraceServiceResponse{})
	if err != nil {
		http.Error(w, "encode response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(resp)
}

func (c *otlpMockCollector) snapshot() (spans []*tracepb.Span, requests int, serviceName string, decodeErrs []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*tracepb.Span(nil), c.spans...), c.requests, c.serviceName, append([]string(nil), c.decodeErrs...)
}

// TestOTLPExporterDeliversAllDecisionSpansUnderLoad starts an in-process OTLP
// HTTP collector, emits 2000 decision spans from 32 concurrent goroutines
// through the real SDK batch exporter, and asserts that shutdown flushes every
// span with no backpressure-induced loss.
func TestOTLPExporterDeliversAllDecisionSpansUnderLoad(t *testing.T) {
	collector := &otlpMockCollector{}
	srv := httptest.NewServer(collector)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	tp, err := NewTracerProvider(ctx, SetupConfig{
		ServiceName:  "slackline-loadtest",
		OTLPEndpoint: srv.Listener.Addr().String(),
		Insecure:     true,
	})
	if err != nil {
		t.Fatalf("NewTracerProvider: %v", err)
	}
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

	const (
		total   = 2000
		workers = 32
	)
	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > total {
					return
				}
				entry := DecideLogEntry{
					TaskID:         fmt.Sprintf("task-%d", i),
					IdempotencyKey: fmt.Sprintf("idem-%d", i),
					Mode:           "realtime",
					Reason:         "budget sufficient for realtime",
					Timestamp:      time.Now().UnixNano(),
					Remaining:      900 * time.Millisecond,
					Provider:       "rt",
					Cost:           0.01,
				}
				_, span := StartDecisionSpan(context.Background(), entry)
				span.End()
			}
		}()
	}
	wg.Wait()

	if err := tp.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	spans, requests, serviceName, decodeErrs := collector.snapshot()
	if len(decodeErrs) > 0 {
		t.Fatalf("collector failed to decode %d requests: %v", len(decodeErrs), decodeErrs)
	}
	if requests == 0 {
		t.Fatal("mock collector received no OTLP requests")
	}
	if len(spans) != total {
		t.Fatalf("collector received %d spans, want %d (possible queue loss)", len(spans), total)
	}
	if serviceName != "slackline-loadtest" {
		t.Fatalf("service.name = %q, want slackline-loadtest", serviceName)
	}

	ids := make(map[string]struct{}, total)
	for _, span := range spans {
		if span.GetName() != SpanKeyDecision {
			t.Fatalf("span name = %q, want %q", span.GetName(), SpanKeyDecision)
		}
		attrs := make(map[string]string, len(span.GetAttributes()))
		for _, a := range span.GetAttributes() {
			attrs[a.GetKey()] = a.GetValue().GetStringValue()
		}
		for _, key := range []string{AttrDecisionMode, AttrDecisionReason, AttrTaskID, AttrIdempotencyKey, "slackline.provider"} {
			if attrs[key] == "" {
				t.Fatalf("span %s missing attribute %s: %v", span.GetSpanId(), key, attrs)
			}
		}
		ids[attrs[AttrTaskID]] = struct{}{}
	}
	if len(ids) != total {
		t.Fatalf("unique task IDs = %d, want %d", len(ids), total)
	}
}
