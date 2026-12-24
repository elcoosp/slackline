package otel

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestDecisionLogIsBoundedRing(t *testing.T) {
	dl := NewDecideLog(3)
	for i := 0; i < 5; i++ {
		dl.Add(DecideLogEntry{IdempotencyKey: string(rune('a' + i)), Mode: "realtime", Reason: "r"})
	}
	if dl.Size() != 3 || dl.Capacity() != 3 {
		t.Fatalf("size=%d cap=%d, want 3/3", dl.Size(), dl.Capacity())
	}
	got := dl.Entries()
	want := []string{"c", "d", "e"}
	for i, w := range want {
		if got[i].IdempotencyKey != w {
			t.Fatalf("entries[%d] = %s, want %s", i, got[i].IdempotencyKey, w)
		}
	}
	if len(dl.GetAll()) != 3 {
		t.Fatalf("GetAll len = %d", len(dl.GetAll()))
	}
}

func TestTypedContextKeys(t *testing.T) {
	dl := NewDecideLog(4)
	entry := DecideLogEntry{IdempotencyKey: "k", Mode: "batch", Reason: "defer"}
	ctx := ContextWithDecisionLog(context.Background(), dl)
	ctx = ContextWithEntry(ctx, entry)
	if got := DecisionLogFromContext(ctx); got != dl {
		t.Fatal("decision log not found")
	}
	got, ok := DecideLogEntryFromContext(ctx)
	if !ok || got.IdempotencyKey != "k" || got.Mode != "batch" {
		t.Fatalf("entry = %+v ok=%v", got, ok)
	}
	if _, ok := DecideLogEntryFromContext(context.Background()); ok {
		t.Fatal("empty context returned an entry")
	}
	if DecisionLogFromContext(context.Background()) != nil {
		t.Fatal("empty context returned a log")
	}
}

func TestDecisionSpanCarriesAttributes(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(prev)

	entry := DecideLogEntry{
		TaskID: "task-1", IdempotencyKey: "idem-1",
		Mode: "batch", Reason: "deferrable, budget exceeds batch quantile",
		Timestamp: time.Now().UnixNano(), Remaining: 900 * time.Millisecond,
		Provider: "bt", Cost: 0.01,
	}
	ctx, span := StartDecisionSpan(context.Background(), entry)
	if e, ok := DecideLogEntryFromContext(ctx); !ok || e.IdempotencyKey != "idem-1" {
		t.Fatalf("entry not attached: %+v %v", e, ok)
	}
	span.End()
	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != SpanKeyDecision {
		t.Fatalf("spans = %+v", spans)
	}
	attrs := map[string]string{}
	for _, a := range spans[0].Attributes() {
		attrs[string(a.Key)] = a.Value.String()
	}
	if attrs[AttrDecisionMode] != "batch" || attrs[AttrDecisionReason] != entry.Reason || attrs[AttrTaskID] != "task-1" {
		t.Fatalf("attributes = %v", attrs)
	}
}

func TestNewTracerProviderStdoutExports(t *testing.T) {
	var buf bytes.Buffer
	tp, err := NewTracerProvider(context.Background(), SetupConfig{ServiceName: "test-svc", Stdout: true, Writer: &buf})
	if err != nil {
		t.Fatal(err)
	}
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	_, span := StartDecisionSpan(context.Background(), DecideLogEntry{IdempotencyKey: "k", Mode: "realtime", Reason: "budget sufficient"})
	span.End()
	if err := tp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	otel.SetTracerProvider(prev)
	out := buf.String()
	if !strings.Contains(out, SpanKeyDecision) || !strings.Contains(out, "test-svc") {
		t.Fatalf("stdout exporter output missing span/service:\n%s", out)
	}
}
