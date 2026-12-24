// Package otel wires slackline decisions into OpenTelemetry traces and keeps a
// bounded, typed decision log for explainability.
package otel

import (
	"context"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Attribute keys used on decision spans.
const (
	AttrDecisionReason = "policy.reason"
	AttrDecisionMode   = "policy.mode"
	AttrDecisionBudget = "policy.budget_ns"
	AttrTaskID         = "slackline.task_id"
	AttrIdempotencyKey = "slackline.idempotency_key"
	SpanKeyDecision    = "slackline.decision"
)

const instrumentationName = "github.com/elcoosp/slackline/internal/otel"

type ctxKey int

const (
	decisionLogKey ctxKey = iota
	entryKey
)

// DecideLogEntry is one logged policy decision.
type DecideLogEntry struct {
	TaskID         string        `json:"task_id,omitempty"`
	IdempotencyKey string        `json:"idempotency_key,omitempty"`
	Mode           string        `json:"mode"`
	Reason         string        `json:"reason"`
	Timestamp      int64         `json:"timestamp_unix_nano"`
	Remaining      time.Duration `json:"remaining_ns,omitempty"`
	Provider       string        `json:"provider,omitempty"`
	Cost           float64       `json:"cost,omitempty"`
}

// DecideLog is a bounded in-memory ring of decisions.
type DecideLog struct {
	mu       sync.Mutex
	capacity int
	entries  []DecideLogEntry
	next     int
	full     bool
}

// NewDecideLog creates a ring holding at most capacity entries (default 1024).
func NewDecideLog(capacity int) *DecideLog {
	if capacity <= 0 {
		capacity = 1024
	}
	return &DecideLog{capacity: capacity, entries: make([]DecideLogEntry, 0, capacity)}
}

// Add records a decision, evicting the oldest when full.
func (dl *DecideLog) Add(e DecideLogEntry) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	if len(dl.entries) < dl.capacity {
		dl.entries = append(dl.entries, e)
		return
	}
	dl.entries[dl.next] = e
	dl.next = (dl.next + 1) % dl.capacity
	dl.full = true
}

// Entries returns a chronological copy of the log.
func (dl *DecideLog) Entries() []DecideLogEntry {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	out := make([]DecideLogEntry, 0, len(dl.entries))
	if dl.full {
		out = append(out, dl.entries[dl.next:]...)
		out = append(out, dl.entries[:dl.next]...)
		return out
	}
	return append(out, dl.entries...)
}

// GetAll is an alias of Entries.
func (dl *DecideLog) GetAll() []DecideLogEntry { return dl.Entries() }

// Size returns the number of retained entries.
func (dl *DecideLog) Size() int {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return len(dl.entries)
}

// Capacity returns the ring capacity.
func (dl *DecideLog) Capacity() int { return dl.capacity }

// ContextWithDecisionLog attaches a decision log using a typed key.
func ContextWithDecisionLog(ctx context.Context, dl *DecideLog) context.Context {
	return context.WithValue(ctx, decisionLogKey, dl)
}

// DecisionLogFromContext extracts the decision log, if any.
func DecisionLogFromContext(ctx context.Context) *DecideLog {
	dl, _ := ctx.Value(decisionLogKey).(*DecideLog)
	return dl
}

// ContextWithEntry attaches a decision entry using a typed key.
func ContextWithEntry(ctx context.Context, e DecideLogEntry) context.Context {
	return context.WithValue(ctx, entryKey, e)
}

// DecideLogEntryFromContext extracts the decision entry, if any.
func DecideLogEntryFromContext(ctx context.Context) (DecideLogEntry, bool) {
	e, ok := ctx.Value(entryKey).(DecideLogEntry)
	return e, ok
}

// StartDecisionSpan starts a span named SpanKeyDecision with decision attributes.
func StartDecisionSpan(ctx context.Context, e DecideLogEntry) (context.Context, trace.Span) {
	tracer := otel.GetTracerProvider().Tracer(instrumentationName)
	ctx, span := tracer.Start(ctx, SpanKeyDecision, trace.WithSpanKind(trace.SpanKindInternal))
	attrs := []attribute.KeyValue{
		attribute.String(AttrDecisionMode, e.Mode),
		attribute.String(AttrDecisionReason, e.Reason),
		attribute.Int64(AttrDecisionBudget, int64(e.Remaining)),
		attribute.String(AttrTaskID, e.TaskID),
		attribute.String(AttrIdempotencyKey, e.IdempotencyKey),
	}
	if e.Provider != "" {
		attrs = append(attrs, attribute.String("slackline.provider", e.Provider))
	}
	if e.Cost != 0 {
		attrs = append(attrs, attribute.Float64("slackline.cost", e.Cost))
	}
	span.SetAttributes(attrs...)
	ctx = ContextWithEntry(ctx, e)
	return ctx, span
}

// SetupConfig configures NewTracerProvider.
type SetupConfig struct {
	ServiceName  string
	Stdout       bool
	Writer       io.Writer
	OTLPEndpoint string
	Insecure     bool
	SampleRatio  float64
}

// NewTracerProvider builds a real SDK tracer provider with the enabled
// exporters (stdout and/or OTLP HTTP). Call Shutdown on the provider when done.
func NewTracerProvider(ctx context.Context, cfg SetupConfig) (*sdktrace.TracerProvider, error) {
	if cfg.ServiceName == "" {
		cfg.ServiceName = "slackline"
	}
	res := resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(cfg.ServiceName))
	opts := []sdktrace.TracerProviderOption{sdktrace.WithResource(res)}
	if cfg.SampleRatio > 0 && cfg.SampleRatio < 1 {
		opts = append(opts, sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))))
	}
	if cfg.Stdout {
		w := cfg.Writer
		if w == nil {
			w = os.Stdout
		}
		exp, err := stdouttrace.New(stdouttrace.WithWriter(w))
		if err != nil {
			return nil, fmt.Errorf("otel stdout exporter: %w", err)
		}
		opts = append(opts, sdktrace.WithBatcher(exp))
	}
	if cfg.OTLPEndpoint != "" {
		expOpts := []otlptracehttp.Option{otlptracehttp.WithEndpoint(cfg.OTLPEndpoint)}
		if cfg.Insecure {
			expOpts = append(expOpts, otlptracehttp.WithInsecure())
		}
		exp, err := otlptracehttp.New(ctx, expOpts...)
		if err != nil {
			return nil, fmt.Errorf("otel otlp exporter: %w", err)
		}
		opts = append(opts, sdktrace.WithBatcher(exp))
	}
	return sdktrace.NewTracerProvider(opts...), nil
}
