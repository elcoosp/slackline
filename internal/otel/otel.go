package otel

import (
	"context"
	"sync"
	"time"
)

// DecisionReason is the key under which the policy decision reason is recorded in spans.
const DecisionReason = "policy.reason"

// DecisionMode is the key under which the policy decision mode is recorded in spans.
const DecisionMode = "policy.mode"

// SpanKeyDecision is the identifier for policy decision spans.
const SpanKeyDecision = "policy.decision"

// DecideLogEntry represents a logged policy decision for the decision log.
type DecideLogEntry struct {
	// ClientID is the idempotency key or task identifier
	ClientID string
	// Mode is the policy decision mode
	Mode string
	// Reason is the policy decision reason
	Reason string
	// Timestamp when the decision was made
	Timestamp int64
	// Remaining time at decision time
	Remaining time.Duration
}

// DecideLog is a simple in-memory decision log.
// In a full implementation, this would be backed by persistent storage with OpenTelemetry.
type DecideLog struct {
	mu      sync.Mutex
	entries []DecideLogEntry
}

// NewDecideLog creates a new decision log.
func NewDecideLog() *DecideLog {
	return &DecideLog{
		entries: make([]DecideLogEntry, 0),
	}
}

// Add adds a decision entry to the log.
func (dl *DecideLog) Add(entry DecideLogEntry) {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	dl.entries = append(dl.entries, entry)
}

// GetAll returns all decision entries in the log.
func (dl *DecideLog) GetAll() []DecideLogEntry {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	// Return a copy to avoid race conditions
	result := make([]DecideLogEntry, len(dl.entries))
	copy(result, dl.entries)
	return result
}

// Size returns the number of entries in the log.
func (dl *DecideLog) Size() int {
	dl.mu.Lock()
	defer dl.mu.Unlock()
	return len(dl.entries)
}

// DecideLogEntryFromContext extracts a DecideLogEntry from a context if present.
// This is a helper for middleware that records decisions.
func DecideLogEntryFromContext(ctx context.Context) (DecideLogEntry, bool) {
	// In a full implementation with OpenTelemetry, this would extract the entry
	// from span attributes or context values.
	// For now, return a zero-value entry with ok=false.
	return DecideLogEntry{}, false
}

// ContextWithDecisionLog returns a context that carries the decision log.
// This allows middleware to record decisions as they happen.
func ContextWithDecisionLog(ctx context.Context, dl *DecideLog) context.Context {
	return context.WithValue(ctx, "decision_log", dl)
}

// DecisionLogFromContext returns the decision log from a context, if present.
func DecisionLogFromContext(ctx context.Context) *DecideLog {
	v := ctx.Value("decision_log")
	if dl, ok := v.(*DecideLog); ok {
		return dl
	}
	return nil
}
