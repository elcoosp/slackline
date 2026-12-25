package types

import "time"

// Task represents a unit of work to be processed by the scheduler.
type Task struct {
	ID            string
	Tenant        string
	Deadline      time.Time
	ExpectedSteps int
}

// Call represents a single API call within a task.
type Call struct {
	TaskID         string
	Step           int
	IdempotencyKey string
	Deferrable     bool
	// Prompt is the input text forwarded to real provider adapters.
	Prompt string `json:"prompt,omitempty"`
}

// Mode represents the execution mode: Realtime, Batch or Reject.
type Mode uint8

const (
	// Realtime mode processes the call immediately for low latency.
	Realtime Mode = iota
	// Batch mode defers the call to batch processing for cheaper cost.
	Batch
	// Reject mode refuses the call because no mode can meet the deadline.
	Reject
)

// String returns the wire name of the mode. It is always a safe token
// (lowercase ASCII) so it can be placed in HTTP headers without sanitizing.
func (m Mode) String() string {
	switch m {
	case Realtime:
		return "realtime"
	case Batch:
		return "batch"
	case Reject:
		return "reject"
	default:
		return "unknown"
	}
}

// Decision represents the scheduler's decision for a call.
type Decision struct {
	Mode     Mode
	RescueAt time.Time // zero means no rescue
	Reason   string
}

// Estimates holds latency and health estimates for policy decisions.
type Estimates struct {
	// RealtimeQ is the realtime latency quantile at the configured quantile.
	RealtimeQ time.Duration
	// BatchQ is the batch latency quantile at the configured quantile.
	BatchQ time.Duration
	// Healthy indicates whether the realtime provider is healthy.
	Healthy bool
}

// Policy defines the interface for scheduling decisions.
type Policy interface {
	Decide(now time.Time, t Task, c Call, est Estimates) Decision
}
