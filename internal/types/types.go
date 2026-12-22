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
}

// Mode represents the execution mode: Realtime or Batch.
type Mode uint8

const (
	// Realtime mode processes the call immediately for low latency.
	Realtime Mode = iota
	// Batch mode defers the call to batch processing for cheaper cost.
	Batch
)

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
