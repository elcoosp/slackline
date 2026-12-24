package policy

import (
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/types"
)

// Task with deadline far in the future, deferrable call
func TestDefaultPolicy_Decide_Realtime(t *testing.T) {
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	deadline := now.Add(5 * time.Second)
	task := types.Task{
		ID:            "task-001",
		Deadline:      deadline,
		ExpectedSteps: 3,
	}
	call := types.Call{
		TaskID:         "task-001",
		Step:           1,
		Deferrable:     false,
		IdempotencyKey: "idem-001",
	}

	policy := New()
	decision := policy.Decide(now, task, call, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	})

	if decision.Mode != types.Realtime {
		t.Errorf("Expected Realtime mode, got %v", decision.Mode)
	}
}

// Task with deadline far in the future, deferrable call with high budget
func TestDefaultPolicy_Decide_DeferrableBatch(t *testing.T) {
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	deadline := now.Add(5 * time.Second)
	task := types.Task{
		ID:            "task-002",
		Deadline:      deadline,
		ExpectedSteps: 3,
	}
	call := types.Call{
		TaskID:         "task-002",
		Step:           1,
		Deferrable:     true,
		IdempotencyKey: "idem-002",
	}

	policy := New()
	decision := policy.Decide(now, task, call, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond, // Low batch quantile
		Healthy:   true,
	})

	// With high budget and deferrable, should prefer Batch mode
	if decision.Mode != types.Batch {
		t.Errorf("Expected Batch mode for deferrable with high budget, got %v", decision.Mode)
	}
	if decision.RescueAt.IsZero() {
		t.Error("Expected non-zero RescueAt for deferrable Batch decision")
	}
}

// Task with deadline already passed
func TestDefaultPolicy_Decide_DeadlineExceeded(t *testing.T) {
	now := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	deadline := now.Add(-1 * time.Hour) // Deadline in the past
	task := types.Task{
		ID:            "task-003",
		Deadline:      deadline,
		ExpectedSteps: 3,
	}
	call := types.Call{
		TaskID:         "task-003",
		Step:           1,
		Deferrable:     false,
		IdempotencyKey: "idem-003",
	}

	policy := New()
	decision := policy.Decide(now, task, call, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	})

	if decision.Mode != types.Reject {
		t.Errorf("Expected Reject mode when deadline exceeded, got %v", decision.Mode)
	}
	if decision.Reason != "deadline exceeded" {
		t.Errorf("Expected 'deadline exceeded' reason, got %s", decision.Reason)
	}
}

// Task with tight deadline
func TestDefaultPolicy_Decide_InsufficientBudget(t *testing.T) {
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	deadline := now.Add(10 * time.Millisecond) // Very tight deadline
	task := types.Task{
		ID:            "task-004",
		Deadline:      deadline,
		ExpectedSteps: 5,
	}
	call := types.Call{
		TaskID:         "task-004",
		Step:           1,
		Deferrable:     false,
		IdempotencyKey: "idem-004",
	}

	policy := New()
	decision := policy.Decide(now, task, call, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	})

	// With a very tight deadline the policy rejects instead of silently degrading.
	if decision.Mode != types.Reject {
		t.Errorf("Expected Reject mode with tight deadline, got %v", decision.Mode)
	}
}
