package main

import (
	"log"
	"os"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/types"
)

// Entry point demonstrating the deterministic virtual clock and default policy.
// This simulates a replayable workflow for testing the scheduling pipeline.
func main() {
	// Initialize a deterministic clock starting from a known time
	now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	c := clock.NewVirtual(now)
	log.Println("Clock initialized at:", c.Now())

	// Advance the clock through a simulation timeline
	c.Advance(100 * time.Millisecond)
	log.Println("After 100ms advance:", c.Now())

	c.Advance(200 * time.Millisecond)
	log.Println("After 200ms advance:", c.Now())

	// Create a default policy instance
	p := policy.Default()
	if p == nil {
		log.Fatal("Failed to create default policy")
	}
	log.Println("Default policy created successfully")

	// Define sample task and call for policy decision
	deadline := now.Add(2 * time.Second)
	task := types.Task{
		ID:            "task-001",
		Tenant:        "tenant-a",
		Deadline:      deadline,
		ExpectedSteps: 5,
	}

	call := types.Call{
		TaskID:         "task-001",
		Step:           1,
		IdempotencyKey: "idem-001",
		Deferrable:     true,
	}

	// Make a policy decision
	decision := p.Decide(c.Now(), task, call, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	})

	log.Printf("Policy decision: Mode=%v, Reason=%s", decision.Mode, decision.Reason)
	if decision.RescueAt != (time.Time{}) {
		log.Printf("Rescue at: %s", decision.RescueAt)
	}

	// Demonstrate replayability - advance clock and make same decision
	c.Advance(100 * time.Millisecond)
	decision2 := p.Decide(c.Now(), task, call, types.Estimates{
		RealtimeQ: 50 * time.Millisecond,
		BatchQ:    500 * time.Millisecond,
		Healthy:   true,
	})

	log.Printf("After clock advance - Policy decision: Mode=%v, Reason=%s", decision2.Mode, decision2.Reason)

	// Check determinism
	if decision.Mode == decision2.Mode {
		log.Println("PASS: Policy decisions are deterministic across clock advances")
	} else {
		log.Println("FAIL: Policy decisions differ across clock advances - expected for time-dependent decisions")
	}

	// Exit with appropriate code
	if decision.Mode != decision2.Mode {
		os.Exit(1)
	}
	log.Println("Scheduler demo completed successfully")
}
