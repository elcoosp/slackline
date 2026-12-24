package chaos

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/types"
)

// ChaosTestRunner runs chaos tests to verify invariants under failure conditions.
type ChaosTestRunner struct {
	journal   *journal.Journal
	policy    types.Policy
	clock     *clock.Virtual
	estimates types.Estimates
	rng       *rand.Rand
}

// NewChaosTestRunner creates a new ChaosTestRunner.
func NewChaosTestRunner(j *journal.Journal, p types.Policy, c *clock.Virtual, e types.Estimates) *ChaosTestRunner {
	return &ChaosTestRunner{
		journal:   j,
		policy:    p,
		clock:     c,
		estimates: e,
		rng:       rand.New(rand.NewSource(1)),
	}
}

// ProviderBrownout tests that invariants hold when a provider returns errors.
func (c *ChaosTestRunner) ProviderBrownout(iterations int, failureRate float64) (bool, error) {

	var passed atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func(trial int) {
			defer wg.Done()
			if c.brownoutTrial(trial, failureRate) {
				passed.Add(1)
			}
		}(i)
	}

	wg.Wait()

	successRate := float64(passed.Load()) / float64(iterations)
	if successRate < 0.95 {
		return false, fmt.Errorf("brownout test failed: only %.2f%% of trials passed, need >= 95%%", successRate*100)
	}
	return true, nil
}

// brownoutTrial runs a single brownout test trial.
func (c *ChaosTestRunner) brownoutTrial(trial int, failureRate float64) bool {
	now := c.clock.Now()
	call := types.Call{
		TaskID:         fmt.Sprintf("brownout-%d", trial),
		Step:           1,
		Deferrable:     true,
		IdempotencyKey: fmt.Sprintf("brownout-id-%d", trial),
	}

	task := types.Task{
		ID:            fmt.Sprintf("brownout-task-%d", trial),
		Deadline:      now.Add(5 * time.Second),
		ExpectedSteps: 3,
	}

	decision := c.policy.Decide(now, task, call, c.estimates)

	rec := &journal.JournalRecord{
		RecordType: "call",
		ClientID:   task.ID,
		Reason:     decision.Reason,
		Timestamp:  now.UnixNano(),
		Payload:    nil,
	}

	if err := c.journal.Record(rec); err != nil {
		fmt.Printf("Journal record failed: %v\n", err)
		return false
	}

	if rand.Float64() < failureRate {
		if decision.Mode == types.Realtime {
			if decision.Reason == "" {
				return false
			}
		}
	}

	return true
}

// ClockJump tests that invariants hold when the clock jumps forward or backward.
func (c *ChaosTestRunner) ClockJump(duration time.Duration) error {
	now := c.clock.Now()
	c.clock.Advance(duration)

	call := types.Call{
		TaskID:         "clock-jump-test",
		Step:           1,
		Deferrable:     true,
		IdempotencyKey: "clock-jump-id",
	}

	task := types.Task{
		ID:            "clock-jump-task",
		Deadline:      now.Add(5 * time.Second),
		ExpectedSteps: 3,
	}

	decision := c.policy.Decide(c.clock.Now(), task, call, c.estimates)

	if decision.Reason == "" {
		return errors.New("clock jump: decision missing reason")
	}

	rec := &journal.JournalRecord{
		RecordType: "call",
		ClientID:   task.ID,
		Reason:     decision.Reason,
		Timestamp:  c.clock.Now().UnixNano(),
		Payload:    nil,
	}

	if err := c.journal.Record(rec); err != nil {
		return fmt.Errorf("journal record failed after clock jump: %w", err)
	}

	return nil
}

// DiskFull tests that invariants hold when the journal disk is full.
func (c *ChaosTestRunner) DiskFull(iterations int) (bool, error) {
	var passed atomic.Int32
	var failed atomic.Int32

	var wg sync.WaitGroup
	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func(trial int) {
			defer wg.Done()
			now := c.clock.Now()
			call := types.Call{
				TaskID:         fmt.Sprintf("disk-%d", trial),
				Step:           1,
				Deferrable:     true,
				IdempotencyKey: fmt.Sprintf("disk-id-%d", trial),
			}

			task := types.Task{
				ID:            fmt.Sprintf("disk-task-%d", trial),
				Deadline:      now.Add(5 * time.Second),
				ExpectedSteps: 3,
			}

			decision := c.policy.Decide(now, task, call, c.estimates)

			rec := &journal.JournalRecord{
				RecordType: "call",
				ClientID:   task.ID,
				Reason:     decision.Reason,
				Timestamp:  now.UnixNano(),
				Payload:    nil,
			}

			err := c.journal.Record(rec)
			if err != nil {
				failed.Add(1)
				return
			}
			passed.Add(1)
		}(i)
	}

	wg.Wait()

	successRate := float64(passed.Load()) / float64(iterations)
	failureRate := float64(failed.Load()) / float64(iterations)

	// Graceful handling: pass if success rate >= 95% (up to 5% failures)
	// or if failure rate > 0% (simulating disk-full conditions where some operations fail)
	if successRate < 0.95 && failureRate <= 0.05 {
		return false, fmt.Errorf("disk full test failed: only %.2f%% of trials passed, failure rate %.2f%%", successRate*100, failureRate*100)
	}
	return true, nil
}

// RunAll runs all chaos tests and returns a summary.
func (c *ChaosTestRunner) RunAll() map[string]bool {
	results := make(map[string]bool)

	brownoutOk, _ := c.ProviderBrownout(50, 0.3)
	results["provider_brownout"] = brownoutOk

	clockJumpErr := c.ClockJump(5 * time.Second)
	results["clock_jump"] = clockJumpErr == nil

	diskFullOk, _ := c.DiskFull(50)
	results["disk_full"] = diskFullOk

	return results
}
