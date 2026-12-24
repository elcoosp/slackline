package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/explain"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/types"
)

func runDemo(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	journalPath := fs.String("journal", "bench/demo/journal.wal", "where the demo journal is written")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(*journalPath), 0o755); err != nil {
		return err
	}
	if err := os.Remove(*journalPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	j, err := journal.Open(*journalPath, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		return err
	}

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := clock.NewVirtual(now)
	p := policy.New()
	task := types.Task{ID: "task-001", Tenant: "tenant-a", Deadline: now.Add(2 * time.Second), ExpectedSteps: 3}
	call := types.Call{TaskID: "task-001", Step: 1, IdempotencyKey: "idem-001", Deferrable: true}
	est := types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true}

	dec := p.Decide(c.Now(), task, call, est)
	fmt.Fprintf(stdout, "step=1 now=%s mode=%s rescue_at=%s reason=%q\n", c.Now().Format(time.RFC3339Nano), dec.Mode, dec.RescueAt.Format(time.RFC3339Nano), dec.Reason)
	if _, err := j.AppendSync(journal.Record{
		Type: journal.TypeIntent, At: c.Now().UnixNano(), IdempotencyKey: call.IdempotencyKey,
		TaskID: task.ID, ClientID: task.ID, Mode: dec.Mode.String(), Provider: "batch-sim", Reason: dec.Reason,
	}); err != nil {
		return err
	}
	c.Advance(dec.RescueAt.Sub(c.Now()))
	dec2 := p.Decide(c.Now(), task, call, est)
	fmt.Fprintf(stdout, "step=1 now=%s mode=%s rescue_at=%s reason=%q\n", c.Now().Format(time.RFC3339Nano), dec2.Mode, dec2.RescueAt.Format(time.RFC3339Nano), dec2.Reason)
	if _, err := j.Append(journal.Record{
		Type: journal.TypeResult, At: c.Now().UnixNano(), IdempotencyKey: call.IdempotencyKey,
		TaskID: task.ID, ClientID: task.ID, Mode: dec.Mode.String(), Provider: "batch-sim",
		Reason: dec.Reason, Cost: 0.01, Latency: int64(300 * time.Millisecond),
	}); err != nil {
		return err
	}
	if err := j.Close(); err != nil {
		return err
	}
	fmt.Fprintln(stdout, "--- explain task-001 ---")
	return explain.Task(*journalPath, "task-001", stdout)
}
