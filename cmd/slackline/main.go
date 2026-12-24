// Command slackline exposes the deterministic demo, the journal explainer and
// the version banner.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/explain"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/types"
)

const version = "0.1.0"

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "slackline:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		usage(stderr)
		return fmt.Errorf("missing command")
	}
	switch args[0] {
	case "demo":
		return demo(stdout)
	case "explain":
		fs := flag.NewFlagSet("explain", flag.ContinueOnError)
		fs.SetOutput(stderr)
		journalPath := fs.String("journal", "journal.wal", "path to the journal WAL")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 1 {
			return fmt.Errorf("usage: slackline explain [-journal path] <task>")
		}
		return explain.Task(*journalPath, fs.Arg(0), stdout)
	case "sweep":
		return runSweep(args[1:], stdout, stderr)
	case "bench":
		return runBench(args[1:], stdout, stderr)
	case "version":
		fmt.Fprintln(stdout, "slackline", version)
		return nil
	default:
		usage(stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "usage: slackline <command> [flags]")
	fmt.Fprintln(w, "  demo                                run the deterministic policy demo")
	fmt.Fprintln(w, "  explain [-journal path] <task>      explain a task from the journal")
	fmt.Fprintln(w, "  sweep [-out dir] [-seeds n]         run the simulator sweep and write Pareto figures")
	fmt.Fprintln(w, "  bench [-out file] [-n iters]        measure throughput/latency and write bench/ledger.jsonl")
	fmt.Fprintln(w, "  version                             print the version")
}

func demo(w io.Writer) error {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := clock.NewVirtual(now)
	p := policy.New()
	task := types.Task{ID: "task-001", Tenant: "tenant-a", Deadline: now.Add(2 * time.Second), ExpectedSteps: 3}
	call := types.Call{TaskID: "task-001", Step: 1, IdempotencyKey: "idem-001", Deferrable: true}
	est := types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true}

	dec := p.Decide(c.Now(), task, call, est)
	fmt.Fprintf(w, "step=1 now=%s mode=%s rescue_at=%s reason=%q\n", c.Now().Format(time.RFC3339Nano), dec.Mode, dec.RescueAt.Format(time.RFC3339Nano), dec.Reason)
	c.Advance(dec.RescueAt.Sub(c.Now()))
	dec2 := p.Decide(c.Now(), task, call, est)
	fmt.Fprintf(w, "step=1 now=%s mode=%s rescue_at=%s reason=%q\n", c.Now().Format(time.RFC3339Nano), dec2.Mode, dec2.RescueAt.Format(time.RFC3339Nano), dec2.Reason)
	return nil
}
