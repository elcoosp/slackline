// Command slackline exposes the deterministic demo, the journal explainer and
// the version banner.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/elcoosp/slackline/internal/explain"
)

const version = "0.1.1"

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
		return runDemo(args[1:], stdout, stderr)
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
	case "reconcile":
		return runReconcile(args[1:], stdout, stderr)
	case "sweep":
		return runSweep(args[1:], stdout, stderr)
	case "bench":
		return runBench(args[1:], stdout, stderr)
	case "tradeoffs":
		return runTradeoffs(args[1:], stdout, stderr)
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
	fmt.Fprintln(w, "  reconcile -journal path -billing path [-csv] [-json]")
	fmt.Fprintln(w, "                                      reconcile journal charges against a billing export")
	fmt.Fprintln(w, "  sweep [-out dir] [-seeds n]         run the simulator sweep and write Pareto figures")
	fmt.Fprintln(w, "  bench [-out file] [-n iters]        measure throughput/latency and write bench/ledger.jsonl")
	fmt.Fprintln(w, "  tradeoffs [-in doc.json] [-out md]  regenerate docs/trade-offs.md from sweep JSON")
	fmt.Fprintln(w, "  version                             print the version")
}
