package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/ledger"
	"github.com/elcoosp/slackline/internal/loadgen"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/types"
)

func gitCommit() string {
	out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func runBench(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(stderr)
	out := fs.String("out", "bench/ledger.jsonl", "ledger output path")
	iterations := fs.Int("n", 200000, "decision iterations for the throughput metric")
	rate := fs.Float64("rate", 20000, "open-loop arrival rate (req/s)")
	duration := fs.Duration("duration", 500*time.Millisecond, "open-loop duration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	base := ledger.Row{
		Commit:    gitCommit(),
		Go:        runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		CPU:       runtime.NumCPU(),
		Cmd:       strings.Join(args, " "),
		Timestamp: ledger.Now(),
	}
	var rows []ledger.Row
	add := func(metric string, value float64, unit, raw string) {
		r := base
		r.Metric, r.Value, r.Unit, r.Raw = metric, value, unit, raw
		rows = append(rows, r)
	}

	clk := clock.NewReal()
	p := policy.New()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	task := types.Task{ID: "bench", Deadline: now.Add(2 * time.Second), ExpectedSteps: 3}
	call := types.Call{TaskID: "bench", Step: 1, IdempotencyKey: "k", Deferrable: true}
	est := types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true}

	// 1. Decision throughput.
	start := clk.Now()
	vclk := clock.NewVirtual(now)
	for i := 0; i < *iterations; i++ {
		_ = p.Decide(vclk.Now(), task, call, est)
		vclk.Advance(10 * time.Millisecond)
	}
	elapsed := clk.Now().Sub(start)
	add("decision_throughput", float64(*iterations)/math.Max(elapsed.Seconds(), 1e-9), "decisions/s",
		fmt.Sprintf("%d decisions in %s", *iterations, elapsed))

	// 2. Open-loop added latency for a decision handler at the requested rate.
	res := loadgen.Run(context.Background(), loadgen.Config{
		Rate: *rate, Duration: *duration, Workers: 128, Seed: 3,
	}, func(context.Context) error {
		n := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		_ = p.Decide(n, task, call, est)
		return nil
	})
	add("loadgen_p99_added", float64(res.AddedP99.Nanoseconds())/1e6, "ms",
		fmt.Sprintf("scheduled=%d completed=%d errors=%d", res.Scheduled, res.Completed, res.Errors))
	add("loadgen_p999_added", float64(res.AddedP999.Nanoseconds())/1e6, "ms",
		fmt.Sprintf("scheduled=%d completed=%d", res.Scheduled, res.Completed))
	add("loadgen_service_p99", float64(res.ServiceP99.Nanoseconds())/1e6, "ms",
		fmt.Sprintf("handler-only latency, excludes client scheduling"))
	add("loadgen_throughput", res.Throughput, "req/s", fmt.Sprintf("target rate %.0f", *rate))

	// 3. Journal sync latency (per-record fsync and group commit).
	dir, err := os.MkdirTemp("", "slackline-bench-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	j, err := journal.Open(filepath.Join(dir, "j.wal"), journal.Options{GroupInterval: time.Hour})
	if err != nil {
		return err
	}
	var syncLat []time.Duration
	const nSync = 100
	for i := 0; i < nSync; i++ {
		t0 := clk.Now()
		if _, err := j.AppendSync(journal.Record{Type: journal.TypeIntent, IdempotencyKey: "k"}); err != nil {
			return err
		}
		syncLat = append(syncLat, clk.Now().Sub(t0))
	}
	add("journal_append_sync_p99", float64(percentileNS(syncLat, 0.99))/1e6, "ms", fmt.Sprintf("%d samples", nSync))

	var groupLat []time.Duration
	for i := 0; i < nSync; i++ {
		if _, err := j.Append(journal.Record{Type: journal.TypeIntent, IdempotencyKey: "g"}); err != nil {
			return err
		}
		t0 := clk.Now()
		if err := j.Sync(); err != nil {
			return err
		}
		groupLat = append(groupLat, clk.Now().Sub(t0))
	}
	add("journal_group_commit_p99", float64(percentileNS(groupLat, 0.99))/1e6, "ms", fmt.Sprintf("%d samples", nSync))
	if err := j.Close(); err != nil {
		return err
	}

	if err := ledger.Write(*out, rows); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "wrote %d ledger rows to %s\n", len(rows), *out)
	return nil
}

func percentileNS(ds []time.Duration, q float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
