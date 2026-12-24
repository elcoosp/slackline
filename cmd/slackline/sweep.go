package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/sim"
	"github.com/elcoosp/slackline/internal/types"
	"github.com/elcoosp/slackline/sweeps"
)

func providerConfig(name string, mode types.Mode, price float64, latency time.Duration) provider.Config {
	return provider.Config{
		Name:      name,
		Mode:      mode,
		Prices:    []provider.PricePoint{{Fraction: 1.0, Price: price}},
		Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: latency}},
		Seed:      11,
	}
}

func runSweep(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sweep", flag.ContinueOnError)
	fs.SetOutput(stderr)
	outDir := fs.String("out", "bench/sweep", "output directory")
	seeds := fs.Int("seeds", 30, "seeds per point")
	tasks := fs.Int("tasks", 20, "tasks per run")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg := sweeps.Config{
		Seeds:         *seeds,
		Deadlines:     []time.Duration{1500 * time.Millisecond, 3 * time.Second, 6 * time.Second},
		ExpectedSteps: []int{3, 5},
		Base: sim.Config{
			Tasks:    *tasks,
			Steps:    3,
			Realtime: providerConfig("realtime", types.Realtime, 0.05, 100*time.Millisecond),
			Batch:    providerConfig("batch", types.Batch, 0.01, 700*time.Millisecond),
		},
	}
	rows, err := sweeps.Run(cfg)
	if err != nil {
		return err
	}
	frontier := sweeps.ParetoFrontier(sweeps.Points(rows))
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}
	js, err := sweeps.RenderJSON(rows, frontier)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*outDir, "pareto.json"), js, 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*outDir, "pareto.md"), []byte(sweeps.RenderMarkdown(rows, frontier)), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*outDir, "pareto.svg"), []byte(sweeps.RenderSVG(sweeps.Points(rows), frontier)), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "wrote %d rows, %d frontier points to %s\n", len(rows), len(frontier), *outDir)
	return nil
}
