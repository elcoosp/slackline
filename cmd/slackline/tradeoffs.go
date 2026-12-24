package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/elcoosp/slackline/sweeps"
)

type sweepDoc struct {
	Rows     []sweeps.Row   `json:"rows"`
	Frontier []sweeps.Point `json:"frontier"`
}

func runTradeoffs(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("tradeoffs", flag.ContinueOnError)
	fs.SetOutput(stderr)
	in := fs.String("in", "bench/sweep/pareto.json", "sweep JSON input")
	out := fs.String("out", "docs/trade-offs.md", "markdown output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	b, err := os.ReadFile(*in)
	if err != nil {
		return err
	}
	var doc sweepDoc
	if err := json.Unmarshal(b, &doc); err != nil {
		return err
	}
	md := renderTradeoffs(doc, *in)
	if err := os.MkdirAll(dirOf(*out), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(*out, []byte(md), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "wrote %s from %d rows\n", *out, len(doc.Rows))
	return nil
}

func dirOf(p string) string {
	if i := strings.LastIndex(p, "/"); i >= 0 {
		return p[:i]
	}
	return "."
}

func renderTradeoffs(doc sweepDoc, source string) string {
	var sb strings.Builder
	sb.WriteString("# Trade-offs: cost per task vs SLO violations\n\n")
	fmt.Fprintf(&sb, "Generated from `%s` by `slackline tradeoffs`; regenerate with `scripts/demo.sh`.\n", source)
	sb.WriteString("Costs are USD per task; violation rate is the fraction of tasks that missed their deadline\n")
	sb.WriteString("or were rejected. Confidence intervals are 95% over the sweep seeds.\n\n")

	type groupKey struct {
		deadline string
		steps    int
	}
	groups := map[groupKey][]sweeps.Row{}
	for _, r := range doc.Rows {
		k := groupKey{deadline: r.Deadline.String(), steps: r.ExpectedSteps}
		groups[k] = append(groups[k], r)
	}
	var keys []groupKey
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].deadline != keys[j].deadline {
			return keys[i].deadline < keys[j].deadline
		}
		return keys[i].steps < keys[j].steps
	})

	sb.WriteString("## Headline findings\n\n")
	for _, k := range keys {
		var cheapest *sweeps.Row
		var oracle *sweeps.Row
		var realtime *sweeps.Row
		for i := range groups[k] {
			r := &groups[k][i]
			switch r.Strategy {
			case "oracle":
				oracle = r
			case "all-realtime":
				realtime = r
			}
			if r.ViolationRate == 0 && (cheapest == nil || r.CostPerTask < cheapest.CostPerTask) {
				cheapest = r
			}
		}
		fmt.Fprintf(&sb, "- deadline=%s expected_steps=%d: cheapest zero-violation strategy is ", k.deadline, k.steps)
		if cheapest == nil {
			sb.WriteString("none (every strategy violates)\n")
		} else {
			fmt.Fprintf(&sb, "`%s` at %.4f/task", cheapest.Strategy, cheapest.CostPerTask)
			if oracle != nil {
				if oracle.ViolationRate == 0 && oracle.CostPerTask <= cheapest.CostPerTask+1e-9 {
					sb.WriteString(" (oracle ties or matches it)")
				} else if oracle.ViolationRate == 0 {
					fmt.Fprintf(&sb, "; oracle costs %.4f", oracle.CostPerTask)
				}
			}
			if realtime != nil && realtime.CostPerTask > 0 {
				fmt.Fprintf(&sb, "; all-realtime costs %.4f (%.0f%% more)", realtime.CostPerTask,
					100*(realtime.CostPerTask-cheapest.CostPerTask)/realtime.CostPerTask)
			}
			sb.WriteString("\n")
		}
	}

	sb.WriteString("\n## Where batch loses\n\n")
	var batchLoses, batchWins int
	for _, r := range doc.Rows {
		if r.Strategy != "all-batch" {
			continue
		}
		if r.ViolationRate > 0 {
			batchLoses++
			fmt.Fprintf(&sb, "- deadline=%s expected_steps=%d: all-batch violates %.0f%% of tasks despite costing %.4f/task\n",
				r.Deadline, r.ExpectedSteps, 100*r.ViolationRate, r.CostPerTask)
		} else {
			batchWins++
		}
	}
	if batchLoses == 0 {
		sb.WriteString("- all-batch met every deadline in this sweep\n")
	} else if batchWins > 0 {
		fmt.Fprintf(&sb, "- all-batch was SLO-safe in %d of %d sweep points\n", batchWins, batchLoses+batchWins)
	}

	sb.WriteString("\n## Full sweep\n\n")
	sb.WriteString("| deadline | expected steps | strategy | cost/task | 95% CI | violation rate | 95% CI |\n")
	sb.WriteString("|---|---|---|---|---|---|---|\n")
	for _, r := range doc.Rows {
		fmt.Fprintf(&sb, "| %s | %d | %s | %.4f | [%.4f, %.4f] | %.3f | [%.3f, %.3f] |\n",
			r.Deadline, r.ExpectedSteps, r.Strategy, r.CostPerTask, r.CostLow, r.CostHigh,
			r.ViolationRate, r.ViolationLow, r.ViolationHigh)
	}
	sb.WriteString("\n## Pareto frontier\n\n")
	sb.WriteString("| point | cost/task | violation rate |\n|---|---|---|\n")
	for _, p := range doc.Frontier {
		fmt.Fprintf(&sb, "| %s | %.4f | %.3f |\n", p.Label, p.Cost, p.ViolationRate)
	}
	return sb.String()
}
