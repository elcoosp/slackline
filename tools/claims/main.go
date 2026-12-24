// Command claims validates that every performance claim in bench/claims.json
// is backed by a measured row in bench/ledger.jsonl and that the referenced
// documentation mentions the metric inside the generated ledger block.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/elcoosp/slackline/internal/ledger"
)

// Claim binds a documentation statement to a ledger metric and optional bounds.
type Claim struct {
	ID     string   `json:"id"`
	Metric string   `json:"metric"`
	Min    *float64 `json:"min,omitempty"`
	Max    *float64 `json:"max,omitempty"`
	Doc    string   `json:"doc"`
}

// Validate checks the claims against the ledger and docs.
func Validate(root string) error {
	rows, err := ledger.Read(root + "/bench/ledger.jsonl")
	if err != nil {
		return fmt.Errorf("ledger: %w", err)
	}
	b, err := os.ReadFile(root + "/bench/claims.json")
	if err != nil {
		return err
	}
	var claims []Claim
	if err := json.Unmarshal(b, &claims); err != nil {
		return fmt.Errorf("claims.json: %w", err)
	}
	if len(claims) == 0 {
		return errors.New("no claims defined")
	}
	for _, c := range claims {
		row, ok := ledger.Find(rows, c.Metric)
		if !ok {
			return fmt.Errorf("claim %s: metric %q missing from ledger", c.ID, c.Metric)
		}
		if c.Min != nil && row.Value < *c.Min {
			return fmt.Errorf("claim %s: %s = %v below minimum %v", c.ID, c.Metric, row.Value, *c.Min)
		}
		if c.Max != nil && row.Value > *c.Max {
			return fmt.Errorf("claim %s: %s = %v above maximum %v", c.ID, c.Metric, row.Value, *c.Max)
		}
		doc, err := os.ReadFile(root + "/" + c.Doc)
		if err != nil {
			return fmt.Errorf("claim %s: %w", c.ID, err)
		}
		text := string(doc)
		if !strings.Contains(text, "<!-- ledger:start -->") || !strings.Contains(text, "<!-- ledger:end -->") {
			return fmt.Errorf("claim %s: %s has no generated ledger block", c.ID, c.Doc)
		}
		block := text[strings.Index(text, "<!-- ledger:start -->"):strings.Index(text, "<!-- ledger:end -->")]
		if !strings.Contains(block, c.Metric) {
			return fmt.Errorf("claim %s: metric %s not present in %s ledger block", c.ID, c.Metric, c.Doc)
		}
	}
	return nil
}

var notes = map[string]string{
	"decision_throughput":      "policy decisions per second (single goroutine loop)",
	"loadgen_service_p99":      "handler-only p99, excludes client scheduling and fsync",
	"loadgen_p99_added":        "arrival-relative p99 (includes harness goroutine scheduling)",
	"loadgen_p999_added":       "arrival-relative p999",
	"loadgen_throughput":       "open-loop throughput achieved at a 20k req/s target",
	"journal_group_commit_p99": "fsync of a grouped batch of journal records",
	"journal_append_sync_p99":  "per-record AppendSync (F_FULLFSYNC on darwin)",
}

// Render rewrites the ledger block in the README from bench/ledger.jsonl.
func Render(root string) error {
	rows, err := ledger.Read(root + "/bench/ledger.jsonl")
	if err != nil {
		return err
	}
	readmePath := root + "/README.md"
	b, err := os.ReadFile(readmePath)
	if err != nil {
		return err
	}
	text := string(b)
	start := strings.Index(text, "<!-- ledger:start -->")
	end := strings.Index(text, "<!-- ledger:end -->")
	if start < 0 || end < start {
		return errors.New("README.md has no ledger block")
	}
	var block strings.Builder
	block.WriteString("<!-- ledger:start -->\n")
	block.WriteString("| metric | value | unit | notes |\n|---|---|---|---|\n")
	for _, r := range rows {
		fmt.Fprintf(&block, "| `%s` | %.4g | %s | %s |\n", r.Metric, r.Value, r.Unit, notes[r.Metric])
	}
	block.WriteString("<!-- ledger:end -->")
	return os.WriteFile(readmePath, []byte(text[:start]+block.String()+text[end+len("<!-- ledger:end -->"):]), 0o644)
}

func main() {
	root := flag.String("root", ".", "repository root")
	render := flag.Bool("render", false, "regenerate the README ledger block before validating")
	flag.Parse()
	if *render {
		if err := Render(*root); err != nil {
			fmt.Fprintln(os.Stderr, "claims render:", err)
			os.Exit(1)
		}
	}
	if err := Validate(*root); err != nil {
		fmt.Fprintln(os.Stderr, "claims:", err)
		os.Exit(1)
	}
	fmt.Println("claims: all ledger-backed")
}
