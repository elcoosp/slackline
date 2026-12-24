// Command statusgen regenerates docs/status.json and the table in docs/STATUS.md
// from the YAML front matter of milestones/*.md.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type milestone struct {
	ID       string   `json:"id"`
	Status   string   `json:"status"`
	Gate     string   `json:"gate"`
	Deps     []string `json:"deps"`
	Evidence []string `json:"evidence"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "statusgen:", err)
		os.Exit(1)
	}
}

func run() error {
	files, err := filepath.Glob("milestones/*.md")
	if err != nil {
		return err
	}
	sort.Strings(files)
	var ms []milestone
	for _, f := range files {
		m, err := parse(f)
		if err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		ms = append(ms, m)
	}
	out := struct {
		GeneratedFrom string      `json:"generated_from"`
		Milestones    []milestone `json:"milestones"`
	}{GeneratedFrom: "milestones/*.md", Milestones: ms}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile("docs/status.json", append(b, '\n'), 0o644); err != nil {
		return err
	}

	var sb strings.Builder
	sb.WriteString("# Slackline — status\n\n")
	sb.WriteString("Single source of truth for milestone progress. `docs/status.json` is generated from\n")
	sb.WriteString("`milestones/*.md` front matter by `go run ./tools/statusgen`; do not edit it by hand.\n")
	sb.WriteString("Update a milestone file, then run the generator.\n\n")
	sb.WriteString("| Milestone | Status | Gate | Deps | Evidence |\n|---|---|---|---|---|\n")
	for _, m := range ms {
		deps := strings.Join(m.Deps, ", ")
		if deps == "" {
			deps = "—"
		}
		ev := strings.Join(m.Evidence, "; ")
		if ev == "" {
			ev = "—"
		}
		fmt.Fprintf(&sb, "| %s | %s | %s | %s | %s |\n", m.ID, m.Status, m.Gate, deps, ev)
	}
	return os.WriteFile("docs/STATUS.md", []byte(sb.String()), 0o644)
}

func parse(path string) (milestone, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return milestone{}, err
	}
	lines := strings.Split(string(b), "\n")
	if len(lines) == 0 || strings.TrimSpace(lines[0]) != "---" {
		return milestone{}, fmt.Errorf("missing front matter")
	}
	m := milestone{ID: strings.TrimSuffix(filepath.Base(path), ".md"), Status: "planned"}
	inEvidence := false
	for _, ln := range lines[1:] {
		if strings.TrimSpace(ln) == "---" {
			break
		}
		if inEvidence {
			if strings.HasPrefix(ln, "  - ") {
				m.Evidence = append(m.Evidence, unquote(strings.TrimSpace(strings.TrimPrefix(ln, "  - "))))
				continue
			}
			inEvidence = false
		}
		key, val, ok := strings.Cut(strings.TrimSpace(ln), ":")
		if !ok {
			continue
		}
		switch key {
		case "id":
			m.ID = unquote(strings.TrimSpace(val))
		case "status":
			m.Status = unquote(strings.TrimSpace(val))
		case "gate":
			m.Gate = unquote(strings.TrimSpace(val))
		case "deps":
			m.Deps = parseList(val)
		case "evidence":
			inEvidence = true
			if v := strings.TrimSpace(val); strings.HasPrefix(v, "[") {
				m.Evidence = parseList(v)
				inEvidence = false
			}
		}
	}
	return m, nil
}

func parseList(v string) []string {
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, "[")
	v = strings.TrimSuffix(v, "]")
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = unquote(strings.TrimSpace(p)); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func unquote(s string) string {
	return strings.Trim(s, `"'`)
}
