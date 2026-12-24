// Package ledger reads and writes bench/ledger.jsonl: every number quoted in
// documentation must exist as a row here with the command that produced it.
package ledger

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

// Row is one measured metric.
type Row struct {
	Commit    string  `json:"commit"`
	Go        string  `json:"go"`
	OS        string  `json:"os"`
	Arch      string  `json:"arch"`
	CPU       int     `json:"cpu"`
	Cmd       string  `json:"cmd"`
	Metric    string  `json:"metric"`
	Value     float64 `json:"value"`
	Unit      string  `json:"unit"`
	CI        string  `json:"ci,omitempty"`
	Timestamp string  `json:"timestamp"`
	Raw       string  `json:"raw,omitempty"`
}

// Write replaces the ledger at path with rows, one JSON object per line.
func Write(path string, rows []Row) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	var sb strings.Builder
	enc := json.NewEncoder(&sb)
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return os.WriteFile(path, []byte(sb.String()), 0o644)
}

// Read parses a jsonl ledger.
func Read(path string) ([]Row, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rows []Row
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	line := 0
	for sc.Scan() {
		line++
		text := strings.TrimSpace(sc.Text())
		if text == "" {
			continue
		}
		var r Row
		if err := json.Unmarshal([]byte(text), &r); err != nil {
			return nil, fmt.Errorf("ledger line %d: %w", line, err)
		}
		rows = append(rows, r)
	}
	return rows, sc.Err()
}

// Find returns the row for a metric.
func Find(rows []Row, metric string) (Row, bool) {
	for _, r := range rows {
		if r.Metric == metric {
			return r, true
		}
	}
	return Row{}, false
}

// Now stamps a row timestamp.
func Now() string { return clock.NewReal().Now().UTC().Format(time.RFC3339) }
