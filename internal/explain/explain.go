// Package explain renders the journal history of one task for `slackline explain`.
package explain

import (
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/elcoosp/slackline/internal/journal"
)

// Task writes a deterministic human-readable explanation of every journal
// record belonging to task (matched by task id, client id or idempotency key).
func Task(path, task string, w io.Writer) error {
	recs, truncated, err := journal.ReadAll(path)
	if err != nil {
		return err
	}
	var filtered []journal.Record
	for _, r := range recs {
		if r.TaskID == task || r.ClientID == task || r.IdempotencyKey == task {
			filtered = append(filtered, r)
		}
	}
	if len(filtered) == 0 {
		return fmt.Errorf("explain: no journal records for task %q", task)
	}
	var intents, results int
	var cost float64
	for i, r := range filtered {
		at := time.Unix(0, r.At).UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(w, "#%d time=%s type=%s key=%s mode=%s provider=%s reason=%q cost=%.4f\n",
			i+1, at, r.Type, r.IdempotencyKey, r.Mode, r.Provider, r.Reason, r.Cost)
		switch r.Type {
		case journal.TypeIntent:
			intents++
		case journal.TypeResult:
			results++
			cost += r.Cost
		}
	}
	fmt.Fprintf(w, "task %s: records=%d intents=%d results=%d cost=%.4f", task, len(filtered), intents, results, cost)
	if truncated > 0 {
		fmt.Fprintf(w, " truncated=%d", truncated)
	}
	fmt.Fprintln(w)
	return nil
}

// ErrEmpty is returned when no task id is given.
var ErrEmpty = errors.New("explain: empty task id")
