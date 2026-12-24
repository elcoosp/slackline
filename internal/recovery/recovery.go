// Package recovery replays the journal after a crash. Results are keyed by
// idempotency key so at most one result is delivered per key (invariant I1),
// while every provider charge — including rescued duplicates — is counted
// (invariant I3).
package recovery

import (
	"fmt"
	"sort"
	"time"

	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/types"
)

// Delivered is the single result chosen for an idempotency key.
type Delivered struct {
	IdempotencyKey string
	Mode           types.Mode
	Provider       string
	Cost           float64
	At             int64
}

// PendingIntent describes an idempotency key that has at least one intent but
// no result yet, with the latest intent's routing details and attempt count.
type PendingIntent struct {
	IdempotencyKey string
	TaskID         string
	ClientID       string
	Tenant         string
	Mode           types.Mode
	Reason         string
	FirstAt        int64
	LastAt         int64
	Attempts       int
}

// Report is the outcome of reconciling a journal.
type Report struct {
	// Delivered holds the first result recorded per idempotency key.
	Delivered map[string]Delivered
	// Pending lists keys that have an intent but no result, sorted.
	Pending []string
	// PendingIntents carries intent details for each key in Pending.
	PendingIntents map[string]PendingIntent
	// Charges sums every recorded provider charge per key, duplicates included.
	Charges map[string]float64
	// TotalCharge is the sum over Charges.
	TotalCharge float64
	// DuplicateResults counts result records beyond the first for a key.
	DuplicateResults int
	// DuplicateIntents counts intent records beyond the first for a key.
	DuplicateIntents int
	// Truncated counts torn-tail records discarded during load.
	Truncated int
	// RecordCount is the number of intact records read.
	RecordCount int
	// ClientCharges attributes charges to client IDs when records carry one.
	ClientCharges map[string]float64
}

// Recovery reads and reconciles one journal file.
type Recovery struct {
	path      string
	records   []journal.Record
	loaded    bool
	truncated int
}

// New creates a Recovery bound to the journal at path.
func New(path string) *Recovery {
	return &Recovery{path: path}
}

// Load reads the journal, keeping intact records and counting a torn tail.
func (r *Recovery) Load() error {
	records, truncated, err := journal.ReadAll(r.path)
	if err != nil {
		return fmt.Errorf("recovery load: %w", err)
	}
	r.records = records
	r.truncated = truncated
	r.loaded = true
	return nil
}

// Truncated returns the number of torn-tail records discarded during load.
func (r *Recovery) Truncated() int { return r.truncated }

// Records returns the loaded records.
func (r *Recovery) Records() []journal.Record { return r.records }

// Reconcile produces the report. Load is called automatically if needed.
func (r *Recovery) Reconcile() (*Report, error) {
	if !r.loaded {
		if err := r.Load(); err != nil {
			return nil, err
		}
	}
	rep := &Report{
		Delivered:      make(map[string]Delivered),
		PendingIntents: make(map[string]PendingIntent),
		Charges:        make(map[string]float64),
		ClientCharges:  make(map[string]float64),
		Truncated:      r.truncated,
		RecordCount:    len(r.records),
	}
	intents := make(map[string]int)
	details := make(map[string]PendingIntent)
	for _, rec := range r.records {
		key := rec.IdempotencyKey
		if key == "" {
			key = rec.ClientID
		}
		if key == "" {
			continue
		}
		switch rec.Type {
		case journal.TypeIntent:
			intents[key]++
			if intents[key] > 1 {
				rep.DuplicateIntents++
			}
			d, seen := details[key]
			if !seen {
				d.IdempotencyKey = key
				d.FirstAt = rec.At
			} else if rec.At < d.FirstAt {
				d.FirstAt = rec.At
			}
			d.LastAt = rec.At
			d.Attempts++
			d.TaskID = rec.TaskID
			d.ClientID = rec.ClientID
			d.Tenant = rec.Tenant
			d.Mode = modeFromString(rec.Mode)
			d.Reason = rec.Reason
			details[key] = d
		case journal.TypeResult:
			rep.Charges[key] += rec.Cost
			rep.TotalCharge += rec.Cost
			if rec.ClientID != "" {
				rep.ClientCharges[rec.ClientID] += rec.Cost
			}
			if _, seen := rep.Delivered[key]; seen {
				rep.DuplicateResults++
				continue
			}
			rep.Delivered[key] = Delivered{
				IdempotencyKey: key,
				Mode:           modeFromString(rec.Mode),
				Provider:       rec.Provider,
				Cost:           rec.Cost,
				At:             rec.At,
			}
		}
	}
	for key := range intents {
		if _, done := rep.Delivered[key]; done {
			continue
		}
		rep.Pending = append(rep.Pending, key)
		rep.PendingIntents[key] = details[key]
	}
	sort.Strings(rep.Pending)
	return rep, nil
}

// PendingIntents returns pending idempotency keys with their intent details,
// sorted by key. Load is called automatically if needed.
func (r *Recovery) PendingIntents() ([]PendingIntent, error) {
	rep, err := r.Reconcile()
	if err != nil {
		return nil, err
	}
	out := make([]PendingIntent, 0, len(rep.Pending))
	for _, key := range rep.Pending {
		out = append(out, rep.PendingIntents[key])
	}
	return out, nil
}

func modeFromString(s string) types.Mode {
	switch s {
	case types.Realtime.String():
		return types.Realtime
	case types.Batch.String():
		return types.Batch
	case types.Reject.String():
		return types.Reject
	default:
		return types.Realtime
	}
}

// Since filters records at or after a timestamp; handy for time-bounded replay.
func (r *Recovery) Since(t time.Time) []journal.Record {
	out := make([]journal.Record, 0, len(r.records))
	for _, rec := range r.records {
		if rec.At >= t.UnixNano() {
			out = append(out, rec)
		}
	}
	return out
}
