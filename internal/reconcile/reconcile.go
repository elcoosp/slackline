// Package reconcile compares the cost ledger reconstructed from the journal
// against a provider billing export, per idempotency key. The journal is the
// source of truth for what slackline believes it was charged; the billing
// export is what the provider actually charged.
package reconcile

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"

	"github.com/elcoosp/slackline/internal/journal"
)

// Tolerances used when Options leaves them at zero.
const (
	// DefaultAbsTolerance is the absolute USD delta a key may differ by.
	DefaultAbsTolerance = 1e-6
	// DefaultPercentTolerance is the relative tolerance in percent of the ledger amount.
	DefaultPercentTolerance = 0.1
)

// Status classifies one idempotency key.
type Status string

// Reconciliation statuses.
const (
	StatusMatch            Status = "match"
	StatusMismatch         Status = "mismatch"
	StatusMissingInBilling Status = "missing_in_billing"
	StatusMissingInLedger  Status = "missing_in_ledger"
)

// Options configures Run. Zero tolerances select the defaults above.
type Options struct {
	JournalPath      string
	BillingPath      string
	Format           Format
	AbsTolerance     float64
	PercentTolerance float64
}

// Entry is the reconciliation outcome for one idempotency key.
type Entry struct {
	IdempotencyKey   string   `json:"idempotency_key"`
	Ledger           float64  `json:"ledger"`
	Billed           float64  `json:"billed"`
	Delta            float64  `json:"delta"`
	Percent          float64  `json:"percent"`
	LedgerCharges    int      `json:"ledger_charges"`
	BilledCharges    int      `json:"billed_charges"`
	DuplicateCharges int      `json:"ignored_duplicate_charges"`
	Duplicate        bool     `json:"duplicate"`
	Status           Status   `json:"status"`
	Providers        []string `json:"providers,omitempty"`
}

// Summary aggregates a Report.
type Summary struct {
	Keys                    int     `json:"keys"`
	Matched                 int     `json:"matched"`
	Mismatched              int     `json:"mismatched"`
	MissingInBilling        int     `json:"missing_in_billing"`
	MissingInLedger         int     `json:"missing_in_ledger"`
	DuplicateKeys           int     `json:"duplicate_keys"`
	IgnoredDuplicateCharges int     `json:"ignored_duplicate_charges"`
	JournalRecords          int     `json:"journal_records"`
	JournalTruncated        int     `json:"journal_truncated"`
	JournalSkippedNoKey     int     `json:"journal_skipped_no_key"`
	LedgerTotal             float64 `json:"ledger_total"`
	BilledTotal             float64 `json:"billed_total"`
	DeltaTotal              float64 `json:"delta_total"`
	MatchRatePercent        float64 `json:"match_rate_percent"`
	Unexplained             int     `json:"unexplained"`
}

// Report is the deterministic reconciliation result.
type Report struct {
	JournalPath      string  `json:"journal_path"`
	BillingPath      string  `json:"billing_path"`
	Format           Format  `json:"format"`
	AbsTolerance     float64 `json:"abs_tolerance"`
	PercentTolerance float64 `json:"percent_tolerance"`
	Entries          []Entry `json:"entries"`
	Summary          Summary `json:"summary"`
}

// ExitCode returns 0 when every key matched within tolerance and 1 when any
// key is an unexplained mismatch, missing from either side.
func (r Report) ExitCode() int {
	if r.Summary.Unexplained > 0 {
		return 1
	}
	return 0
}

type aggregate struct {
	ledger           float64
	billed           float64
	ledgerCharges    int
	billedCharges    int
	duplicateCharges int
	providers        map[string]struct{}
}

func (a *aggregate) addProvider(name string) {
	if name == "" {
		return
	}
	if a.providers == nil {
		a.providers = make(map[string]struct{})
	}
	a.providers[name] = struct{}{}
}

func aggregateFor(m map[string]*aggregate, key string) *aggregate {
	a := m[key]
	if a == nil {
		a = &aggregate{}
		m[key] = a
	}
	return a
}

// Run reads the journal and the billing export and reconciles every
// idempotency key. Journal records of type result are summed per key; rescue
// duplicates (several result records for one key) are kept as separate
// charges. Billing rows repeating a charge_id are ignored and flagged.
func Run(opts Options) (Report, error) {
	if opts.JournalPath == "" {
		return Report{}, fmt.Errorf("reconcile: journal path is required")
	}
	if opts.BillingPath == "" {
		return Report{}, fmt.Errorf("reconcile: billing path is required")
	}
	if opts.AbsTolerance < 0 || math.IsNaN(opts.AbsTolerance) || math.IsInf(opts.AbsTolerance, 0) {
		return Report{}, fmt.Errorf("reconcile: absolute tolerance must be finite and non-negative")
	}
	if opts.PercentTolerance < 0 || math.IsNaN(opts.PercentTolerance) || math.IsInf(opts.PercentTolerance, 0) {
		return Report{}, fmt.Errorf("reconcile: percent tolerance must be finite and non-negative")
	}
	if opts.AbsTolerance == 0 {
		opts.AbsTolerance = DefaultAbsTolerance
	}
	if opts.PercentTolerance == 0 {
		opts.PercentTolerance = DefaultPercentTolerance
	}

	records, truncated, err := journal.ReadAll(opts.JournalPath)
	if err != nil {
		return Report{}, fmt.Errorf("reconcile: read journal: %w", err)
	}
	agg := make(map[string]*aggregate)
	skipped := 0
	for _, rec := range records {
		if rec.Type != journal.TypeResult {
			continue
		}
		if rec.IdempotencyKey == "" {
			skipped++
			continue
		}
		a := aggregateFor(agg, rec.IdempotencyKey)
		a.ledger += rec.Cost
		a.ledgerCharges++
		a.addProvider(rec.Provider)
	}

	billing, err := loadBilling(opts.BillingPath, opts.Format)
	if err != nil {
		return Report{}, fmt.Errorf("reconcile: %w", err)
	}
	seenCharge := make(map[string]struct{}, len(billing.rows))
	ignoredDuplicates := 0
	for _, row := range billing.rows {
		a := aggregateFor(agg, row.key)
		a.addProvider(row.provider)
		if row.chargeID != "" {
			dedupeKey := row.key + "\x00" + row.chargeID
			if _, dup := seenCharge[dedupeKey]; dup {
				a.duplicateCharges++
				ignoredDuplicates++
				continue
			}
			seenCharge[dedupeKey] = struct{}{}
		}
		a.billed += row.amount
		a.billedCharges++
	}

	keys := make([]string, 0, len(agg))
	for k := range agg {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	rep := Report{
		JournalPath:      opts.JournalPath,
		BillingPath:      opts.BillingPath,
		Format:           billing.format,
		AbsTolerance:     opts.AbsTolerance,
		PercentTolerance: opts.PercentTolerance,
		Entries:          make([]Entry, 0, len(keys)),
	}
	rep.Summary.JournalRecords = len(records)
	rep.Summary.JournalTruncated = truncated
	rep.Summary.JournalSkippedNoKey = skipped
	rep.Summary.IgnoredDuplicateCharges = ignoredDuplicates

	for _, key := range keys {
		a := agg[key]
		entry := Entry{
			IdempotencyKey:   key,
			Ledger:           clean(a.ledger),
			Billed:           clean(a.billed),
			LedgerCharges:    a.ledgerCharges,
			BilledCharges:    a.billedCharges,
			DuplicateCharges: a.duplicateCharges,
			Duplicate:        a.ledgerCharges > 1 || a.billedCharges > 1 || a.duplicateCharges > 0,
			Providers:        sortedKeys(a.providers),
		}
		entry.Delta = clean(entry.Billed - entry.Ledger)
		entry.Percent = percent(entry.Delta, entry.Ledger)
		switch {
		case a.ledgerCharges > 0 && a.billedCharges == 0:
			entry.Status = StatusMissingInBilling
		case a.ledgerCharges == 0 && a.billedCharges > 0:
			entry.Status = StatusMissingInLedger
		case withinTolerance(entry.Delta, entry.Ledger, opts.AbsTolerance, opts.PercentTolerance):
			entry.Status = StatusMatch
		default:
			entry.Status = StatusMismatch
		}
		rep.Entries = append(rep.Entries, entry)

		rep.Summary.Keys++
		rep.Summary.LedgerTotal += entry.Ledger
		rep.Summary.BilledTotal += entry.Billed
		if entry.Duplicate {
			rep.Summary.DuplicateKeys++
		}
		switch entry.Status {
		case StatusMatch:
			rep.Summary.Matched++
		case StatusMismatch:
			rep.Summary.Mismatched++
		case StatusMissingInBilling:
			rep.Summary.MissingInBilling++
		case StatusMissingInLedger:
			rep.Summary.MissingInLedger++
		}
	}
	rep.Summary.LedgerTotal = clean(rep.Summary.LedgerTotal)
	rep.Summary.BilledTotal = clean(rep.Summary.BilledTotal)
	rep.Summary.DeltaTotal = clean(rep.Summary.BilledTotal - rep.Summary.LedgerTotal)
	rep.Summary.Unexplained = rep.Summary.Mismatched + rep.Summary.MissingInBilling + rep.Summary.MissingInLedger
	if rep.Summary.Keys == 0 {
		rep.Summary.MatchRatePercent = 100
	} else {
		rep.Summary.MatchRatePercent = float64(rep.Summary.Matched) / float64(rep.Summary.Keys) * 100
	}
	return rep, nil
}

// WriteText writes the deterministic human-readable report.
func WriteText(w io.Writer, rep Report) error {
	if _, err := fmt.Fprintf(w, "reconcile journal=%s billing=%s format=%s abs_tolerance=%g percent_tolerance=%g\n",
		rep.JournalPath, rep.BillingPath, rep.Format, rep.AbsTolerance, rep.PercentTolerance); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "status               idempotency_key                       ledger       billed        delta    percent  ledger_n  billed_n  dup"); err != nil {
		return err
	}
	for _, e := range rep.Entries {
		if _, err := fmt.Fprintf(w, "%-20s %-32s %12.6f %12.6f %12.6f %9.4f%% %9d %9d %4d\n",
			e.Status, e.IdempotencyKey, e.Ledger, e.Billed, e.Delta, e.Percent,
			e.LedgerCharges, e.BilledCharges, e.DuplicateCharges); err != nil {
			return err
		}
	}
	s := rep.Summary
	_, err := fmt.Fprintf(w,
		"summary keys=%d matched=%d mismatched=%d missing_in_billing=%d missing_in_ledger=%d duplicate_keys=%d ignored_duplicate_charges=%d journal_records=%d journal_truncated=%d journal_skipped_no_key=%d ledger_total=%.6f billed_total=%.6f delta_total=%.6f match_rate=%.2f%% unexplained=%d exit=%d\n",
		s.Keys, s.Matched, s.Mismatched, s.MissingInBilling, s.MissingInLedger,
		s.DuplicateKeys, s.IgnoredDuplicateCharges, s.JournalRecords, s.JournalTruncated,
		s.JournalSkippedNoKey, s.LedgerTotal, s.BilledTotal, s.DeltaTotal,
		s.MatchRatePercent, s.Unexplained, rep.ExitCode())
	return err
}

// WriteJSON writes the deterministic JSON report.
func WriteJSON(w io.Writer, rep Report) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(rep)
}

func withinTolerance(delta, ledger, absTol, pctTol float64) bool {
	limit := math.Max(absTol, math.Abs(ledger)*pctTol/100)
	return math.Abs(delta) <= limit
}

func percent(delta, ledger float64) float64 {
	if ledger == 0 {
		if delta == 0 {
			return 0
		}
		return 100
	}
	return delta / ledger * 100
}

func clean(v float64) float64 {
	if math.Abs(v) < 1e-12 {
		return 0
	}
	return v
}

func sortedKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
