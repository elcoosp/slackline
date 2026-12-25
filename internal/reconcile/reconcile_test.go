package reconcile

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/journal"
)

func writeJournal(t *testing.T, recs []journal.Record) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.wal")
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	for _, rec := range recs {
		if _, err := j.Append(rec); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatalf("close journal: %v", err)
	}
	return path
}

func mismatchJournal(t *testing.T) string {
	t.Helper()
	return writeJournal(t, []journal.Record{
		{Type: journal.TypeIntent, IdempotencyKey: "idem-001", At: 1, Mode: "realtime", Provider: "rt"},
		{Type: journal.TypeResult, IdempotencyKey: "idem-001", At: 2, TaskID: "task-a", Tenant: "tenant-a", Mode: "realtime", Provider: "rt", Cost: 0.05},
		{Type: journal.TypeResult, IdempotencyKey: "idem-002", At: 3, TaskID: "task-b", Tenant: "tenant-a", Mode: "realtime", Provider: "rt", Cost: 0.05},
		{Type: journal.TypeResult, IdempotencyKey: "idem-003", At: 4, TaskID: "task-c", Tenant: "tenant-b", Mode: "batch", Provider: "batch", Cost: 0.04},
		{Type: journal.TypeResult, IdempotencyKey: "idem-003", At: 5, TaskID: "task-c", Tenant: "tenant-b", Mode: "realtime", Provider: "rt", Cost: 0.04},
		{Type: journal.TypeResult, IdempotencyKey: "idem-004", At: 6, TaskID: "task-d", Tenant: "tenant-b", Mode: "batch", Provider: "batch", Cost: 0.01},
		{Type: journal.TypeResult, IdempotencyKey: "idem-006", At: 7, TaskID: "task-e", Tenant: "tenant-c", Mode: "realtime", Provider: "rt", Cost: 0.05},
		{Type: journal.TypeResult, IdempotencyKey: "idem-007", At: 8, TaskID: "task-f", Tenant: "tenant-c", Mode: "realtime", Provider: "rt", Cost: 0.05},
	})
}

func TestReconcileGoldenMismatch(t *testing.T) {
	journalPath := mismatchJournal(t)
	cases := []struct {
		name    string
		billing string
		format  Format
		wantFmt Format
	}{
		{name: "json", billing: "testdata/billing_mismatch.json", format: FormatAuto, wantFmt: FormatJSON},
		{name: "csv-auto", billing: "testdata/billing_mismatch.csv", format: FormatAuto, wantFmt: FormatCSV},
		{name: "csv-forced", billing: "testdata/billing_mismatch.csv", format: FormatCSV, wantFmt: FormatCSV},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rep, err := Run(Options{JournalPath: journalPath, BillingPath: tc.billing, Format: tc.format})
			if err != nil {
				t.Fatalf("run: %v", err)
			}
			if rep.Format != tc.wantFmt {
				t.Fatalf("format = %q, want %q", rep.Format, tc.wantFmt)
			}
			if got := rep.ExitCode(); got != 1 {
				t.Fatalf("exit code = %d, want 1", got)
			}
			s := rep.Summary
			if s.Keys != 7 || s.Matched != 4 || s.Mismatched != 1 || s.MissingInBilling != 1 || s.MissingInLedger != 1 {
				t.Fatalf("unexpected summary: %+v", s)
			}
			if s.DuplicateKeys != 2 || s.IgnoredDuplicateCharges != 1 || s.Unexplained != 3 {
				t.Fatalf("unexpected duplicate/unexplained summary: %+v", s)
			}
			rep.JournalPath = "testdata/journal.wal"
			rep.BillingPath = tc.billing

			var buf bytes.Buffer
			if err := WriteText(&buf, rep); err != nil {
				t.Fatalf("write text: %v", err)
			}
			golden := "testdata/report_mismatch_" + string(tc.wantFmt) + ".golden"
			if os.Getenv("UPDATE_GOLDEN") != "" {
				if err := os.WriteFile(golden, buf.Bytes(), 0o644); err != nil {
					t.Fatalf("write golden: %v", err)
				}
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if buf.String() != string(want) {
				t.Fatalf("text report mismatch\ngot:\n%s\nwant:\n%s", buf.String(), want)
			}

			if tc.name == "json" {
				var jsonBuf bytes.Buffer
				if err := WriteJSON(&jsonBuf, rep); err != nil {
					t.Fatalf("write json: %v", err)
				}
				const jsonGolden = "testdata/report_mismatch.json.golden"
				if os.Getenv("UPDATE_GOLDEN") != "" {
					if err := os.WriteFile(jsonGolden, jsonBuf.Bytes(), 0o644); err != nil {
						t.Fatalf("write json golden: %v", err)
					}
				}
				wantJSON, err := os.ReadFile(jsonGolden)
				if err != nil {
					t.Fatalf("read json golden: %v", err)
				}
				if jsonBuf.String() != string(wantJSON) {
					t.Fatalf("json report mismatch\ngot:\n%s\nwant:\n%s", jsonBuf.String(), wantJSON)
				}
				var decoded Report
				if err := json.Unmarshal(jsonBuf.Bytes(), &decoded); err != nil {
					t.Fatalf("report JSON is not decodable: %v", err)
				}
			}
		})
	}
}

func TestReconcileLargeExportWithinTolerance(t *testing.T) {
	const rows = 10000
	recs := make([]journal.Record, rows)
	billing := make([]map[string]any, rows)
	ledgerTotal := 0.0
	for i := 0; i < rows; i++ {
		key := fmt.Sprintf("idem-%05d", i)
		cost := float64(i%5+1) * 0.01
		recs[i] = journal.Record{
			Type:           journal.TypeResult,
			At:             int64(i + 1),
			IdempotencyKey: key,
			Provider:       "rt",
			Mode:           "realtime",
			Cost:           cost,
		}
		// 0.04% drift: below the default 0.1% relative tolerance.
		billing[i] = map[string]any{
			"idempotency_key": key,
			"amount":          cost * 1.0004,
		}
		ledgerTotal += cost
	}
	journalPath := writeJournal(t, recs)
	billingPath := filepath.Join(t.TempDir(), "billing.json")
	data, err := json.Marshal(billing)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(billingPath, data, 0o600); err != nil {
		t.Fatal(err)
	}

	rep, err := Run(Options{JournalPath: journalPath, BillingPath: billingPath})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if rep.Summary.Keys != rows || rep.Summary.Matched != rows {
		t.Fatalf("keys=%d matched=%d, want all %d matched", rep.Summary.Keys, rep.Summary.Matched, rows)
	}
	if rep.Summary.Unexplained != 0 || rep.ExitCode() != 0 {
		t.Fatalf("unexplained=%d exit=%d", rep.Summary.Unexplained, rep.ExitCode())
	}
	if rep.Summary.MatchRatePercent != 100 {
		t.Fatalf("match rate = %v, want 100", rep.Summary.MatchRatePercent)
	}
	relDelta := math.Abs(rep.Summary.DeltaTotal) / rep.Summary.LedgerTotal
	if relDelta >= 0.001 {
		t.Fatalf("relative delta = %.6f, want < 0.001", relDelta)
	}
	if math.Abs(rep.Summary.LedgerTotal-ledgerTotal) > 1e-6 {
		t.Fatalf("ledger total = %v, want %v", rep.Summary.LedgerTotal, ledgerTotal)
	}
}

func TestReconcileToleratesMissingKeysAndTornTail(t *testing.T) {
	journalPath := writeJournal(t, []journal.Record{
		{Type: journal.TypeResult, IdempotencyKey: "only-journal", Cost: 0.05, At: 1},
		{Type: journal.TypeResult, IdempotencyKey: "", Cost: 0.07, At: 2},
	})
	// Append a partial frame to simulate a crash mid-write.
	f, err := os.OpenFile(journalPath, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0, 0, 0, 99, 1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	billingPath := filepath.Join(t.TempDir(), "billing.json")
	if err := os.WriteFile(billingPath, []byte(`[{"idempotency_key":"only-billing","amount":0.02}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	rep, err := Run(Options{JournalPath: journalPath, BillingPath: billingPath})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if rep.Summary.JournalTruncated != 1 {
		t.Fatalf("truncated = %d, want 1", rep.Summary.JournalTruncated)
	}
	if rep.Summary.JournalSkippedNoKey != 1 {
		t.Fatalf("skipped no key = %d, want 1", rep.Summary.JournalSkippedNoKey)
	}
	statuses := map[string]Status{}
	for _, e := range rep.Entries {
		statuses[e.IdempotencyKey] = e.Status
	}
	if statuses["only-journal"] != StatusMissingInBilling {
		t.Fatalf("only-journal status = %q", statuses["only-journal"])
	}
	if statuses["only-billing"] != StatusMissingInLedger {
		t.Fatalf("only-billing status = %q", statuses["only-billing"])
	}
	if rep.ExitCode() != 1 {
		t.Fatalf("exit = %d, want 1", rep.ExitCode())
	}
}

func TestReconcileContentSniffCSVWithoutExtension(t *testing.T) {
	journalPath := writeJournal(t, []journal.Record{
		{Type: journal.TypeResult, IdempotencyKey: "k1", Cost: 0.05, At: 1},
	})
	billingPath := filepath.Join(t.TempDir(), "export")
	if err := os.WriteFile(billingPath, []byte("idempotency_key,amount\nk1,0.05\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rep, err := Run(Options{JournalPath: journalPath, BillingPath: billingPath})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if rep.Format != FormatCSV || rep.ExitCode() != 0 {
		t.Fatalf("format=%q exit=%d", rep.Format, rep.ExitCode())
	}
}

func TestReconcileErrors(t *testing.T) {
	journalPath := writeJournal(t, []journal.Record{
		{Type: journal.TypeResult, IdempotencyKey: "k1", Cost: 0.05, At: 1},
	})
	dir := t.TempDir()
	badCSV := filepath.Join(dir, "bad.csv")
	if err := os.WriteFile(badCSV, []byte("idempotency_key,amount\nk1,not-a-number\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	missingCol := filepath.Join(dir, "missing.csv")
	if err := os.WriteFile(missingCol, []byte("idempotency_key\nk1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badJSON := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badJSON, []byte(`{"entries":[{"idempotency_key":"k1"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	unknownProvider := filepath.Join(dir, "ok.csv")
	if err := os.WriteFile(unknownProvider, []byte("idempotency_key,amount\nk1,0.05\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		opts Options
		want string
	}{
		{name: "missing journal path", opts: Options{BillingPath: unknownProvider}, want: "journal path is required"},
		{name: "missing billing path", opts: Options{JournalPath: journalPath}, want: "billing path is required"},
		{name: "negative abs tolerance", opts: Options{JournalPath: journalPath, BillingPath: unknownProvider, AbsTolerance: -1}, want: "absolute tolerance"},
		{name: "negative percent tolerance", opts: Options{JournalPath: journalPath, BillingPath: unknownProvider, PercentTolerance: -1}, want: "percent tolerance"},
		{name: "bad csv amount", opts: Options{JournalPath: journalPath, BillingPath: badCSV}, want: "invalid amount"},
		{name: "missing csv column", opts: Options{JournalPath: journalPath, BillingPath: missingCol}, want: "missing amount column"},
		{name: "missing json amount", opts: Options{JournalPath: journalPath, BillingPath: badJSON}, want: "missing amount"},
		{name: "missing journal file", opts: Options{JournalPath: filepath.Join(dir, "nope.wal"), BillingPath: unknownProvider}, want: "read journal"},
		{name: "missing billing file", opts: Options{JournalPath: journalPath, BillingPath: filepath.Join(dir, "nope.csv")}, want: "read billing export"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Run(tc.opts)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want substring %q", err, tc.want)
			}
		})
	}
}
