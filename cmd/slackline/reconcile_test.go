package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/reconcile"
)

func writeCLIJournal(t *testing.T, recs []journal.Record) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.wal")
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range recs {
		if _, err := j.Append(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReconcileCLI(t *testing.T) {
	journalPath := writeCLIJournal(t, []journal.Record{
		{Type: journal.TypeResult, IdempotencyKey: "k1", Cost: 0.05, At: 1},
	})
	dir := t.TempDir()
	matchCSV := filepath.Join(dir, "billing.csv")
	if err := os.WriteFile(matchCSV, []byte("idempotency_key,amount\nk1,0.05\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mismatchCSV := filepath.Join(dir, "billing-mismatch.csv")
	if err := os.WriteFile(mismatchCSV, []byte("idempotency_key,amount\nk1,0.07\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	if err := run([]string{"reconcile", "-journal", journalPath, "-billing", matchCSV}, &out, &errBuf); err != nil {
		t.Fatalf("match run: %v (stderr %s)", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "matched=1") || !strings.Contains(out.String(), "exit=0") {
		t.Fatalf("unexpected match output:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"reconcile", "-journal", journalPath, "-billing", mismatchCSV}, &out, &errBuf); err == nil {
		t.Fatal("mismatch run returned nil error")
	}
	if !strings.Contains(out.String(), "mismatch") || !strings.Contains(out.String(), "exit=1") {
		t.Fatalf("unexpected mismatch output:\n%s", out.String())
	}

	// Force CSV parsing for an extensionless export.
	noExt := filepath.Join(dir, "export")
	if err := os.WriteFile(noExt, []byte("idempotency_key,amount\nk1,0.05\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run([]string{"reconcile", "-journal", journalPath, "-billing", noExt, "-csv"}, &out, &errBuf); err != nil {
		t.Fatalf("forced csv run: %v", err)
	}

	out.Reset()
	if err := run([]string{"reconcile", "-journal", journalPath, "-billing", matchCSV, "-json"}, &out, &errBuf); err != nil {
		t.Fatalf("json run: %v", err)
	}
	var rep reconcile.Report
	if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
		t.Fatalf("decode report: %v\n%s", err, out.String())
	}
	if rep.Summary.Matched != 1 || rep.ExitCode() != 0 {
		t.Fatalf("json report = %+v", rep.Summary)
	}

	out.Reset()
	if err := run([]string{"reconcile", "-journal", journalPath}, &out, &errBuf); err == nil {
		t.Fatal("missing billing flag accepted")
	}
}
