package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVersionAndDemo(t *testing.T) {
	var out, errBuf bytes.Buffer
	if err := run([]string{"version"}, &out, &errBuf); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(out.String()) != "slackline 0.1.1" {
		t.Fatalf("version output = %q", out.String())
	}
	out.Reset()
	journal := filepath.Join(t.TempDir(), "demo.wal")
	if err := run([]string{"demo", "-journal", journal}, &out, &errBuf); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(out.String(), "mode=batch"); got < 2 {
		t.Fatalf("demo output:\n%s", out.String())
	}
	out.Reset()
	if err := run([]string{"nope"}, &out, &errBuf); err == nil {
		t.Fatal("unknown command accepted")
	}
}

func TestSweepWritesFigures(t *testing.T) {
	dir := t.TempDir()
	var out, errBuf bytes.Buffer
	if err := run([]string{"sweep", "-out", dir, "-seeds", "2", "-tasks", "3"}, &out, &errBuf); err != nil {
		t.Fatalf("sweep: %v (stderr %s)", err, errBuf.String())
	}
	for _, name := range []string{"pareto.json", "pareto.md", "pareto.svg"} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("%s missing: %v", name, err)
		}
		if len(b) == 0 {
			t.Fatalf("%s empty", name)
		}
		if name == "pareto.svg" && !bytes.Contains(b, []byte("<svg")) {
			t.Fatalf("svg does not contain an svg element")
		}
	}
}

func TestBenchWritesLedgerRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	var out, errBuf bytes.Buffer
	if err := run([]string{"bench", "-out", path, "-n", "1000", "-rate", "1000", "-duration", "20ms"}, &out, &errBuf); err != nil {
		t.Fatalf("bench: %v (stderr %s)", err, errBuf.String())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, metric := range []string{"decision_throughput", "loadgen_p99_added", "loadgen_p999_added", "loadgen_throughput", "journal_append_sync_p99", "journal_group_commit_p99"} {
		if !bytes.Contains(b, []byte(`"metric":"`+metric+`"`)) {
			t.Fatalf("ledger missing metric %s:\n%s", metric, b)
		}
	}
}

func TestTradeoffsGeneratesDocFromSweep(t *testing.T) {
	dir := t.TempDir()
	var out, errBuf bytes.Buffer
	if err := run([]string{"sweep", "-out", dir, "-seeds", "2", "-tasks", "3"}, &out, &errBuf); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	doc := filepath.Join(dir, "trade-offs.md")
	if err := run([]string{"tradeoffs", "-in", filepath.Join(dir, "pareto.json"), "-out", doc}, &out, &errBuf); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(doc)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Trade-offs", "Where batch loses", "Pareto frontier"} {
		if !bytes.Contains(b, []byte(want)) {
			t.Fatalf("trade-offs doc missing %q", want)
		}
	}
}
