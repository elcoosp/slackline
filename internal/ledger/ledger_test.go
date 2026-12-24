package ledger

import (
	"path/filepath"
	"testing"
)

func TestWriteReadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	rows := []Row{
		{Metric: "a", Value: 1.5, Unit: "x", Cmd: "cmd"},
		{Metric: "b", Value: 2, Unit: "y", Cmd: "cmd"},
	}
	if err := Write(path, rows); err != nil {
		t.Fatal(err)
	}
	got, err := Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Metric != "a" || got[1].Value != 2 {
		t.Fatalf("rows = %+v", got)
	}
	if _, ok := Find(got, "b"); !ok {
		t.Fatal("Find failed")
	}
}
