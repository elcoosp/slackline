package explain

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/journal"
)

func TestExplainGoldenOutput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.wal")
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	recs := []journal.Record{
		{Type: journal.TypeIntent, At: at.UnixNano(), TaskID: "task-1", ClientID: "c1", IdempotencyKey: "idem-1", Mode: "realtime", Provider: "rt", Reason: "budget sufficient for realtime"},
		{Type: journal.TypeResult, At: at.Add(10 * time.Millisecond).UnixNano(), TaskID: "task-1", ClientID: "c1", IdempotencyKey: "idem-1", Mode: "realtime", Provider: "rt", Reason: "budget sufficient for realtime", Cost: 0.05, Latency: int64(10 * time.Millisecond)},
		{Type: journal.TypeIntent, At: at.UnixNano(), TaskID: "task-2", IdempotencyKey: "idem-2", Mode: "batch", Reason: "defer"},
	}
	for _, r := range recs {
		if _, err := j.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := Task(path, "task-1", &buf); err != nil {
		t.Fatal(err)
	}
	want := "#1 time=2026-01-01T00:00:00Z type=intent key=idem-1 mode=realtime provider=rt reason=\"budget sufficient for realtime\" cost=0.0000\n" +
		"#2 time=2026-01-01T00:00:00.01Z type=result key=idem-1 mode=realtime provider=rt reason=\"budget sufficient for realtime\" cost=0.0500\n" +
		"task task-1: records=2 intents=1 results=1 cost=0.0500\n"
	if buf.String() != want {
		t.Fatalf("explain output:\n%s\nwant:\n%s", buf.String(), want)
	}
	if err := Task(path, "missing", &buf); err == nil {
		t.Fatal("missing task produced output")
	}
}
