package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/metrics"
)

func openTest(t *testing.T, opts Options) (*Journal, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.wal")
	j, err := Open(path, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = j.Close() })
	return j, path
}

func TestRoundTripEscaping(t *testing.T) {
	j, path := openTest(t, Options{GroupInterval: time.Hour})
	recs := []Record{
		{Type: TypeIntent, IdempotencyKey: "k|1", ClientID: "c\nline", Reason: "pipe | newline \n quote \" unicode ✓", At: 42, Mode: "batch", Cost: 0.25, Payload: map[string]any{"k": "v|1"}},
		{Type: TypeResult, IdempotencyKey: "k-2", Reason: "", At: 43},
	}
	for _, r := range recs {
		if _, err := j.Append(r); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, truncated, err := ReadAll(path)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if truncated != 0 {
		t.Fatalf("truncated = %d", truncated)
	}
	if len(got) != len(recs) {
		t.Fatalf("got %d records, want %d", len(got), len(recs))
	}
	for i := range recs {
		if got[i].IdempotencyKey != recs[i].IdempotencyKey || got[i].Reason != recs[i].Reason || got[i].At != recs[i].At {
			t.Fatalf("record %d mismatch:\n got %+v\nwant %+v", i, got[i], recs[i])
		}
		if got[i].Seq != uint64(i+1) {
			t.Fatalf("record %d seq = %d, want %d", i, got[i].Seq, i+1)
		}
	}
}

func TestTornTailRecoveryAtEveryByte(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.wal")
	j, err := Open(path, Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := j.AppendSync(Record{Type: TypeIntent, IdempotencyKey: fmt.Sprintf("k%d", i), Reason: "reason", At: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	lastSize := len(full) - len(mustFrame(t, Record{Type: TypeResult, IdempotencyKey: "k2", Reason: "reason", At: 2, Seq: 3}))
	for cut := lastSize + 1; cut < len(full); cut++ {
		torn := filepath.Join(dir, fmt.Sprintf("torn-%d.wal", cut))
		if err := os.WriteFile(torn, full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		got, truncated, err := ReadAll(torn)
		if err != nil {
			t.Fatalf("cut %d: unexpected error %v", cut, err)
		}
		if len(got) != 2 || truncated != 1 {
			t.Fatalf("cut %d: got %d records truncated=%d, want 2/1", cut, len(got), truncated)
		}
	}
}

func mustFrame(t *testing.T, rec Record) []byte {
	t.Helper()
	payload := marshalRecord(t, rec)
	frame := make([]byte, frameHeader+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	copy(frame[frameHeader:], payload)
	return frame
}

func marshalRecord(t *testing.T, rec Record) []byte {
	t.Helper()
	j, err := Open(filepath.Join(t.TempDir(), "m.wal"), Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	payload, err := jsonMarshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestCorruptionInTheMiddleIsReported(t *testing.T) {
	j, path := openTest(t, Options{GroupInterval: time.Hour})
	for i := 0; i < 3; i++ {
		if _, err := j.Append(Record{Type: TypeIntent, IdempotencyKey: fmt.Sprintf("k%d", i), At: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[frameHeader+3] ^= 0xff // flip a payload byte in the first record
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err = ReadAll(path)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestLastCRCMismatchIsTornTail(t *testing.T) {
	j, path := openTest(t, Options{GroupInterval: time.Hour})
	for i := 0; i < 2; i++ {
		if _, err := j.Append(Record{Type: TypeIntent, IdempotencyKey: fmt.Sprintf("k%d", i), At: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	_ = j.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	got, truncated, err := ReadAll(path)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if len(got) != 1 || truncated != 1 {
		t.Fatalf("got %d truncated %d, want 1/1", len(got), truncated)
	}
}

func TestAbsurdLengthIsNotAllocated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.wal")
	header := make([]byte, frameHeader)
	binary.BigEndian.PutUint32(header[0:4], MaxRecordSize+1)
	if err := os.WriteFile(path, header, 0o644); err != nil {
		t.Fatal(err)
	}
	_, truncated, err := ReadAll(path)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if truncated != 1 {
		t.Fatalf("truncated = %d, want 1", truncated)
	}
}

// TestIntentSyncedBeforeProviderCall records the sync marker and then simulates
// the provider call reading the journal from a separate handle: the intent must
// already be durable.
func TestIntentSyncedBeforeProviderCall(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.wal")
	j, err := Open(path, Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var order []string
	j.mu.Lock()
	j.syncFn = func(f *os.File) error {
		mu.Lock()
		order = append(order, "sync")
		mu.Unlock()
		return f.Sync()
	}
	j.mu.Unlock()
	if _, err := j.AppendSync(Record{Type: TypeIntent, IdempotencyKey: "k", Reason: "before provider"}); err != nil {
		t.Fatal(err)
	}
	// Provider call starts here: it must observe the intent on disk.
	recs, truncated, err := ReadAll(path)
	mu.Lock()
	order = append(order, "provider_call")
	mu.Unlock()
	if err != nil || truncated != 0 || len(recs) != 1 || recs[0].IdempotencyKey != "k" {
		t.Fatalf("provider did not observe intent: recs=%v truncated=%d err=%v", recs, truncated, err)
	}
	if strings.Join(order, ",") != "sync,provider_call" {
		t.Fatalf("order = %v, want sync before provider call", order)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGroupCommitSyncsPendingRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.wal")
	j, err := Open(path, Options{GroupInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if _, err := j.Append(Record{Type: TypeIntent, IdempotencyKey: "k"}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(Record{Type: TypeIntent, IdempotencyKey: "k2"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for j.SyncCount() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("group commit never synced")
		}
		time.Sleep(time.Millisecond)
	}
	if got := j.SyncCount(); got != 1 {
		t.Fatalf("sync count = %d, want a single grouped sync for two appends", got)
	}
}

func TestSyncFailurePropagates(t *testing.T) {
	j, _ := openTest(t, Options{GroupInterval: time.Hour})
	j.mu.Lock()
	j.syncFn = func(*os.File) error { return errors.New("enospc") }
	j.mu.Unlock()
	if _, err := j.AppendSync(Record{Type: TypeIntent, IdempotencyKey: "k"}); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("err = %v, want ErrSyncFailed", err)
	}
	if err := j.Sync(); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("Sync err = %v, want ErrSyncFailed", err)
	}
}

func TestCloseStopsGoroutineAndIsIdempotent(t *testing.T) {
	j, path := openTest(t, Options{GroupInterval: time.Hour})
	if _, err := j.Append(Record{Type: TypeIntent, IdempotencyKey: "k"}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		j.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("group commit goroutine still running after Close")
	}
	if err := j.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := j.Append(Record{Type: TypeIntent}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close = %v, want ErrClosed", err)
	}
	recs, truncated, err := ReadAll(path)
	if err != nil || truncated != 0 || len(recs) != 1 {
		t.Fatalf("after close: recs=%d truncated=%d err=%v", len(recs), truncated, err)
	}
}

func TestRedactionStripsSensitivePayloadFields(t *testing.T) {
	j, path := openTest(t, Options{GroupInterval: time.Hour})
	if _, err := j.Append(Record{
		Type: TypeIntent, IdempotencyKey: "k", Reason: "ok",
		Payload: map[string]any{
			"api_key":       "sk-live-secret",
			"Authorization": "Bearer abc",
			"nested":        map[string]any{"password": "hunter2", "safe": "value"},
			"safe":          "kept",
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"sk-live-secret", "Bearer abc", "hunter2"} {
		if strings.Contains(string(data), leak) {
			t.Fatalf("journal leaked %q", leak)
		}
	}
	recs, _, err := ReadAll(path)
	if err != nil || len(recs) != 1 {
		t.Fatalf("recs=%v err=%v", recs, err)
	}
	if recs[0].Payload["safe"] != "kept" {
		t.Fatalf("safe field lost: %+v", recs[0].Payload)
	}
	if recs[0].Payload["api_key"] != "[redacted]" {
		t.Fatalf("api_key not redacted: %+v", recs[0].Payload)
	}
}

func TestReopenContinuesMonotonicSequenceWithoutTruncating(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal.wal")
	j, err := Open(path, Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := j.AppendSync(Record{Type: TypeIntent, IdempotencyKey: fmt.Sprintf("k%d", i), At: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	j2, err := Open(path, Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != int64(len(before)) {
		t.Fatalf("Open truncated the journal: size %d, want %d", info.Size(), len(before))
	}
	seq, err := j2.AppendSync(Record{Type: TypeResult, IdempotencyKey: "k3", At: 3})
	if err != nil {
		t.Fatal(err)
	}
	if seq != 4 {
		t.Fatalf("seq after reopen = %d, want 4", seq)
	}
	if err := j2.Close(); err != nil {
		t.Fatal(err)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) <= len(before) || string(after[:len(before)]) != string(before) {
		t.Fatalf("reopen rewrote existing bytes")
	}
	recs, truncated, err := ReadAll(path)
	if err != nil || truncated != 0 {
		t.Fatalf("ReadAll err=%v truncated=%d", err, truncated)
	}
	if len(recs) != 4 {
		t.Fatalf("records = %d, want 4", len(recs))
	}
	for i, rec := range recs {
		if rec.Seq != uint64(i+1) {
			t.Fatalf("record %d seq = %d, want %d", i, rec.Seq, i+1)
		}
	}

	// A third open continues from the updated last record.
	j3, err := Open(path, Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	seq, err = j3.Append(Record{Type: TypeIntent, IdempotencyKey: "k4"})
	if err != nil {
		t.Fatal(err)
	}
	if seq != 5 {
		t.Fatalf("seq on third open = %d, want 5", seq)
	}
	if err := j3.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCloseSyncsAndCleansUpOnce(t *testing.T) {
	j, _ := openTest(t, Options{GroupInterval: time.Hour})
	var mu sync.Mutex
	syncs := 0
	j.SetSyncFunc(func(f *os.File) error {
		mu.Lock()
		syncs++
		mu.Unlock()
		return f.Sync()
	})
	if _, err := j.Append(Record{Type: TypeIntent, IdempotencyKey: "k"}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	mu.Lock()
	got := syncs
	mu.Unlock()
	if got != 1 {
		t.Fatalf("sync count after repeated Close = %d, want 1", got)
	}
	if _, err := j.Append(Record{Type: TypeIntent}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append after Close = %v, want ErrClosed", err)
	}
}

func TestConcurrentCloseIsSafe(t *testing.T) {
	j, _ := openTest(t, Options{GroupInterval: time.Hour})
	if _, err := j.Append(Record{Type: TypeIntent, IdempotencyKey: "k"}); err != nil {
		t.Fatal(err)
	}
	const callers = 8
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- j.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Close: %v", err)
		}
	}
}

func TestSyncFailureIncrementsMetric(t *testing.T) {
	reg := metrics.NewRegistry()
	path := filepath.Join(t.TempDir(), "j.wal")
	j, err := Open(path, Options{GroupInterval: time.Hour, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	j.SetSyncFunc(func(*os.File) error { return errors.New("enospc") })
	if _, err := j.AppendSync(Record{Type: TypeIntent, IdempotencyKey: "k"}); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("err = %v", err)
	}
	if got := reg.CounterVec("journal_fsync_failures_total", "").Value(""); got != 1 {
		t.Fatalf("journal_fsync_failures_total = %v, want 1", got)
	}
}
