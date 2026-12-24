package recovery

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/types"
)

func writeJournal(t *testing.T, recs []journal.Record) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.wal")
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if _, err := j.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReconcileKeyedByIdempotencyKey(t *testing.T) {
	recs := []journal.Record{
		{Type: journal.TypeIntent, IdempotencyKey: "k1", ClientID: "c1", At: 1},
		{Type: journal.TypeResult, IdempotencyKey: "k1", ClientID: "c1", Mode: "batch", Provider: "bt", Cost: 0.01, At: 2},
		{Type: journal.TypeResult, IdempotencyKey: "k1", ClientID: "c1", Mode: "realtime", Provider: "rt", Cost: 0.05, At: 3},
		{Type: journal.TypeIntent, IdempotencyKey: "k2", ClientID: "c2", At: 4},
		{Type: journal.TypeIntent, IdempotencyKey: "k2", ClientID: "c2", At: 5},
		{Type: journal.TypeIntent, IdempotencyKey: "k3", ClientID: "c3", At: 6},
	}
	rep, err := New(writeJournal(t, recs)).Reconcile()
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Delivered) != 1 {
		t.Fatalf("delivered %d keys, want 1", len(rep.Delivered))
	}
	d := rep.Delivered["k1"]
	if d.Mode != types.Batch || d.Provider != "bt" || d.Cost != 0.01 {
		t.Fatalf("delivered = %+v, want first (batch) result", d)
	}
	if math.Abs(rep.Charges["k1"]-0.06) > 1e-9 {
		t.Fatalf("charges[k1] = %v, want 0.06 (duplicate rescue charged)", rep.Charges["k1"])
	}
	if rep.DuplicateResults != 1 || rep.DuplicateIntents != 1 {
		t.Fatalf("duplicates: results=%d intents=%d, want 1/1", rep.DuplicateResults, rep.DuplicateIntents)
	}
	if len(rep.Pending) != 2 || rep.Pending[0] != "k2" || rep.Pending[1] != "k3" {
		t.Fatalf("pending = %v, want [k2 k3]", rep.Pending)
	}
	if math.Abs(rep.ClientCharges["c1"]-0.06) > 1e-9 {
		t.Fatalf("client charges = %v, want c1=0.06", rep.ClientCharges)
	}
}

// TestKill9BoundaryMatrix simulates kill -9 at every record boundary (and at
// every byte of the final frame) for seeded journals: replay must never error,
// must deliver at most one result per key, and recorded charges must equal the
// sum of intact result costs.
func TestKill9BoundaryMatrix(t *testing.T) {
	dir := t.TempDir()
	runs := 0
	for seed := int64(1); seed <= 40; seed++ {
		rng := rand.New(rand.NewSource(seed * 31))
		n := 6 + rng.Intn(4)
		var recs []journal.Record
		for i := 0; i < n; i++ {
			key := fmt.Sprintf("k%d", rng.Intn(4))
			if rng.Intn(2) == 0 {
				recs = append(recs, journal.Record{Type: journal.TypeIntent, IdempotencyKey: key, At: int64(i)})
			} else {
				recs = append(recs, journal.Record{
					Type: journal.TypeResult, IdempotencyKey: key, At: int64(i),
					Mode: "batch", Cost: float64(rng.Intn(5)+1) / 100, Provider: "bt",
				})
			}
		}
		path := writeJournal(t, recs)
		full, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		// Boundary offsets: compute by replaying prefix record sizes using
		// ReadAll on truncated copies would be circular, so scan frames.
		boundaries := frameBoundaries(t, full)
		for _, cut := range boundaries {
			crashed := filepath.Join(dir, fmt.Sprintf("s%d-c%d.wal", seed, cut))
			if err := os.WriteFile(crashed, full[:cut], 0o644); err != nil {
				t.Fatal(err)
			}
			rep, err := New(crashed).Reconcile()
			if err != nil {
				t.Fatalf("seed %d cut %d: %v", seed, cut, err)
			}
			// I1: at most one delivery per key by construction; check charges
			// equal the sum of result costs in the intact prefix.
			prefix := full[:cut]
			var want float64
			wantResults := 0
			intact, _, err := journal.ReadAll(crashed)
			if err != nil {
				t.Fatalf("seed %d cut %d read: %v", seed, cut, err)
			}
			for _, rec := range intact {
				if rec.Type == journal.TypeResult {
					want += rec.Cost
					wantResults++
				}
			}
			if math.Abs(rep.TotalCharge-want) > 1e-9 {
				t.Fatalf("seed %d cut %d: charge %v != %v (prefix len %d)", seed, cut, rep.TotalCharge, want, len(prefix))
			}
			if len(rep.Delivered) > wantResults {
				t.Fatalf("seed %d cut %d: delivered %d > results %d", seed, cut, len(rep.Delivered), wantResults)
			}
			if len(rep.Delivered)+len(rep.Pending) > 4 {
				t.Fatalf("seed %d cut %d: unexpected key count", seed, cut)
			}
			runs++
		}
		// Torn final frame at mid-frame offsets.
		for _, cut := range []int{len(full) - 1, len(full) - 3, boundaries[len(boundaries)-1] + 1} {
			if cut <= 0 || cut >= len(full) {
				continue
			}
			crashed := filepath.Join(dir, fmt.Sprintf("s%d-t%d.wal", seed, cut))
			if err := os.WriteFile(crashed, full[:cut], 0o644); err != nil {
				t.Fatal(err)
			}
			rep, err := New(crashed).Reconcile()
			if err != nil {
				t.Fatalf("seed %d torn cut %d: %v", seed, cut, err)
			}
			if rep.Truncated != 1 {
				t.Fatalf("seed %d torn cut %d: truncated = %d, want 1", seed, cut, rep.Truncated)
			}
			runs++
		}
	}
	if runs < 200 {
		t.Fatalf("kill -9 matrix ran only %d cases, want >= 200", runs)
	}
}

func frameBoundaries(t *testing.T, data []byte) []int {
	t.Helper()
	var out []int
	off := 0
	for off+8 <= len(data) {
		length := int(data[off])<<24 | int(data[off+1])<<16 | int(data[off+2])<<8 | int(data[off+3])
		off += 8 + length
		if off > len(data) {
			break
		}
		out = append(out, off)
	}
	return out
}

func TestLoadCountsTornTail(t *testing.T) {
	path := writeJournal(t, []journal.Record{{Type: journal.TypeIntent, IdempotencyKey: "k", At: 1}})
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)-2], 0o644); err != nil {
		t.Fatal(err)
	}
	r := New(path)
	if err := r.Load(); err != nil {
		t.Fatal(err)
	}
	if r.Truncated() != 1 {
		t.Fatalf("truncated = %d, want 1", r.Truncated())
	}
	rep, err := r.Reconcile()
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Delivered) != 0 || len(rep.Pending) != 0 {
		t.Fatalf("torn-only journal produced %+v", rep)
	}
}

func TestSinceAndAccessors(t *testing.T) {
	recs := []journal.Record{
		{Type: journal.TypeIntent, IdempotencyKey: "k1", At: 1},
		{Type: journal.TypeResult, IdempotencyKey: "k1", Mode: "realtime", Provider: "rt", Cost: 0.05, At: 10},
		{Type: journal.TypeResult, IdempotencyKey: "k2", Mode: "reject", Provider: "x", Cost: 0, At: 20},
	}
	r := New(writeJournal(t, recs))
	if err := r.Load(); err != nil {
		t.Fatal(err)
	}
	if got := len(r.Records()); got != 3 {
		t.Fatalf("records = %d, want 3", got)
	}
	since := r.Since(time.Unix(0, 10))
	if len(since) != 2 || since[0].At != 10 {
		t.Fatalf("Since = %+v", since)
	}
	rep, err := r.Reconcile()
	if err != nil {
		t.Fatal(err)
	}
	if rep.Delivered["k1"].Mode != types.Realtime {
		t.Fatalf("k1 mode = %v", rep.Delivered["k1"].Mode)
	}
	if rep.Delivered["k2"].Mode != types.Reject {
		t.Fatalf("k2 mode = %v", rep.Delivered["k2"].Mode)
	}
}

func TestLoadMissingFile(t *testing.T) {
	if err := New(filepath.Join(t.TempDir(), "missing.wal")).Load(); err == nil {
		t.Fatal("expected error for missing journal")
	}
}

func TestEmptyKeyRecordsIgnored(t *testing.T) {
	recs := []journal.Record{
		{Type: journal.TypeIntent, At: 1},
		{Type: journal.TypeResult, At: 2, Cost: 1},
	}
	rep, err := New(writeJournal(t, recs)).Reconcile()
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Delivered) != 0 || rep.TotalCharge != 0 {
		t.Fatalf("keyless records were counted: %+v", rep)
	}
}

func TestPendingIntentsIncludeIntentDetails(t *testing.T) {
	recs := []journal.Record{
		{Type: journal.TypeIntent, IdempotencyKey: "k1", TaskID: "task-a", ClientID: "c1", Tenant: "t1", Mode: "batch", Reason: "deferred", At: 5},
		{Type: journal.TypeIntent, IdempotencyKey: "k1", TaskID: "task-a", ClientID: "c1", Tenant: "t1", Mode: "realtime", Reason: "rescue", At: 9},
		{Type: journal.TypeResult, IdempotencyKey: "k1", ClientID: "c1", Mode: "realtime", Provider: "rt", Cost: 0.02, At: 10},
		{Type: journal.TypeIntent, IdempotencyKey: "k2", TaskID: "task-b", ClientID: "c2", Tenant: "t2", Mode: "realtime", Reason: "retry", At: 3},
		{Type: journal.TypeIntent, IdempotencyKey: "k2", TaskID: "task-b", ClientID: "c2", Tenant: "t2", Mode: "batch", Reason: "retry-again", At: 7},
		{Type: journal.TypeIntent, IdempotencyKey: "k3", TaskID: "task-c", ClientID: "c3", Tenant: "t3", Mode: "reject", Reason: "shed", At: 1},
	}
	r := New(writeJournal(t, recs))
	pending, err := r.PendingIntents()
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 2 {
		t.Fatalf("pending = %+v, want 2 entries (k2, k3)", pending)
	}
	if pending[0].IdempotencyKey != "k2" || pending[1].IdempotencyKey != "k3" {
		t.Fatalf("pending order = %+v, want k2 then k3", pending)
	}
	k2 := pending[0]
	if k2.TaskID != "task-b" || k2.ClientID != "c2" || k2.Tenant != "t2" {
		t.Fatalf("k2 routing details = %+v", k2)
	}
	if k2.Mode != types.Batch || k2.Reason != "retry-again" {
		t.Fatalf("k2 latest intent = mode %v reason %q, want batch/retry-again", k2.Mode, k2.Reason)
	}
	if k2.Attempts != 2 || k2.FirstAt != 3 || k2.LastAt != 7 {
		t.Fatalf("k2 attempts=%d first=%d last=%d, want 2/3/7", k2.Attempts, k2.FirstAt, k2.LastAt)
	}
	k3 := pending[1]
	if k3.Attempts != 1 || k3.FirstAt != 1 || k3.LastAt != 1 || k3.Mode != types.Reject || k3.Reason != "shed" {
		t.Fatalf("k3 = %+v", k3)
	}
}

func TestDuplicateChargeAccounting(t *testing.T) {
	recs := []journal.Record{
		{Type: journal.TypeIntent, IdempotencyKey: "k1", ClientID: "c1", At: 1},
		{Type: journal.TypeResult, IdempotencyKey: "k1", ClientID: "c1", Mode: "realtime", Provider: "rt", Cost: 0.01, At: 2},
		{Type: journal.TypeResult, IdempotencyKey: "k1", ClientID: "c1", Mode: "realtime", Provider: "rt", Cost: 0.02, At: 3},
		{Type: journal.TypeResult, IdempotencyKey: "k1", ClientID: "c1", Mode: "batch", Provider: "bt", Cost: 0.03, At: 4},
		{Type: journal.TypeResult, IdempotencyKey: "k2", ClientID: "c2", Mode: "batch", Provider: "bt", Cost: 0.05, At: 5},
		{Type: journal.TypeResult, IdempotencyKey: "k2", ClientID: "c2", Mode: "batch", Provider: "bt", Cost: 0.05, At: 6},
		{Type: journal.TypeResult, IdempotencyKey: "k3", ClientID: "c3", Mode: "reject", Reason: "shed", Cost: 0, At: 7},
		{Type: journal.TypeResult, IdempotencyKey: "k3", ClientID: "c3", Mode: "reject", Reason: "shed", Cost: 0, At: 8},
	}
	rep, err := New(writeJournal(t, recs)).Reconcile()
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(rep.Charges["k1"]-0.06) > 1e-9 {
		t.Fatalf("charges[k1] = %v, want 0.06", rep.Charges["k1"])
	}
	if math.Abs(rep.Charges["k2"]-0.10) > 1e-9 {
		t.Fatalf("charges[k2] = %v, want 0.10", rep.Charges["k2"])
	}
	if math.Abs(rep.TotalCharge-0.16) > 1e-9 {
		t.Fatalf("total charge = %v, want 0.16", rep.TotalCharge)
	}
	if rep.DuplicateResults != 4 {
		t.Fatalf("duplicate results = %d, want 4 (2 for k1, 1 for k2, 1 for k3)", rep.DuplicateResults)
	}
	if math.Abs(rep.ClientCharges["c1"]-0.06) > 1e-9 || math.Abs(rep.ClientCharges["c2"]-0.10) > 1e-9 || rep.ClientCharges["c3"] != 0 {
		t.Fatalf("client charges = %v, want c1=0.06 c2=0.10 c3=0", rep.ClientCharges)
	}
	if len(rep.Delivered) != 3 {
		t.Fatalf("delivered keys = %d, want 3 (k1, k2, k3)", len(rep.Delivered))
	}
	k1 := rep.Delivered["k1"]
	if k1.Provider != "rt" || math.Abs(k1.Cost-0.01) > 1e-9 || k1.At != 2 {
		t.Fatalf("delivered k1 = %+v, want first result (rt, 0.01, at 2)", k1)
	}
	if len(rep.Pending) != 0 {
		t.Fatalf("pending = %v, want none", rep.Pending)
	}
}
