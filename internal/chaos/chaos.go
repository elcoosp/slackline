// Package chaos runs seeded fault-injection scenarios that check invariants
// I1–I4: one delivery per idempotency key, every call terminal, recorded cost
// equal to provider charges, and interactive work never queued behind
// deferrable work. Every scenario is reproducible from its seed.
package chaos

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"github.com/elcoosp/slackline/internal/admission"
	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/dispatcher"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/recovery"
	"github.com/elcoosp/slackline/internal/types"
)

// Epoch is the fixed virtual start time.
var Epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Config configures a chaos campaign.
type Config struct {
	Seed int64
	Runs int
}

// Failure records one invariant breach.
type Failure struct {
	Run       int
	Invariant string
	Detail    string
}

// Report is the outcome of a campaign.
type Report struct {
	Seed     int64
	Runs     int
	Failures []Failure
}

// OK reports whether every run held every invariant.
func (r Report) OK() bool { return len(r.Failures) == 0 }

func fail(r *Report, run int, inv, detail string) {
	r.Failures = append(r.Failures, Failure{Run: run, Invariant: inv, Detail: detail})
}

// Run executes cfg.Runs seeded brownout/clock-jump scenarios.
func Run(cfg Config) Report {
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	if cfg.Runs <= 0 {
		cfg.Runs = 500
	}
	rep := Report{Seed: cfg.Seed, Runs: cfg.Runs}
	for i := 0; i < cfg.Runs; i++ {
		runBrownout(&rep, i)
	}
	return rep
}

func runBrownout(rep *Report, run int) {
	rng := rand.New(rand.NewSource(rep.Seed*1_000_003 + int64(run)))
	dir, err := os.MkdirTemp("", "slackline-chaos-*")
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	defer cleanupDir(dir)
	path := filepath.Join(dir, "j.wal")
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	clk := clock.NewVirtual(Epoch)
	rt, err := provider.NewSimulated(provider.Config{
		Name: "rt", Mode: types.Realtime,
		Prices:        []provider.PricePoint{{Fraction: 0.5, Price: 0.02}, {Fraction: 1.0, Price: 0.05}},
		Latencies:     []provider.LatencyPoint{{Fraction: 0.5, Duration: 10 * time.Millisecond}, {Fraction: 1.0, Duration: 80 * time.Millisecond}},
		FailureChance: 0.25, Seed: rng.Int63(),
	}, clk)
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	bt, err := provider.NewSimulated(provider.Config{
		Name: "bt", Mode: types.Batch,
		Prices:        []provider.PricePoint{{Fraction: 0.5, Price: 0.005}, {Fraction: 1.0, Price: 0.02}},
		Latencies:     []provider.LatencyPoint{{Fraction: 0.5, Duration: 40 * time.Millisecond}, {Fraction: 1.0, Duration: 300 * time.Millisecond}},
		FailureChance: 0.15, Seed: rng.Int63(),
	}, clk)
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	disp, err := dispatcher.New(dispatcher.Config{
		MaxBatch: 4, MaxAge: 100 * time.Millisecond,
		BreakerThreshold: 2, BreakerBase: 20 * time.Millisecond, BreakerMax: 200 * time.Millisecond,
		Seed: rng.Int63(),
	}, clk, rt, bt)
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	adm, err := admission.New(admission.Config{
		Clock: clk, MaxQueue: 32,
		Default: admission.TenantConfig{Rate: 8, Burst: 4},
		Journal: j,
	})
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	pol := policy.New()
	ctx := context.Background()
	est := types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 300 * time.Millisecond, Healthy: true}

	submitted := make(map[string]bool)
	accounted := make(map[string]bool)
	var recordedCost float64
	var outcomeCost float64

	recordResult := func(key, mode, providerID, reason string, cost float64) {
		outcomeCost += cost
		_, _ = j.Append(journal.Record{
			Type: journal.TypeResult, At: clk.Now().UnixNano(), IdempotencyKey: key,
			Mode: mode, Provider: providerID, Reason: reason, Cost: cost,
		})
		accounted[key] = true
	}

	handleCall := func(call types.Call, task types.Task) {
		key := call.IdempotencyKey
		submitted[key] = true
		dec := pol.Decide(clk.Now(), task, call, est)
		_, _ = j.Append(journal.Record{
			Type: journal.TypeIntent, At: clk.Now().UnixNano(), IdempotencyKey: key,
			TaskID: task.ID, Mode: dec.Mode.String(), Reason: dec.Reason,
		})
		if dec.Mode == types.Reject {
			recordResult(key, dec.Mode.String(), "", dec.Reason, 0)
			return
		}
		outs, err := disp.Submit(ctx, call, task.Deadline, dec)
		if err != nil && len(outs) == 0 {
			recordResult(key, dec.Mode.String(), "", "submit failed: "+err.Error(), 0)
			return
		}
		for _, o := range outs {
			if o.Queued {
				continue
			}
			recordResult(o.IdempotencyKey, o.Delivered.String(), o.ProviderID, "delivered", o.Cost)
		}
	}

	flushOutcomes := func() {
		for _, o := range disp.FlushAll(ctx) {
			recordResult(o.IdempotencyKey, o.Delivered.String(), o.ProviderID, "delivered", o.Cost)
		}
	}

	const ops = 24
	for i := 0; i < ops; i++ {
		clk.Advance(time.Duration(rng.Intn(80)) * time.Millisecond)
		if rng.Intn(10) == 0 {
			before := clk.Now()
			clk.Advance(-time.Second)
			if !clk.Now().Equal(before) {
				fail(rep, run, "clock", "negative advance moved virtual time backwards")
			}
		}
		key := fmt.Sprintf("k-%d", rng.Intn(8))
		deferrable := rng.Intn(2) == 0
		deadline := clk.Now().Add(time.Duration(100+rng.Intn(1900)) * time.Millisecond)
		expected := 1 + rng.Intn(3)
		task := types.Task{ID: fmt.Sprintf("task-%d", i), Tenant: "t1", Deadline: deadline, ExpectedSteps: expected}
		call := types.Call{TaskID: task.ID, Step: rng.Intn(expected), IdempotencyKey: key, Deferrable: deferrable}

		res := adm.Submit(admission.Request{
			IdempotencyKey: key, Tenant: "t1", TaskID: task.ID, Deferrable: deferrable,
			LatestSafeStart: deadline.UnixNano(),
		})
		if res.Outcome == admission.Shed || res.Outcome == admission.Expired {
			recordResult(key, types.Reject.String(), "", "admission: "+res.Reason, 0)
			continue
		}
		if res.Outcome == admission.Accepted {
			handleCall(call, task)
		}
		if rng.Intn(3) == 0 {
			grants := adm.Drain(3)
			postInteractive, _ := adm.PendingClasses()
			for _, g := range grants {
				if g.Request.Deferrable && postInteractive > 0 {
					fail(rep, run, "I4", "deferrable call granted while interactive calls were still waiting")
				}
			}
			for _, g := range grants {
				gTask := types.Task{ID: g.Request.TaskID, Tenant: g.Request.Tenant, Deadline: time.Unix(0, g.Request.LatestSafeStart), ExpectedSteps: 1}
				gCall := types.Call{TaskID: g.Request.TaskID, IdempotencyKey: g.Request.IdempotencyKey, Deferrable: g.Request.Deferrable}
				handleCall(gCall, gTask)
			}
		}
		flushOutcomes()
	}
	flushOutcomes()
	for _, g := range adm.Drain(1000) {
		gTask := types.Task{ID: g.Request.TaskID, Tenant: g.Request.Tenant, Deadline: time.Unix(0, g.Request.LatestSafeStart), ExpectedSteps: 1}
		gCall := types.Call{TaskID: g.Request.TaskID, IdempotencyKey: g.Request.IdempotencyKey, Deferrable: g.Request.Deferrable}
		handleCall(gCall, gTask)
	}
	flushOutcomes()

	if err := j.Close(); err != nil {
		fail(rep, run, "journal", err.Error())
		return
	}
	rec := recovery.New(path)
	report, err := rec.Reconcile()
	if err != nil {
		fail(rep, run, "recovery", err.Error())
		return
	}

	// I1: one delivered result per idempotency key, all from submitted keys.
	for key := range report.Delivered {
		if !submitted[key] {
			fail(rep, run, "I1", "delivered key was never submitted: "+key)
		}
	}
	if len(report.Delivered) > len(submitted) {
		fail(rep, run, "I1", fmt.Sprintf("delivered %d keys for %d submitted", len(report.Delivered), len(submitted)))
	}

	// I2: every submitted key reached a terminal state.
	for key := range submitted {
		if !accounted[key] {
			fail(rep, run, "I2", "accepted call never became terminal: "+key)
		}
	}

	// I3: recorded journal cost == provider-side ledger charges.
	recordedCost = report.TotalCharge
	ledger := rt.TotalCost() + bt.TotalCost()
	if abs(recordedCost-ledger) > 1e-9 {
		fail(rep, run, "I3", fmt.Sprintf("journal cost %v != provider ledger %v", recordedCost, ledger))
	}
	if abs(outcomeCost-ledger) > 1e-9 {
		fail(rep, run, "I3", fmt.Sprintf("outcome cost %v != provider ledger %v", outcomeCost, ledger))
	}
}

// RunDiskFull injects ENOSPC on journal syncs: any sync failure must prevent the
// provider call and keep I1–I3 intact.
func RunDiskFull(cfg Config) Report {
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	if cfg.Runs <= 0 {
		cfg.Runs = 200
	}
	rep := Report{Seed: cfg.Seed, Runs: cfg.Runs}
	for run := 0; run < cfg.Runs; run++ {
		rng := rand.New(rand.NewSource(cfg.Seed*7919 + int64(run)))
		dir, err := os.MkdirTemp("", "slackline-enospc-*")
		if err != nil {
			fail(&rep, run, "setup", err.Error())
			continue
		}
		path := filepath.Join(dir, "j.wal")
		j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
		if err != nil {
			cleanupDir(dir)
			fail(&rep, run, "setup", err.Error())
			continue
		}
		failAfter := 1 + rng.Intn(4)
		syncs := 0
		j.SetSyncFunc(func(f *os.File) error {
			syncs++
			if syncs > failAfter {
				return errors.New("injected ENOSPC")
			}
			return f.Sync()
		})
		clk := clock.NewVirtual(Epoch)
		rt, err := provider.NewSimulated(provider.Config{
			Name: "rt", Mode: types.Realtime,
			Prices:    []provider.PricePoint{{Fraction: 1.0, Price: 0.05}},
			Latencies: []provider.LatencyPoint{{Fraction: 1.0, Duration: 10 * time.Millisecond}},
			Seed:      rng.Int63(),
		}, clk)
		if err != nil {
			closeQuietly(j)
			cleanupDir(dir)
			fail(&rep, run, "setup", err.Error())
			continue
		}
		charged := make(map[string]float64)
		var syncFailures int
		for i := 0; i < 8; i++ {
			key := fmt.Sprintf("k-%d", i)
			if _, err := j.AppendSync(journal.Record{Type: journal.TypeIntent, IdempotencyKey: key, At: clk.Now().UnixNano()}); err != nil {
				syncFailures++
				continue // journal unavailable: never call the provider
			}
			res, err := rt.CallAt(context.Background(), clk.Now(), types.Call{IdempotencyKey: key})
			if err != nil {
				fail(&rep, run, "I2", "provider call failed unexpectedly: "+err.Error())
				continue
			}
			charged[key] += res.Cost
			_, _ = j.Append(journal.Record{Type: journal.TypeResult, IdempotencyKey: key, At: clk.Now().UnixNano(), Cost: res.Cost, Provider: "rt", Mode: "realtime"})
		}
		closeQuietly(j)
		report, err := recovery.New(path).Reconcile()
		if err != nil {
			cleanupDir(dir)
			fail(&rep, run, "recovery", err.Error())
			continue
		}
		cleanupDir(dir)
		if syncFailures == 0 {
			fail(&rep, run, "injection", "ENOSPC fault never fired")
		}
		// I1: at most one delivery per key.
		for key := range report.Delivered {
			if _, ok := charged[key]; !ok {
				fail(&rep, run, "I1", "delivered key without matching provider charge: "+key)
			}
		}
		// I3: journaled charge equals provider charges.
		var total float64
		for _, c := range charged {
			total += c
		}
		if abs(report.TotalCharge-total) > 1e-9 {
			fail(&rep, run, "I3", fmt.Sprintf("journal charge %v != provider charge %v", report.TotalCharge, total))
		}
		// Provider must never have been called for keys whose intent failed to sync.
		if len(charged) > 8-syncFailures {
			fail(&rep, run, "I2", fmt.Sprintf("provider called %d times with only %d synced intents", len(charged), 8-syncFailures))
		}
	}
	return rep
}

// RunCrashBoundary writes a real journal per seeded run, truncates the file at
// a seeded frame boundary (a kill -9 between frames), and checks that recovery
// replay matches the exact intact prefix while satisfying I1 and I3.
func RunCrashBoundary(cfg Config) Report {
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	if cfg.Runs <= 0 {
		cfg.Runs = 200
	}
	rep := Report{Seed: cfg.Seed, Runs: cfg.Runs}
	for run := 0; run < cfg.Runs; run++ {
		rng := rand.New(rand.NewSource(cfg.Seed*65_537 + int64(run)))
		runCrashBoundary(&rep, run, rng)
	}
	return rep
}

func runCrashBoundary(rep *Report, run int, rng *rand.Rand) {
	dir, err := os.MkdirTemp("", "slackline-crash-*")
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	defer cleanupDir(dir)
	path := filepath.Join(dir, "j.wal")
	j, err := journal.Open(path, journal.Options{GroupInterval: time.Hour})
	if err != nil {
		fail(rep, run, "setup", err.Error())
		return
	}
	n := 4 + rng.Intn(7)
	recs := make([]journal.Record, 0, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k-%d", rng.Intn(4))
		var rec journal.Record
		if rng.Intn(2) == 0 {
			rec = journal.Record{
				Type: journal.TypeIntent, IdempotencyKey: key,
				TaskID: fmt.Sprintf("task-%d", rng.Intn(3)), Mode: "batch", Reason: "intent", At: int64(i),
			}
		} else {
			rec = journal.Record{
				Type: journal.TypeResult, IdempotencyKey: key, Mode: "batch",
				Provider: "bt", Cost: float64(rng.Intn(5)+1) / 100, At: int64(i),
			}
		}
		if _, err := j.AppendSync(rec); err != nil {
			closeQuietly(j)
			fail(rep, run, "journal", err.Error())
			return
		}
		recs = append(recs, rec)
	}
	if err := j.Close(); err != nil {
		fail(rep, run, "journal", err.Error())
		return
	}
	full, err := os.ReadFile(path)
	if err != nil {
		fail(rep, run, "journal", err.Error())
		return
	}
	boundaries := crashFrameEnds(full)
	if len(boundaries) != n+1 || boundaries[len(boundaries)-1] != len(full) {
		fail(rep, run, "setup", fmt.Sprintf("replayed %d frames for %d records", len(boundaries)-1, n))
		return
	}
	prefixCount := rng.Intn(len(boundaries))
	if err := os.Truncate(path, int64(boundaries[prefixCount])); err != nil {
		fail(rep, run, "truncate", err.Error())
		return
	}
	report, err := recovery.New(path).Reconcile()
	if err != nil {
		fail(rep, run, "recovery", err.Error())
		return
	}
	prefix := recs[:prefixCount]
	var wantCharge float64
	delivered := make(map[string]float64)
	pending := make(map[string]bool)
	duplicates := 0
	for _, rec := range prefix {
		switch rec.Type {
		case journal.TypeIntent:
			pending[rec.IdempotencyKey] = true
		case journal.TypeResult:
			wantCharge += rec.Cost
			if _, seen := delivered[rec.IdempotencyKey]; seen {
				duplicates++
				continue
			}
			delivered[rec.IdempotencyKey] = rec.Cost
		}
	}
	if report.Truncated != 0 {
		fail(rep, run, "I1", fmt.Sprintf("boundary cut counted %d truncated records", report.Truncated))
	}
	if report.RecordCount != prefixCount {
		fail(rep, run, "I1", fmt.Sprintf("record count %d != intact prefix %d", report.RecordCount, prefixCount))
	}
	if abs(report.TotalCharge-wantCharge) > 1e-9 {
		fail(rep, run, "I3", fmt.Sprintf("charge %v != prefix sum %v", report.TotalCharge, wantCharge))
	}
	if report.DuplicateResults != duplicates {
		fail(rep, run, "I3", fmt.Sprintf("duplicate results %d != %d", report.DuplicateResults, duplicates))
	}
	if len(report.Delivered) != len(delivered) {
		fail(rep, run, "I1", fmt.Sprintf("delivered %d keys, want %d", len(report.Delivered), len(delivered)))
	}
	for key, cost := range delivered {
		d, ok := report.Delivered[key]
		if !ok {
			fail(rep, run, "I1", "missing delivery for "+key)
			continue
		}
		if abs(d.Cost-cost) > 1e-9 {
			fail(rep, run, "I3", fmt.Sprintf("delivered %s cost %v != first result %v", key, d.Cost, cost))
		}
		delete(pending, key)
	}
	if len(report.Pending) != len(pending) {
		fail(rep, run, "I1", fmt.Sprintf("pending %v, want %d keys", report.Pending, len(pending)))
	}
	for _, key := range report.Pending {
		if !pending[key] {
			fail(rep, run, "I1", "unexpected pending key "+key)
		}
	}
}

func crashFrameEnds(data []byte) []int {
	ends := []int{0}
	off := 0
	for off+8 <= len(data) {
		length := int(binary.BigEndian.Uint32(data[off : off+4]))
		next := off + 8 + length
		if next > len(data) {
			break
		}
		ends = append(ends, next)
		off = next
	}
	return ends
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

func cleanupDir(dir string) {
	_ = os.RemoveAll(dir) //nolint:gosec // best-effort cleanup of a private temp dir
}

func closeQuietly(j *journal.Journal) {
	_ = j.Close() //nolint:gosec // best-effort cleanup on an error path
}
