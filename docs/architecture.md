# Slackline: Architecture

> Spend latency slack to buy cheaper tokens, without missing the deadline.

## 1. Problem
Batch inference APIs are much cheaper than real-time ones but may take minutes or hours. An agent task makes several sequential calls under one end-to-end deadline. For each call: send now, or wait?

Based on Now or Later (arXiv:2612.27277), whose evaluation is simulated and omits throttling, contention, failures and rate limits. **Slackline's angle is exactly those omissions.**

## 2. Non-goals
Running GPUs, a provider SDK zoo, billing, claiming real money saved. Providers are simulated with configurable price, latency distribution, rate limit and failures. A local model server is an optional second real-time backend.

## 3. Components
```
 client ─▶ gateway ─▶ admission ─▶ scheduler ─▶ dispatcher ─▶ Provider (realtime | batch)
                                       │              ▲
                                       ▼              │
                                    journal (WAL) ── recovery
```

## 4. Model
```go
type Task struct {
	ID            string
	Tenant        string
	Deadline      time.Time
	ExpectedSteps int
}

type Call struct {
	TaskID         string
	Step           int
	IdempotencyKey string
	Deferrable     bool
}

type Mode uint8

const (
	Realtime Mode = iota
	Batch
)

type Decision struct {
	Mode     Mode
	RescueAt time.Time // zero means no rescue
	Reason   string
}

type Policy interface {
	Decide(now time.Time, t Task, c Call, est Estimates) Decision
}

type Estimates struct {
	RealtimeQ, BatchQ time.Duration // at the configured quantile
	RealtimeHealthy   bool
}
```

## 5. Scheduling
```
remaining   = task.deadline - now
steps_left  = max(1, expected_steps - step)
budget      = remaining / steps_left            (v1; later: weighted by step type)
if deferrable and budget > BatchQ + margin:      Batch, rescue at now + budget - RealtimeQ - margin
elif budget >= RealtimeQ:                        Realtime
else:                                            Realtime if the task can still finish, else reject/degrade
```
- Rescue starts a duplicate real-time call. First result wins; **both are charged**.
- Quantiles come from a sliding-window sketch per provider and size class. Cold start uses conservative priors.
- Batch submissions flush on size or on age, and never later than the earliest rescue allows.
- Wrong step estimates are the main risk: inject estimate error and measure it.

## 6. Overload
Per-tenant token buckets; bounded priority queues (earliest latest-safe-start first); deferrable work is delayed or coalesced before interactive work is touched. Coalescing only merges byte-identical requests of one tenant with deterministic parameters. Every shed, defer, rescue or rejection writes a journal record with its reason.

## 7. Durability and semantics
- Append and fsync the intent **before** calling a provider; group commit.
- Clients get one result per idempotency key. Provider calls are **at least once**: a crash between submit and record can duplicate a charge. The recovery step reconciles by client ID where the provider supports it, and counts duplicates where it does not.
- Circuit breaker per provider; exponential backoff with jitter; retries bounded by the remaining deadline.

On macOS, a true flush needs `F_FULLFSYNC`; verify what the pinned Go toolchain does and state it.

## 8. Invariants
1. One delivered result per idempotency key.
2. Every accepted call ends as: completed, failed, or explicitly expired.
3. Recorded cost equals the sum of provider-side charges.
4. No interactive call waits behind a deferrable one.

## 9. Performance
Targets (to measure): p99 added latency < 1 ms excluding fsync, and < 15 ms including group commit; 20k decisions/s; streaming responses proxied without buffering.

## 10. Evaluation
Deterministic simulator sharing the `Policy` code. Baselines: all real-time, all batch, fixed slack threshold, clairvoyant oracle.
Sweeps: deadline tightness, step-estimate error, batch latency tail, rate limits, provider outages.
Headline figure: cost per task against SLO violation rate (Pareto frontier).

## 11. Layout
```
cmd/{slackline,slackline-sim,loadgen}
internal/{gateway,admission,policy,dispatch,provider,journal,estimate,sim}
bench/  docs/adr/
```
