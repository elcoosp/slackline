# Slackline: Architecture

> Spend latency slack to buy cheaper tokens, without missing the deadline.

## 1. Problem

Batch inference APIs are much cheaper than real-time ones but may take minutes or
hours. An agent task makes several sequential calls under one end-to-end
deadline. For each call: send now, or wait?

Based on Now or Later (arXiv:2612.27277), whose evaluation is simulated and omits
throttling, contention, failures and rate limits. **Slackline's angle is exactly
those omissions.**

## 2. Non-goals

Running GPUs, a provider SDK zoo, billing, claiming real money saved. Providers
are simulated with configurable price and latency distributions, rate limits and
failures.

## 3. Components

```
 client ─▶ gateway ─▶ admission ─▶ scheduler ─▶ dispatcher ─▶ Provider (realtime | batch)
              │                         │             ▲
              │                         ▼             │
              └──────────────────▶ journal (WAL) ── recovery
```

- `internal/clock`: `Clock` interface; `Virtual` (event-queue timer heap) and
  `Real` adapter. No other package calls `time.Now`.
- `internal/policy`: pure decision function shared by the live path and simulator.
- `internal/provider`: inverse-CDF price/latency sampling, virtual-clock token
  bucket, per-key cost ledger, ctx cancel/deadline.
- `internal/dispatcher`: batch queue (size/age/rescue), rescue race (earlier
  result delivered, both charged), per-provider circuit breaker.
- `internal/estimate`: log-linear quantile sketch with a relative error bound,
  sliding window per (provider, class), conservative cold-start priors.
- `internal/journal` / `internal/recovery`: framed WAL and idempotency-key replay.
- `internal/admission`: per-tenant buckets, bounded latest-safe-start priority
  queue (interactive before deferrable).
- `internal/gateway`: HTTP `/decide` and `/dispatch`, JSON or SSE.
- `internal/otel`, `internal/explain`: spans and a bounded decision log.
- `internal/sim`, `sweeps`, `internal/loadgen`: deterministic evaluation.

## 4. Model

`types.Mode` has three values: `Realtime`, `Batch`, `Reject` (with a safe
`String()` wire token). `Decision{Mode, RescueAt, Reason}`;
`Estimates{RealtimeQ, BatchQ, Healthy}`.

## 5. Scheduling

```
remaining   = task.deadline - now
steps_left  = max(1, expected_steps - step)      (integer arithmetic)
budget      = remaining / steps_left
if deferrable and budget > BatchQ + margin:  Batch, rescue at max(now, now + budget - RealtimeQ - margin)
elif not Healthy:                             Realtime if remaining >= RealtimeQ + margin, else Reject
elif budget >= RealtimeQ:                     Realtime
elif remaining >= RealtimeQ:                  Realtime (task can still finish)
else:                                         Reject
```

- A rescue starts a duplicate real-time call. The earlier completion is
  delivered; **both calls are charged**.
- Quantiles come from the sliding-window sketch per (provider, size class). Cold
  start uses conservative priors (default 2s).
- Batch submissions flush on size (`MaxBatch`), age (`MaxAge`) or the earliest
  rescue deadline (`RescueAt`).
- The margin is configurable (`policy.WithMargin`, default 10 ms).

## 6. Overload

Per-tenant token buckets driven by the injected clock; bounded priority heap
ordered by (interactive before deferrable, latest-safe-start, arrival). Drain
stops at an unservable interactive head so deferrable work never overtakes it.
Unknown tenants are capped (`MaxTenants`). Duplicate queued idempotency keys are
coalesced. Every shed, defer, accept and expiration is journaled with its reason.

## 7. Durability and semantics

- The journal frames records as `uint32 length | uint32 crc32c | JSON payload`.
  The gateway `AppendSync`s the intent before calling a provider; the dispatcher
  group-commits results on an interval.
- On darwin `platformSync` issues `fcntl(F_FULLFSYNC)` and falls back to
  `os.File.Sync`. Other platforms use `os.File.Sync`.
- Clients get one result per idempotency key. Provider calls are **at least
  once**: a crash between the provider charge and the synced result leaves a
  pending intent and can duplicate a charge, which recovery counts.
- `recovery.New(path).Reconcile()` keys deliveries by idempotency key (first
  result wins), sums every result charge including duplicates, lists pending
  intents and attributes charges per client.
- A torn final frame is discarded and counted; corruption followed by more data
  returns `ErrCorrupt`.

## 8. Invariants

1. One delivered result per idempotency key.
2. Every accepted call ends as completed, failed, or explicitly expired.
3. Recorded cost equals the sum of provider-side charges (including rescues).
4. No interactive call waits behind a deferrable one.

They are checked by property tests (dispatcher I3), an admission overload test
(I4), a recovery kill -9 boundary matrix (I1/I3), and 500-seed chaos campaigns
(I1–I4).

## 9. Performance

Measured by `slackline bench` into `bench/ledger.jsonl`; the README ledger block
is rendered from those rows and validated by `tools/claims`. Targets: handler
p99 < 1 ms excluding fsync; group commit p99 < 15 ms; 20k decisions/s. Latest
measurements are in the README; the host is a 10-core arm64 Mac.

## 10. Evaluation

Deterministic simulator (`internal/sim`) sharing policy, providers, dispatcher
and estimator. Baselines: all-realtime, all-batch, fixed-threshold and the
clairvoyant oracle. `sweeps` varies deadline tightness and step-estimate error,
reports 95% CIs over 30 seeds and renders `bench/sweep/pareto.{json,md,svg}`;
`slackline tradeoffs` turns that into `docs/trade-offs.md`.

## 11. Layout

```
cmd/slackline/           demo, explain, sweep, tradeoffs, bench CLIs
internal/clock types policy provider dispatcher estimate scheduler
internal/journal recovery explain otel gateway admission
internal/sim loadgen ledger chaos
sweeps/ tools/{statusgen,claims}
bench/{ledger.jsonl,sweep,demo} docs/ milestones/ scripts/demo.sh
```
