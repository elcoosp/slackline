# slackline

**Deterministic simulation and gateway for realtime-vs-batch LLM scheduling.**

<p align="center"><img src="https://cdn.jsdelivr.net/gh/elcoosp/slackline@main/docs/logo.png" alt="slackline logo" width="300" /></p>

slackline decides, for each LLM call inside an end-to-end task deadline, whether to
run it in realtime (fast, expensive) or defer it to batch (cheap, slow), with a
rescue call when the slack runs out. Everything simulates against an injected
clock with seeded distributions, so a seed reproduces the same decisions and
charges byte for byte.

Status: gates G0–G6 are green. The package map below reflects what ships; see
[docs/STATUS.md](docs/STATUS.md) for the milestone ratchet with evidence,
[docs/architecture.md](docs/architecture.md) for the design, [docs/trade-offs.md](docs/trade-offs.md)
for sweep-generated trade-offs and [docs/SECURITY.md](docs/SECURITY.md) for the security checklist.

## Quickstart

The runnable version of this snippet is [`example_test.go`](example_test.go)
(`go test -run Example ./`).

```go
now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
c := clock.NewVirtual(now)
p := policy.New()

prov, err := provider.NewSimulated(provider.Config{
    Name:      "openai-realtime",
    Mode:      types.Realtime,
    Prices:    []provider.PricePoint{{Fraction: 0.5, Price: 0.01}, {Fraction: 1.0, Price: 0.05}},
    Latencies: []provider.LatencyPoint{{Fraction: 0.5, Duration: 10 * time.Millisecond}, {Fraction: 1.0, Duration: 100 * time.Millisecond}},
    Seed:      7,
}, c)
if err != nil {
    panic(err)
}
defer prov.Close()

c.Advance(100 * time.Millisecond)
decision := p.Decide(c.Now(), types.Task{
    ID:            "task-001",
    Deadline:      now.Add(2 * time.Second),
    ExpectedSteps: 3,
}, types.Call{
    TaskID:         "task-001",
    Step:           1,
    IdempotencyKey: "idem-001",
    Deferrable:     true,
}, types.Estimates{
    RealtimeQ: 50 * time.Millisecond,
    BatchQ:    500 * time.Millisecond,
    Healthy:   true,
})
fmt.Println(decision.Mode, "|", decision.Reason)
// batch | deferrable, budget exceeds batch quantile
```

## Measured performance

Numbers below are generated from `bench/ledger.jsonl` (`slackline bench`), which
records the commit, Go version, OS/arch, CPU count and exact command for every
row. Re-run `go run ./cmd/slackline bench` to regenerate. `go run ./tools/claims`
validates that every claim below is ledger-backed.

<!-- ledger:start -->
| metric | value | unit | notes |
|---|---|---|---|
| `decision_throughput` | 2.599e+07 | decisions/s | policy decisions per second (single goroutine loop) |
| `loadgen_p99_added` | 42.9 | ms | arrival-relative p99 (includes harness goroutine scheduling) |
| `loadgen_p999_added` | 52.69 | ms | arrival-relative p999 |
| `loadgen_service_p99` | 0.000917 | ms | handler-only p99, excludes client scheduling and fsync |
| `loadgen_throughput` | 1.985e+04 | req/s | open-loop throughput achieved at a 20k req/s target |
| `journal_append_sync_p99` | 13.58 | ms | per-record AppendSync (F_FULLFSYNC on darwin) |
| `journal_group_commit_p99` | 23 | ms | fsync of a grouped batch of journal records |
<!-- ledger:end -->

## Library usage

The module root is the public API (`package slackline`): constructors and type
aliases re-export the internal packages so external modules can import
`github.com/elcoosp/slackline` directly. See [docs/library.md](docs/library.md)
for the full API tour.

```go
import slackline "github.com/elcoosp/slackline"

clk := slackline.NewVirtualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
prov, err := slackline.NewSimulatedProvider(slackline.Config{
    Name: "realtime", Mode: slackline.Realtime,
    Prices:    []slackline.PricePoint{{Fraction: 1.0, Price: 0.05}},
    Latencies: []slackline.LatencyPoint{{Fraction: 1.0, Duration: 80 * time.Millisecond}},
    Seed:      7,
}, clk)
```

## Real LLM providers

Real HTTP adapters for OpenAI, Anthropic and Gemini live in `provider/openai`,
`provider/anthropic` and `provider/gemini`. They implement retries with jitter, a
per-provider circuit breaker, token-based cost accounting, SSE streaming and a
`Ping` readiness probe, and use configurable runtime configuration and secret
providers (`internal/config`, `internal/secrets`). See
[docs/REAL_PROVIDER_GUIDE.md](docs/REAL_PROVIDER_GUIDE.md). The simulated
provider remains the default for tests and the deterministic simulator.

Observability: `docs/OBSERVABILITY.md` (spans, metrics, alerts, dashboard) and
`deploy/` (Grafana dashboard, Prometheus rules, staging compose stack).
Cost accounting: `docs/COST_ATTRIBUTION.md` and `slackline reconcile`.

## HTTP endpoints

`slackline.NewGateway` serves:

| Route | Method | Purpose |
|---|---|---|
| `/decide` | POST | policy decision + provider call (JSON or SSE via `Accept: text/event-stream` / `?stream=1`) |
| `/dispatch` | POST | direct provider call bypassing policy |
| `/healthz` | GET | liveness probe, `{"status":"ok"}` |
| `/metrics` | GET | Prometheus text counters/histograms (decisions, provider calls/errors, latency, cache replays, rate-limit walls, cost, breaker state) |
| `/readyz` | GET | readiness: journal writable + provider `Ping` checks (503 with failing check names) |

Every response echoes `X-Request-Id`; errors are JSON `{"error":"..."}` with
`Content-Type: application/json`. `Gateway.Serve(ctx, ln)` shuts down gracefully
when `ctx` is cancelled.

## Packages

| Package | What it does |
|---|---|
| `internal/clock` | `Clock` interface; `Virtual` with an event-queue timer heap; `Real` wall-clock adapter (only file allowed to call `time.Now`) |
| `internal/types` | `Task`, `Call`, `Mode` (realtime/batch/reject with `String()`), `Decision`, `Estimates`, `Policy` |
| `internal/policy` | Pure budget-vs-quantile policy: health-aware, explicit `Reject`, clamped `RescueAt`, configurable margin, golden timelines |
| `internal/provider` | Simulated providers: inverse-CDF price/latency, seeded rng, virtual-clock token bucket, cost ledger per idempotency key, ctx cancel/deadline |
| `internal/dispatcher` | Batch queue flushing on size/age/rescue, rescue race with first-result-delivered / both-charged, per-provider circuit breaker with bounded backoff |
| `internal/journal` | Framed WAL (`len | crc32c | JSON`), intent synced before provider call, group commit, `F_FULLFSYNC` on darwin, torn-tail recovery |
| `internal/recovery` | Replay keyed by idempotency key: first result wins, duplicate charges counted, pending intents listed |
| `internal/admission` | Per-tenant virtual-clock buckets, bounded priority queue (interactive before deferrable), journaled shed/defer/expire |
| `internal/gateway` | HTTP `/decide` and `/dispatch`: timeouts, body caps, idempotency replay, journal-first intent, JSON or SSE streaming |
| `internal/estimate` | Log-linear quantile sketch (relative error bound) and sliding-window estimator with conservative priors |
| `internal/scheduler` | Wires policy + estimator + dispatcher; feeds observed latencies back into the sketch |
| `internal/otel` | Real OpenTelemetry SDK spans, bounded decision log, stdout + OTLP exporters |
| `internal/explain` | `slackline explain <task>` journal renderer |
| `internal/sim` | Deterministic simulator with four baselines including the clairvoyant oracle |
| `internal/loadgen` | Open-loop Poisson load generator with p50/p99/p999 added and service latency |
| `internal/ledger` | `bench/ledger.jsonl` reader/writer |
| `internal/chaos` | Seeded brownout, clock jumps, ENOSPC fault injection asserting I1–I4 |
| `sweeps` | Deadline/step-error sweeps with 95% CIs, Pareto frontier, Markdown/JSON/SVG rendering |

Each milestone under `milestones/` records its evidence; `docs/STATUS.md` and
`docs/status.json` are generated by `go run ./tools/statusgen`.

## Development

```sh
go build ./...
go vet ./...
go test ./...
```

## License

MIT — see [LICENSE](LICENSE).
