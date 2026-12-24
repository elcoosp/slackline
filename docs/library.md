# Library guide

`github.com/elcoosp/slackline` exposes a stable package at the module root for
embedding the scheduler in another Go program. The implementation lives under
`internal/`; the root package re-exports the supported types as aliases and
provides thin constructors, so the public surface is safe to depend on.

The runnable version of the quickstart below is [`example_test.go`](../example_test.go)
(`go test -run Example ./`).

## Quickstart

```go
now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
clk := slackline.NewVirtualClock(now)

realtime, _ := slackline.NewSimulatedProvider(slackline.Config{
    Name:      "realtime-sim",
    Mode:      slackline.Realtime,
    Prices:    []slackline.PricePoint{{Fraction: 1.0, Price: 0.05}},
    Latencies: []slackline.LatencyPoint{{Fraction: 1.0, Duration: 100 * time.Millisecond}},
    Seed:      1,
}, clk)
defer realtime.Close()

batch, _ := slackline.NewSimulatedProvider(slackline.Config{
    Name:      "batch-sim",
    Mode:      slackline.Batch,
    Prices:    []slackline.PricePoint{{Fraction: 1.0, Price: 0.01}},
    Latencies: []slackline.LatencyPoint{{Fraction: 1.0, Duration: 300 * time.Millisecond}},
    Seed:      2,
}, clk)
defer batch.Close()

disp, _ := slackline.NewDispatcher(slackline.DispatcherConfig{MaxBatch: 1}, clk, realtime, batch)
sched, _ := slackline.NewScheduler(slackline.SchedulerConfig{
    Policy:     slackline.NewPolicy(),
    Clock:      clk,
    Realtime:   realtime,
    Batch:      batch,
    Dispatcher: disp,
    Estimator:  slackline.NewEstimator(slackline.EstimatorConfig{}),
    Quantile:   0.9,
})

task := slackline.Task{ID: "task-001", Deadline: now.Add(6 * time.Second), ExpectedSteps: 3}
call := slackline.Call{TaskID: task.ID, Step: 1, IdempotencyKey: "idem-001", Deferrable: true}

dec, outcomes, err := sched.Route(context.Background(), task, call)
```

The scheduler asks the policy whether the call fits in its per-step budget,
defers deferrable calls with slack to batch, and routes the decision through
the dispatcher. With the single-point distributions above the output is
deterministic: the call is deferred to `batch-sim` at a cost of `0.01` and a
latency of `300ms`.

## API tour

### Scheduling types

| Symbol | What it is |
|---|---|
| `Task`, `Call` | The work item and one provider call inside it. |
| `Mode` | `Realtime`, `Batch`, or `Reject`. `String()` returns the lowercase wire name. |
| `Decision` | The policy output: mode, optional rescue time, and reason. |
| `Estimates` | Realtime and batch latency quantiles plus a health flag. |
| `Policy` | Interface with `Decide(now, task, call, estimates) Decision`. |

### Clocks

| Symbol | What it is |
|---|---|
| `Clock`, `Timer` | The injected time source and single-shot timer. |
| `NewVirtualClock(t)` | Deterministic event-queue clock frozen at `t`; call `Advance`. |
| `NewRealClock()` | Wall-clock adapter for live serving. |

Every simulated component takes a `Clock`; production code should pass
`NewRealClock()`, tests and simulations `NewVirtualClock`.

### Policy, providers, and estimation

| Symbol | What it is |
|---|---|
| `NewPolicy(opts...)` | Default policy; `policy.WithMargin` is available via the internal package for now. |
| `Config`, `PricePoint`, `LatencyPoint` | Simulated provider configuration and CDF points. |
| `Provider`, `CallResult` | Provider interface and one completed call. |
| `NewSimulatedProvider(cfg, clock)` | Deterministic provider with seeded price/latency sampling, rate limits, and per-key charges. |
| `EstimatorConfig`, `EstimatorKey`, `Estimator` | Sliding-window quantile estimator with priors. |
| `NewEstimator(cfg)` | Builds an estimator; zero fields use documented defaults. |

### Dispatch and scheduling

| Symbol | What it is |
|---|---|
| `DispatcherConfig`, `Event`, `Outcome`, `Dispatcher` | Batch queue, rescue race, and circuit breaker. |
| `NewDispatcher(cfg, clock, realtime, batch)` | Builds a dispatcher. `MaxBatch` flushes the queue when full. |
| `SchedulerConfig`, `Scheduler` | Policy wired to measured estimates and a dispatcher. |
| `NewScheduler(cfg)` | Builds a scheduler; `Route` decides, dispatches, and feeds latencies back. |

### Durability and explanation

| Symbol | What it is |
|---|---|
| `Record`, `RecordType`, `JournalOptions`, `Journal` | Framed write-ahead log with CRC32C and group commit. |
| `RecordIntent`, `RecordResult`, ... | Journal record type constants. |
| `OpenJournal(path, opts)` | Opens or creates a journal. |
| `NewRecovery(path)`, `Recovery`, `RecoveryReport`, `Delivered` | Load and reconcile a journal in steps. |
| `Recovers(path)` | Loads and reconciles a journal in one call, keyed by idempotency key. |
| `ExplainTask(path, task, w)` | Writes a deterministic per-task history for a journal. |

### HTTP gateway

| Symbol | What it is |
|---|---|
| `GatewayConfig`, `Gateway`, `DecisionExplain` | Policy and provider wiring for `/decide` and `/dispatch`. |
| `NewGateway(cfg)` | Validates configuration and returns a gateway. |
| `Server(gateway)` | Returns an `*http.Server` with the gateway handler and configured timeouts; set `Addr` and serve. |
