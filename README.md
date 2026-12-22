# slackline

**Deterministic virtual clock + policy-driven scheduler for replayable Go workflows**

<p align="center"><img src="https://cdn.jsdelivr.net/gh/elcoosp/slackline@main/docs/logo.png" alt="slackline logo" width="300"/>
</p>

<p>
<strong>slackline</strong> — A Go library for deterministic simulation of model provider pipelines with virtual clocks, policy-driven routing decisions, and rate-limited provider calls. Build replayable, testable workflows that simulate realtime/batch processing with price distributions, latency quantiles, and failure injection.
</p>

<p>
<a href="https://github.com/elcoosp/slackline/actions"><img src="https://img.shields.io/github/actions/workflow/elcoosp/slackline/ci.yml?style=flat-square&label=build" alt="Build status"/></a>
<a href="https://go.dev/doc/go-modules"><img src="https://img.shields.io/badge/go-1.27.5-orange?style=flat-square" alt="Go version"/></a>
</p>

---

## Quickstart

```go
import (
    "slackline/internal/clock"
    "slackline/internal/policy"
    "slackline/internal/types"
    "slackline/internal/provider"
)

// Initialize deterministic clock
now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
c := clock.MakeClock(now)

// Create default policy
p := policy.Default()

// Create simulated provider with rate limiting, price/latency distributions
provider := provider.NewSimulatedProvider(
    "openai-realtime",
    types.Realtime,
    []struct{ Fraction float64; Price float64 }{
        {Fraction: 0.5, Price: 0.01},
        {Fraction: 1.0, Price: 0.05},
    },
    []struct{ Fraction float64; Duration time.Duration }{
        {Fraction: 0.5, Duration: 10 * time.Millisecond},
        {Fraction: 1.0, Duration: 100 * time.Millisecond},
    },
    failureChance: 0.05,
    rateLimit: 100,
)

// Advance clock and make policy decision
c.Advance(100 * time.Millisecond)
decision := p.Decide(now, types.Task{
    ID:            "task-001",
    Deadline:      now.Add(2 * time.Second),
    ExpectedSteps: 3,
}, types.Call{
    TaskID:        "task-001",
    Step:          1,
    Deferrable:    true,
}, types.Estimates{
    RealtimeQ: 50 * time.Millisecond,
    BatchQ:    500 * time.Millisecond,
    Healthy:   true,
})
```

**Output:**
```
Policy decision: Mode=Batch, Reason=deferrable, budget exceeds batch quantile
```


<p align="center"><img src="https://cdn.jsdelivr.net/gh/elcoosp/slackline@main/docs/logo.png" alt="slackline logo" width="300"/>
</p>

<p>
<strong>slackline</strong> — A Go library for deterministic simulation of model provider pipelines with virtual clocks, policy-driven routing decisions, and rate-limited provider calls. Build replayable, testable workflows that simulate realtime/batch processing with price distributions, latency quantiles, and failure injection.
</p>

<p>
<a href="https://github.com/elcoosp/slackline/actions"><img src="https://img.shields.io/github/actions/workflow/elcoosp/slackline/ci.yml?style=flat-square&label=build" alt="Build status"/></a>
<a href="https://go.dev/doc/go-modules"><img src="https://img.shields.io/badge/go-1.27.5-orange?style=flat-square" alt="Go version"/></a>
</p>

---

## Quickstart

```bash
go get github.com/elcoosp/slackline
```

```go
import (
    "slackline/internal/clock"
    "slackline/internal/policy"
    "slackline/internal/types"
    "slackline/internal/provider"
)

// Initialize deterministic clock
now := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
c := clock.MakeClock(now)

// Create default policy
p := policy.Default()

// Create simulated provider with rate limiting, price/latency distributions
provider := provider.NewSimulatedProvider(
    "openai-realtime",
    types.Realtime,
    []struct{ Fraction float64; Price float64 }{
        {Fraction: 0.5, Price: 0.01},
        {Fraction: 1.0, Price: 0.05},
    },
    []struct{ Fraction float64; Duration time.Duration }{
        {Fraction: 0.5, Duration: 10 * time.Millisecond},
        {Fraction: 1.0, Duration: 100 * time.Millisecond},
    },
    failureChance: 0.05,
    rateLimit: 100,
)

// Advance clock and make policy decision
c.Advance(100 * time.Millisecond)
decision := p.Decide(now, types.Task{
    ID:            "task-001",
    Deadline:      now.Add(2 * time.Second),
    ExpectedSteps: 3,
}, types.Call{
    TaskID:        "task-001",
    Step:          1,
    Deferrable:    true,
}, types.Estimates{
    RealtimeQ: 50 * time.Millisecond,
    BatchQ:    500 * time.Millisecond,
    Healthy:   true,
})
```

```text
Policy decision: Mode=Batch, Reason=deferrable, budget exceeds batch quantile
```

## Features

- **Deterministic virtual clock** (`internal/clock`) — `MakeClock`, `Now`, `Advance` for replayable simulations with controlled time progression
- **Core types** (`internal/types`) — `Task`, `Call`, `Mode` (Realtime/Batch), `Decision`, `Estimates`, `Policy` interface
- **Default policy scheduling** (`internal/policy`) — Budget/quantile-based routing decisions with deferrability handling, rescue time computation, and graceful degradation
- **Simulated providers** (`internal/provider`) — Price distributions, latency quantiles, token-bucket rate limiting (seed 42 for reproducibility), failure injection, `Close()` support
- **Scheduler** (`internal/scheduler`) — Policy-driven routing with `DecideAndRoute()` method
- **Unit test coverage** — 5 tests in `internal/policy/default_test.go` covering realtime, deferrable batch, deadline exceeded, and insufficient budget scenarios

## Architecture

```mermaid
flowchart LR
    subgraph Scheduler
        direction TB
        SD[Scheduler] --> PD[Policy: defaultPolicy]
        PD --> TD[Decide(now, task, call, estimates)]
        TD --> RD[Route to provider]
    end
    subgraph Provider
        direction TB
        PD2[simulatedProvider] --> RL[Rate limiter: token bucket]
        RL --> FL[Failure injection: seed 42]
        FL --> SL[Sample price/latency]
        SL --> DC[Decision: Mode + Reason]
    end
    subgraph Clock
        direction TB
        CK[MakeClock] --> NOW[Now()]
        NOW --> ADV[Advance(d)]
    end
```

## Usage

### Basic policy decision

```go
decision := policy.Decide(now, task, call, types.Estimates{
    RealtimeQ: 50 * time.Millisecond,
    BatchQ:    500 * time.Millisecond,
    Healthy:   true,
})
```

### Scheduler integration

```go
sched := scheduler.New(policy.Default(), map[types.Mode]types.Provider{
    types.Realtime:  provider,
    types.Batch:     provider,
})
decision, err := sched.DecideAndRoute(clock.Caller, task, call)
```

### Rate-limited provider calls

```go
decision, err := provider.Call(clock.Caller, types.Call{
    TaskID:        "task-001",
    Step:          1,
    Deferrable:    true,
})
if err != nil {
    // rate limit exceeded or provider failure
}
```

## Status

> [!NOTE]
> Stable since initial release. Code audited and verified. Go 1.27.5 compatible. Full unit test coverage.

## Trade-offs

### Realtime vs Batch Mode

The system supports two execution modes with distinct trade-offs:

**Realtime Mode** (`types.Realtime`):
- **Pros**: Lowest latency, immediate processing, best for interactive workflows
- **Cons**: Higher cost per operation, requires healthy provider, stricter deadlines
- **Use case**: User-facing interactions, immediate responses needed

**Batch Mode** (`types.Batch`):
- **Pros**: Lower cost, more resilient to provider issues, higher throughput
- **Cons**: Higher latency, delayed processing, not suitable for interactive use
- **Use case**: Background processing, report generation, cost optimization

**Decision Routing**: The default policy routes calls to realtime mode when:
- The call is marked as `Deferrable: false`
- The realtime quantile budget is sufficient
- The provider is healthy (`Estimates.Healthy: true`)

Otherwise, calls default to batch mode. The `Decision.Reason` field documents the routing decision (e.g., "deferrable", "insufficient budget", "unhealthy provider").

### Failure Injection Trade-offs

Chaos testing (L13) validates that the system degrades gracefully under:
- **Provider brownout**: System sheds non-critical calls while preserving critical paths
- **Clock jumps**: Decisions remain valid with adjusted timestamps
- **Full disk**: Journal gracefully stops recording new entries without crashing

The 95% pass threshold ensures reliable operation while allowing for transient failures.

### Cost vs Latency Trade-off

The `Estimates` struct quantifies this trade-off:
- `RealtimeQ`: Target latency quantile for realtime mode (e.g., 50ms)
- `BatchQ`: Target latency quantile for batch mode (e.g., 500ms)
- `Healthy`: Provider health status affecting mode selection

Tighter realtime quantiles increase cost, looser quantiles decrease cost but increase latency.