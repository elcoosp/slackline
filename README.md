# slackline

**Deterministic simulation and gateway for realtime-vs-batch LLM scheduling.**

<p align="center"><img src="https://cdn.jsdelivr.net/gh/elcoosp/slackline@main/docs/logo.png" alt="slackline logo" width="300" /></p>

slackline decides, for each LLM call inside an end-to-end task deadline, whether to
run it in realtime (fast, expensive) or defer it to batch (cheap, slow), with a
rescue call when the slack runs out. Everything simulates against an injected
clock with seeded distributions, so a seed reproduces the same decisions and
charges byte for byte.

Status: hardening pass in progress. The build is green (`go build ./...`), and the
package-level capabilities listed below are the ones implemented today. See
[docs/STATUS.md](docs/STATUS.md) for the milestone ratchet and
[docs/architecture.md](docs/architecture.md) for the design.

## Quickstart

The runnable version of this snippet is [`example_test.go`](example_test.go)
(`go test -run Example ./`).

```go
now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
c := clock.NewVirtual(now)
p := policy.New()

prov := provider.NewSimulatedProvider(
    "openai-realtime",
    types.Realtime,
    []struct {
        Fraction float64
        Price    float64
    }{{Fraction: 0.5, Price: 0.01}, {Fraction: 1.0, Price: 0.05}},
    []struct {
        Fraction float64
        Duration time.Duration
    }{{Fraction: 0.5, Duration: 10 * time.Millisecond}, {Fraction: 1.0, Duration: 100 * time.Millisecond}},
    0.05,
    100,
)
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

## Packages

| Package | What it does |
|---|---|
| `internal/clock` | Deterministic clock (`MakeClock`, `Now`, `Advance`) injected into every simulated component |
| `internal/types` | `Task`, `Call`, `Mode` (realtime/batch/reject), `Decision`, `Estimates`, `Policy` |
| `internal/policy` | Pure budget-vs-quantile policy with rescue-time computation and explicit rejection |
| `internal/provider` | Simulated providers: price/latency distributions, token-bucket rate limit, failure injection |
| `internal/gateway` | HTTP `POST /decide` and `POST /dispatch` entry points |
| `internal/journal` | Durable intent journal |
| `internal/recovery` | Journal replay after a crash |
| `internal/admission` | Per-tenant admission control |

## Development

```sh
go build ./...
go vet ./...
go test ./...
```

## License

MIT — see [LICENSE](LICENSE).
