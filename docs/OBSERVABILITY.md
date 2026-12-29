# Observability

slackline exposes its behaviour through OpenTelemetry traces, a Prometheus-text
metrics surface, a provisioned Grafana dashboard and Prometheus alert rules.
This document is the reference for every span and metric name, what each one
means, and what the staging stack can and cannot verify locally.

## Pipeline

```
gateway / providers / journal
        │  OTLP HTTP (POST /v1/traces)
        ▼
otel-collector ──traces──▶ Tempo (trace storage)
        │       ──traces──▶ Mimir (OTLP metrics)
        │       ──logs────▶ Loki
        └───────metrics───▶ Prometheus exporter :8889

slackline :8080/metrics ──scrape──▶ Prometheus ──query──▶ Grafana
                                      │
                                      └─ alert rules (deploy/prometheus/alerts.yml)
```

## Spans

All spans are created by `internal/otel`. `StartDecisionSpan` starts one span
per policy decision; the gateway wraps every decide request around it.

| Span name | Kind | Attributes | Where | Alert on |
|---|---|---|---|---|
| `slackline.decision` | Internal | `policy.mode` (string), `policy.reason` (string), `policy.budget_ns` (int64), `slackline.task_id` (string), `slackline.idempotency_key` (string), optional `slackline.provider` (string), optional `slackline.cost` (float64) | `internal/otel.StartDecisionSpan`, called from `internal/gateway` | Span loss from the exporter (queue drops), or latency derived from span duration exceeding the 1s SLO |

Exporters configured by `NewTracerProvider`:

- `stdouttrace` when `SetupConfig.Stdout` is true (local debugging).
- OTLP HTTP when `SetupConfig.OTLPEndpoint` is set (`POST /v1/traces`, SDK
  batching). The staging server reads `OTEL_EXPORTER_OTLP_ENDPOINT`.

The provider should always be shut down (`tp.Shutdown`) before process exit so
the batch exporter flushes; the load test below asserts that behaviour.

## Metrics

### Emitted by the gateway `/metrics` endpoint

`internal/gateway/metrics.go` renders these four counters on every
`GET /metrics` request:

| Metric | Type | Labels | Meaning | Alert on |
|---|---|---|---|---|
| `decisions_total` | counter | `mode` (`realtime`, `batch`, `reject`) | Policy decisions made | Rate drop to zero during traffic, or a jump in `reject` |
| `provider_calls_total` | counter | `provider` (`rt`, `bt`, ...) | Provider calls started | Denominator for error rate; rate drop while decisions continue |
| `provider_errors_total` | counter | `provider` | Provider calls that returned an error | Error rate `provider_errors_total / provider_calls_total > 1%` |
| `cache_replays_total` | counter | none | Idempotent decide requests served from the idempotency cache | Sudden drop to zero (cache broken) or sustained growth (retry storm) |

### Registered by `internal/otel.Metrics`

`otel.NewMetrics(reg)` registers the names used by the dashboard and alerts on
a `internal/metrics.Registry`. The registry can be rendered as Prometheus text
or bridged to the OTel metrics pipeline. Named-label helpers
(`AddLabels`/`ObserveLabels`/`SetLabels`/`ValueLabels`) were added to
`internal/metrics`; the original single-string-label API is unchanged.

| Metric | Type | Labels | Meaning | Alert on |
|---|---|---|---|---|
| `decisions_total` | counter | `mode` | Policy decisions | Decisions/sec collapse |
| `decision_latency_seconds` | histogram (default buckets `0.001`–`10` s) | `mode` | Decision latency | p99 > 1s for 5m (`SlacklineDecisionLatencyP99High`) |
| `provider_calls_total` | counter | `provider` | Provider calls started | — |
| `provider_errors_total` | counter | `provider` | Provider errors | Error rate > 1% for 5m (`SlacklineProviderErrorRateHigh`) |
| `cache_replays_total` | counter | none | Idempotent cache hits | — |
| `journal_fsync_failures_total` | counter | none | Journal fsync failures | Any increase over 5m (`SlacklineJournalFsyncFailures`) |
| `rate_limit_remaining` | gauge | `provider` | Remaining provider rate-limit tokens | Approaching zero |
| `circuit_breaker_state` | gauge | `provider` | `0` closed, `1` half-open, `2` open | `>= 2` for 1m (`SlacklineCircuitBreakerOpen`) |
| `cost_usd_total` | counter | `provider` | Cumulative provider spend in USD | Burn-rate budget alerts |

Note on wiring: the gateway's `/metrics` currently emits the first table's four
counters, and those are what the staging container serves today. The additional
series (`decision_latency_seconds`, `journal_fsync_failures_total`,
`rate_limit_remaining`, `circuit_breaker_state`, `cost_usd_total`) are defined
and unit-tested through `otel.Metrics`. After the integration merge, the gateway
(decisions, latency, provider calls/errors, cache replays, API-key limits,
breaker state), the real provider adapters (`cost_usd_total`,
`circuit_breaker_state` via `internal/httpx`) and the journal
(`journal_fsync_failures_total` via `journal.Options.Metrics`) record these series
on the shared registry. The provider `rate_limit_remaining` gauge is published from adapter rate-limit
headers (OpenAI/Anthropic; Gemini exposes none), and the OTLP metric exporter is
wired at the deploy layer. Until those call sites are
attached in your deployment, the corresponding
dashboard panels render "no data" in staging. The JSON and alert rules are
already aligned to these exact names.

`cache_replays_total` is intentionally present in both tables so that the
dashboard query works with either emitter.

## Dashboard

`deploy/grafana/slackline-dashboard.json` (uid `slackline-staging`) is a valid
Grafana v39 schema dashboard provisioned automatically by the staging stack.

Panels:

1. Decisions/sec by mode — `sum by (mode) (rate(decisions_total[5m]))`
2. Decision latency p99 — `histogram_quantile(0.99, sum by (le, mode) (rate(decision_latency_seconds_bucket[5m])))`
3. Provider error rate — `sum(rate(provider_errors_total[5m])) / clamp_min(sum(rate(provider_calls_total[5m])), 1e-9)`
4. Provider calls/sec — `sum by (provider) (rate(provider_calls_total[5m]))`
5. `journal_fsync_failures` — `sum(increase(journal_fsync_failures_total[5m]))`
6. `rate_limit_remaining` — `min by (provider) (rate_limit_remaining)`
7. `circuit_breaker_state` — `max by (provider) (circuit_breaker_state)`
8. `cache_replays/sec` — `sum(rate(cache_replays_total[5m]))`
9. Cost — `sum by (provider) (rate(cost_usd_total[5m]))`

## Alerts

`deploy/prometheus/alerts.yml` defines four rules in group `slackline`:

| Alert | Expression | For | Severity |
|---|---|---|---|
| `SlacklineDecisionLatencyP99High` | `histogram_quantile(0.99, sum by (le) (rate(decision_latency_seconds_bucket[5m]))) > 1` | 5m | critical |
| `SlacklineProviderErrorRateHigh` | `sum(rate(provider_errors_total[5m])) / clamp_min(sum(rate(provider_calls_total[5m])), 1e-9) > 0.01` | 5m | critical |
| `SlacklineJournalFsyncFailures` | `increase(journal_fsync_failures_total[5m]) > 0` | 1m | critical |
| `SlacklineCircuitBreakerOpen` | `max by (provider) (circuit_breaker_state) >= 2` | 1m | warning |

Prometheus loads the rules via `deploy/prometheus/prometheus.yml`
(`/etc/prometheus/alerts.yml`). No Alertmanager is deployed in the staging
stack; add one and configure `alerting.alertmanagers` to route notifications.

## Running the staging stack

Prerequisites: Docker Engine with Compose v2 and this repository checked out.

```sh
docker compose -f deploy/docker-compose.staging.yml up --build -d
```

Services:

| Service | Image (pinned tag) | Port | Purpose |
|---|---|---|---|
| `slackline` | built from `deploy/Dockerfile` (`slackline:0.1.1-staging`) | 8080 | Gateway with simulated providers, journal and OTLP traces |
| `otel-collector` | `otel/opentelemetry-collector-contrib:0.115.1` | 4317, 4318 | OTLP ingress for traces, metrics and logs |
| `tempo` | `grafana/tempo:2.6.1` | 3200 | Trace storage |
| `mimir` | `grafana/mimir:2.15.0` | 9009 | Long-term metrics storage (OTLP receiver) |
| `loki` | `grafana/loki:3.3.0` | 3100 | Log storage |
| `prometheus` | `prom/prometheus:v3.1.0` | 9090 | Scrapes `/metrics`, evaluates alerts |
| `grafana` | `grafana/grafana:11.4.0` | 3000 | Dashboard and datasources |

Endpoints once healthy:

- Gateway health: `curl http://127.0.0.1:8080/healthz`
- Gateway metrics: `curl http://127.0.0.1:8080/metrics`
- Prometheus rules: `http://127.0.0.1:9090/rules`
- Grafana: `http://127.0.0.1:3000` — login `admin` / `admin` (staging only;
  change `GF_SECURITY_ADMIN_PASSWORD` before exposing the host)
- Collector Prometheus exporter: `http://127.0.0.1:8889/metrics`

The staging server listens on `:8080`, writes the journal to the
`slackline-journal` volume, and exports traces to
`http://otel-collector:4318`. Use `otel-collector:4317` for gRPC OTLP clients.
This stack is a deployment pattern, not a production hardening: it runs with
default staging credentials, in-memory/single-node storage and no TLS.

Tear down:

```sh
docker compose -f deploy/docker-compose.staging.yml down -v
```

## What is verified locally vs. what needs a real cluster

Verified locally (automated, this repository):

- `internal/metrics`: counters, gauges, histogram quantile interpolation,
  bucket ordering, invalid-observation handling, render determinism and
  concurrency under `-race`.
- `internal/otel`: in-process OTLP HTTP mock collector (`httptest`, decode with
  `go.opentelemetry.io/proto/otlp/collector/trace/v1`). The load test emits
  2000 decision spans from 32 goroutines through the real SDK batch exporter,
  shuts the provider down and asserts every span and attribute arrived, so
  backpressure-induced loss is caught.
- `internal/otel`: `Metrics` helper unit tests covering decision-latency
  recording, provider error rate and all dashboard series, plus
  `BenchmarkRecordDecisionMetrics` and `BenchmarkRecordProviderErrorMetrics`.
- Dashboard JSON parses and contains all required panels; alert YAML parses
  and its metric names match the dashboard and the go constants; Compose
  configuration validates with `docker compose config`; the staging Go binary
  builds.

Not verified locally (needs a real staging cluster):

- Live ingestion through a running `otel-collector` into Tempo, Mimir and Loki
  (no container images were pulled or started here).
- Grafana rendering of the dashboard against real Prometheus data.
- Prometheus rule evaluation and Alertmanager notification delivery.
- End-to-end load against the staging gateway host with real network latency
  and fsync behaviour. The in-process OTLP test has no network loss or
  collector backpressure beyond the mock server.
- The production OTel metrics call sites for latency, fsync failures, rate
  limits, circuit breaker state and cost (see the wiring note above).

Run the local verification:

```sh
go test -race -count=1 ./internal/metrics/ ./internal/otel/
go test -run=^$ -bench=BenchmarkRecord -benchtime=100x ./internal/otel/
docker compose -f deploy/docker-compose.staging.yml config
```
