# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project adheres
to [Semantic Versioning](https://semver.org/).

## [0.2.2] - 2026-12-30

### Added

- Real-provider configuration: `real_providers` selects OpenAI, Anthropic or
  Gemini per gateway mode with model, base URL and per-million prices, and
  `secrets` chooses how `api_key` names resolve (env, file, Vault KV v2, cloud
  CLI). Validation rejects duplicate mode claims, unknown vendors, negative
  prices and mismatched secret blocks; simulated provider blocks are optional
  for modes a real vendor covers.
- `internal/bootstrap`: builds one provider per mode from a validated config,
  falling back to the simulated provider, resolving keys through
  `internal/secrets` with value-free audit hooks, and applying configured
  retries, timeouts and a default circuit breaker.
- `deploy/staging` now accepts `-config` / `SLACKLINE_CONFIG`: real adapters
  honour configured HTTP limits, share one metrics registry with the gateway,
  and are probed by `/readyz` via `Ping`. Included
  `deploy/staging/slackline.real.example.json`; without a config the server
  keeps its built-in simulated providers.

## [0.2.1] - 2026-12-29

### Added

- Proactive rate-limit compliance for real providers: OpenAI and Anthropic
  adapters parse vendor rate-limit headers, publish `rate_limit_remaining`, wait
  until the reset when the last response reported zero remaining (within the
  retry budget), and fail fast with `httpx.ErrRateLimited` when the reset is
  further away. Gemini exposes no rate-limit headers.

## [0.2.0] - 2026-12-25

Real-world integration release: real provider adapters, secrets/config, observability
verification, gateway hardening and cost accounting.

### Added

- **Real provider adapters** `provider/openai`, `provider/anthropic`, `provider/gemini`:
  timeouts + context cancellation, retry with jittered backoff honoring `Retry-After`,
  per-provider circuit breaker (closed/open/half-open), usage-based cost accounting
  with configurable price tables, SSE streaming deltas, `Ping` health check.
  Golden tests against recorded (redacted) response fixtures, plus
  `docs/REAL_PROVIDER_GUIDE.md`.
- **Secrets and configuration** `internal/secrets` (Env, File, Vault KV v2, cloud CLI
  providers; redacted `Secret` type; value-free audit log) and `internal/config`
  (validated JSON schema, unknown fields rejected, hot-reload manager). Admission
  gains per-tenant minute quotas and `SetTenantConfig` for hot reload.
- **Observability** Prometheus-text `internal/metrics` registry, OTel metric helpers,
  in-process OTLP collector load test (2000 spans, zero loss), Grafana dashboard JSON,
  Prometheus alert rules, staging docker-compose stack with Tempo/Mimir/Loki/Grafana,
  and `docs/OBSERVABILITY.md`.
- **Gateway** CORS, per-API-key token-bucket rate limiting (hashed keys, 429 +
  Retry-After), response size cap, `GET /readyz` (journal sync + provider `Ping`),
  shared metrics registry, SSE `delta` streaming for `StreamingProvider`.
- **Cost accounting** `internal/reconcile` journal-vs-billing reconciliation over JSON
  or CSV, `internal/costanomaly` >2σ detector, `slackline reconcile` CLI,
  `docs/COST_ATTRIBUTION.md`, 10k-row <0.1% drift test.

## [0.1.1] - 2026-12-24

Production-readiness hardening delivered by a four-agent swarm.

### Added

- Gateway: `GET /healthz`, `GET /metrics` (Prometheus text counters), request-ID
  echo (`X-Request-Id`), 415 on non-JSON bodies, graceful `Serve(ctx, listener)`.
- Public library API at the module root (`package slackline`) with type aliases
  and constructors; `docs/library.md`, `CONTRIBUTING.md`, `Makefile`.
- Journal: sequence numbers resume on reopen of an existing WAL; recovery
  exposes pending intent details; seeded crash-at-boundary chaos scenario.
- `docs/crash-semantics.md` documenting at-least-once provider charges.

### Fixed

- Provider: rejects non-finite config, defensive copies, cancellation checked
  before charging, deadline boundary.
- Dispatcher: mutex-protected state, breaker backoff saturation, no rescue after
  deadline, queue memory release, rejected outcomes marked.
- Policy/estimate/scheduler: overflow and NaN guards, per-series estimator
  windows, correct class attribution for flushed outcomes.
- Journal: 0600 file mode, redaction on every append.

## [0.1.0] - 2026-12-24

The first release ships the deterministic realtime-vs-batch scheduler, its
gateway, durable journal, recovery, simulator, and the evidence ledgers behind
all gates G0–G6.

### Milestones

- **SL-P0-01 — Gateway compile fix and Mode wire mapping**: single `HandleDispatch`, safe lowercase mode tokens, one JSON response per request, and a clean build.
- **SL-P0-02 — Honest module, repo hygiene, real quickstart**: correct module path, tidy repository layout, and a runnable quickstart.
- **SL-P0-03 — Real CI, valid lint config, milestone ratchet**: build, vet, gofmt, lint, race tests, and the milestone ledger validated in CI.
- **SL-P1-01 — Virtual clock with event queue and real-clock adapter**: deterministic timers ordered by deadline then creation, plus the single wall-clock adapter.
- **SL-P1-02 — Provider rewrite**: seeded price and latency CDF sampling, token-bucket rate limits, failures, idempotency-keyed charges, and explicit call times.
- **SL-P1-03 — Policy with health, rejection, clamped rescue and golden timelines**: deterministic decision function with safety margin, health fallback, and golden timelines.
- **SL-P1-04 — Dispatcher: batch queue, rescue race, circuit breaker**: bounded batch queue, size/age/rescue flush, duplicate-charge accounting, and breaker backoff.
- **SL-P2-01 — Framed journal with CRC, group commit and clean shutdown**: length and CRC32C framing, group commit, platform sync, torn-tail handling, and redaction.
- **SL-P2-02 — Recovery keyed by idempotency key**: one delivered result per key, pending intents, and all charges counted including rescued duplicates.
- **SL-P3-01 — Gateway rewrite**: body caps, timeouts, idempotency cache, journal-first intents, cancellation propagation, and JSON/SSE responses.
- **SL-P3-02 — Admission: virtual buckets, bounded priority queue, journaled decisions**: per-tenant virtual tokens, bounded priority queue, and journaled shed/defer decisions.
- **SL-P3-03 — Quantile sketches, priors, and a real scheduler**: sliding-window quantile estimation with conservative priors and a scheduler that routes on measured estimates.
- **SL-P4-01 — Real OpenTelemetry, bounded decision log, explain CLI**: OTel tracing, a bounded decision log, and deterministic task explanations.
- **SL-P4-02 — Simulator, baselines, sweeps and Pareto figures**: deterministic simulator with oracle baseline, confidence intervals, Pareto sweeps, and SVG figures.
- **SL-P4-03 — Open-loop load generator, percentiles and measured ledger**: open-loop load generation with percentile reporting and ledger rows.
- **SL-P5-01 — Real seeded chaos**: seeded brownout, clock jumps, and ENOSPC injection checking invariants I1–I4.
- **SL-P5-02 — Security controls**: journal redaction, header sanitization, tenant isolation, and a clean govulncheck.
- **SL-P5-03 — Fuzzers for journal, gateway and sketch decoding**: fuzz targets and committed corpora with a nightly workflow.
- **SL-P6-01 — Ledger and CLAIMS validator**: ledger-backed README numbers and a validator that enforces every published claim.
- **SL-P6-02 — Trade-offs doc, demo script, v0.1.0**: generated trade-offs document, runnable demo script, and the v0.1.0 release.

### Added

- Stable public API at the module root (`slackline`): scheduling types, virtual and real clocks, simulated providers, estimator, dispatcher, scheduler, journal and recovery helpers, gateway server helper, and task explanation.
- `docs/library.md` quickstart and API tour.
- `CONTRIBUTING.md` development and review guide.
- `Makefile` targets for build, vet, tests, race tests, lint, sweeps, benchmarks, and claims validation.
- End-to-end runnable `Example` using only the public API.
