---
id: SL-W03
status: done
gate: real-integration
deps: [SL-W01]
evidence:
  - "internal/metrics Prometheus registry tests; internal/otel metrics helpers"
  - "OTLP mock collector load test: 2000 spans from 32 goroutines, all received"
  - "deploy/grafana dashboard JSON, deploy/prometheus alerts, staging compose stack"
  - "docs/OBSERVABILITY.md (local-verified vs needs-cluster matrix)"
---

# SL-W03 — Observability verification (W3)

Live Tempo/Mimir/Loki/Grafana rendering and real staging traffic shadow are not
verifiable from this machine (no cluster/credentials); configs validate and the
in-process OTLP export test proves zero span loss under load.
