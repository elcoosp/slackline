---
id: SL-E01
status: done
gate: production
deps: [SL-P6-02]
evidence:
  - "/healthz, /metrics (Prometheus text), X-Request-Id echo, 415 non-JSON, Serve(ctx, listener) graceful shutdown"
  - "internal/gateway/hardening_test.go covers healthz, request ids, metrics, 415, error shapes, shutdown"
---

# SL-E01 — Gateway production hardening

Merged from PR elcoosp/slackline#2; request-id fallback uses an atomic counter
(no wall-clock reads), verified by the wall-clock grep gate.
