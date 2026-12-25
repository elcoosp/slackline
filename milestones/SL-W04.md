---
id: SL-W04
status: done
gate: real-integration
deps: [SL-W01]
evidence:
  - "gateway: CORS, hashed per-API-key rate limit (429 + Retry-After), MaxResponseBytes, /readyz deep checks"
  - "shared metrics.Registry with decision latency, api key limits, dedup, breaker gauge"
  - "SSE delta streaming for StreamingProvider"
  - "w4_test.go covers all six features"
---

# SL-W04 — Gateway production hardening (W4)
