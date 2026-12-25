---
id: SL-W01
status: done
gate: real-integration
deps: [SL-E04]
evidence:
  - "provider/openai, provider/anthropic, provider/gemini: timeout+ctx, retry+jitter, Retry-After, circuit breaker, usage-based cost, SSE streaming, Ping"
  - "golden tests against redacted fixtures; cost literal assertions; key never in errors"
  - "docs/REAL_PROVIDER_GUIDE.md"
---

# SL-W01 — Real provider adapters (W1)

Shared HTTP machinery in `internal/httpx`; adapters implement
`provider.Provider`, `StreamingProvider` and `Pinger`. Simulated provider remains
the default for tests.
