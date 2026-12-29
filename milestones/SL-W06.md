---
id: SL-W06
status: done
gate: real-integration
deps: [SL-W05]
evidence:
  - "httpx parses rate-limit headers, stores per-provider state, publishes rate_limit_remaining gauge"
  - "proactive wait until reset when remaining=0 within Retry.MaxDelay; fail fast with ErrRateLimited beyond it"
  - "OpenAI x-ratelimit-*-requests and Anthropic anthropic-ratelimit-requests-* parsers wired and tested"
---

# SL-W06 — Rate-limit header compliance

Closes the gap left in v0.2.0: the `rate_limit_remaining` gauge now has a real
call site and requests back off before hitting a zero-remaining limit.
