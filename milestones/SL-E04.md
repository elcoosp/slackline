---
id: SL-E04
status: done
gate: production
deps: [SL-P6-02]
evidence:
  - "journal: seq resumes on reopen, no truncation, close idempotency tests"
  - "recovery: PendingIntents helper + tests"
  - "chaos: seeded crash-at-boundary truncation scenarios"
  - "docs/crash-semantics.md"
---

# SL-E04 — Durability and recovery hardening

Merged from PR elcoosp/slackline#4.
