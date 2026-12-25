---
id: SL-W02
status: done
gate: real-integration
deps: [SL-W01]
evidence:
  - "internal/secrets: Env, File, Vault KV v2, CloudCLI token providers; redacted Secret; value-free audit log"
  - "internal/config: strict schema, validation with field paths, hot-reload Manager"
  - "admission: per-tenant minute quota + SetTenantConfig hot reload"
  - "docs/CONFIGURATION.md"
---

# SL-W02 — Secrets and configuration (W2)
