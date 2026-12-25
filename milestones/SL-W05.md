---
id: SL-W05
status: done
gate: real-integration
deps: [SL-W01]
evidence:
  - "internal/reconcile: journal vs JSON/CSV billing, tolerances, duplicate detection, deterministic reports"
  - "10k-row billing export test with 0.04% drift within 0.1% tolerance"
  - "internal/costanomaly: Welford >2-sigma detector; slackline reconcile CLI"
  - "docs/COST_ATTRIBUTION.md"
---

# SL-W05 — Cost accounting audit (W5)
