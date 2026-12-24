> Superseded by the milestone ratchet in `milestones/` and `docs/STATUS.md`.
> Kept as the original scope statement.

# Slackline: Roadmap (15 days)

Cards are sequential: each depends on the one before it.

| Day | ID | Deliverable | Acceptance |
|---|---|---|---|
| 1 | L01 | Repo, CI, virtual clock | Deterministic replay |
| 2 | L02 | Simulated providers: price, latency, limits, failures | Distributions match config |
| 3 | L03 | Simulator + baselines incl. oracle | Oracle never beaten on its own objective |
| 4-5 | L04 | Deadline policy with rescue (**human-written**) | Golden timelines |
| 6 | L05 | Latency sketches and estimates | Quantile error bounded on known data |
| 7 | L06 | Journal with group commit (**human-reviewed**) | Truncated tail recovered |
| 8 | L07 | Gateway (HTTP, streaming) and dispatcher | Cancel propagates to provider |
| 9 | L08 | Admission, priorities, token buckets | Invariant 4 under 5x overload |
| 10 | L09 | Recovery and reconciliation | `kill -9` at every journal boundary |
| 11 | L10 | OpenTelemetry, decision log, `explain <task>` | Each decision has a reason |
| 12 | L11 | Open-loop load test, profiling | p99/p999 recorded |
| 13 | L12 | Sweeps and Pareto figures | One command |
| 14 | L13 | Chaos: provider brownout, clock jumps, full disk | Invariants 1-4 hold |
| 15 | L14 | README, demo, trade-offs | Fresh clone reproduces |

**Gate (Day 5):** if the policy does not improve on the fixed-threshold baseline, report it and keep the simpler policy.

## Definition of Done
- [ ] Figure: cost per task vs SLO violations, all baselines
- [ ] Sensitivity to wrong step estimates
- [ ] Crash semantics documented, including when a charge can be duplicated

## If late, cut
Local model backend, coalescing, weighted budgets. Never cut the journal tests or the oracle.
