# Trade-offs: cost per task vs SLO violations

Generated from `bench/sweep/pareto.json` by `slackline tradeoffs`; regenerate with `scripts/demo.sh`.
Costs are USD per task; violation rate is the fraction of tasks that missed their deadline
or were rejected. Confidence intervals are 95% over the sweep seeds.

## Headline findings

- deadline=1.5s expected_steps=3: cheapest zero-violation strategy is `oracle` at 0.1100/task (oracle ties or matches it); all-realtime costs 0.1500 (27% more)
- deadline=1.5s expected_steps=5: cheapest zero-violation strategy is `all-realtime` at 0.1500/task (oracle ties or matches it); all-realtime costs 0.1500 (0% more)
- deadline=3s expected_steps=3: cheapest zero-violation strategy is `all-batch` at 0.0300/task (oracle ties or matches it); all-realtime costs 0.1500 (80% more)
- deadline=3s expected_steps=5: cheapest zero-violation strategy is `all-batch` at 0.0300/task; oracle costs 0.1700; all-realtime costs 0.1500 (80% more)
- deadline=6s expected_steps=3: cheapest zero-violation strategy is `all-batch` at 0.0300/task (oracle ties or matches it); all-realtime costs 0.1500 (80% more)
- deadline=6s expected_steps=5: cheapest zero-violation strategy is `all-batch` at 0.0300/task (oracle ties or matches it); all-realtime costs 0.1500 (80% more)

## Where batch loses

- deadline=1.5s expected_steps=3: all-batch violates 100% of tasks despite costing 0.0300/task
- deadline=1.5s expected_steps=5: all-batch violates 100% of tasks despite costing 0.0300/task
- all-batch was SLO-safe in 4 of 6 sweep points

## Full sweep

| deadline | expected steps | strategy | cost/task | 95% CI | violation rate | 95% CI |
|---|---|---|---|---|---|---|
| 1.5s | 3 | all-realtime | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 1.5s | 3 | all-batch | 0.0300 | [0.0300, 0.0300] | 1.000 | [1.000, 1.000] |
| 1.5s | 3 | fixed-threshold | 0.1700 | [0.1700, 0.1700] | 0.000 | [0.000, 0.000] |
| 1.5s | 3 | oracle | 0.1100 | [0.1100, 0.1100] | 0.000 | [0.000, 0.000] |
| 1.5s | 5 | all-realtime | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 1.5s | 5 | all-batch | 0.0300 | [0.0300, 0.0300] | 1.000 | [1.000, 1.000] |
| 1.5s | 5 | fixed-threshold | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 1.5s | 5 | oracle | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 3s | 3 | all-realtime | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 3s | 3 | all-batch | 0.0300 | [0.0300, 0.0300] | 0.000 | [0.000, 0.000] |
| 3s | 3 | fixed-threshold | 0.0600 | [0.0600, 0.0600] | 0.000 | [0.000, 0.000] |
| 3s | 3 | oracle | 0.0300 | [0.0300, 0.0300] | 0.000 | [0.000, 0.000] |
| 3s | 5 | all-realtime | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 3s | 5 | all-batch | 0.0300 | [0.0300, 0.0300] | 0.000 | [0.000, 0.000] |
| 3s | 5 | fixed-threshold | 0.1800 | [0.1800, 0.1800] | 0.000 | [0.000, 0.000] |
| 3s | 5 | oracle | 0.1700 | [0.1700, 0.1700] | 0.000 | [0.000, 0.000] |
| 6s | 3 | all-realtime | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 6s | 3 | all-batch | 0.0300 | [0.0300, 0.0300] | 0.000 | [0.000, 0.000] |
| 6s | 3 | fixed-threshold | 0.0875 | [0.0875, 0.0875] | 0.000 | [0.000, 0.000] |
| 6s | 3 | oracle | 0.0300 | [0.0300, 0.0300] | 0.000 | [0.000, 0.000] |
| 6s | 5 | all-realtime | 0.1500 | [0.1500, 0.1500] | 0.000 | [0.000, 0.000] |
| 6s | 5 | all-batch | 0.0300 | [0.0300, 0.0300] | 0.000 | [0.000, 0.000] |
| 6s | 5 | fixed-threshold | 0.0600 | [0.0600, 0.0600] | 0.000 | [0.000, 0.000] |
| 6s | 5 | oracle | 0.0300 | [0.0300, 0.0300] | 0.000 | [0.000, 0.000] |

## Pareto frontier

| point | cost/task | violation rate |
|---|---|---|
| all-batch/d3s/x3 | 0.0300 | 0.000 |
