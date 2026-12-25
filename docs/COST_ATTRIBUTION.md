# Cost Attribution and Reconciliation

Slackline records what it believes every provider call cost in the journal, and
`slackline reconcile` compares that ledger with a provider billing export. This
document defines the cost formula, attribution dimensions, duplicate handling,
rounding, the reconciliation workflow and the anomaly threshold used by
`internal/costanomaly`.

## Cost formula

For token-billed providers, the expected USD cost of one call is:

```
cost_usd = (input_tokens * input_price_per_1m + output_tokens * output_price_per_1m) / 1_000_000
```

Prices are expressed in USD per **one million** tokens. `costanomaly.PriceTable`
holds the table and `Expected(provider, usage)` applies the formula and the
rounding rule below. The reference table shipped in examples and tests is:

| Provider | Input unit | Input price (USD / 1M) | Output unit | Output price (USD / 1M) |
|----------|------------|------------------------|-------------|-------------------------|
| `realtime` | token | 3.00 | token | 15.00 |
| `batch` | token | 1.50 | token | 7.50 |

The simulated providers used by the demo and simulator sample a per-call price
from their configured price CDF instead of token counts (`provider.Config.Prices`);
`batch-sim` in the demo charges `0.01` per call. Production adapters should map
their provider's billed unit (per-call or per-token) onto the same `Cost` field
in the journal result record and the billing export.

## Attribution dimensions

Every `journal.TypeResult` record carries the attribution dimensions:

| Dimension | Journal field | Meaning |
|-----------|---------------|---------|
| Tenant | `tenant` | Billing owner used for per-tenant rollups |
| Task | `task_id` | Agent task that issued the call |
| Client | `client_id` | Calling client, when distinct from the task |
| Idempotency key | `idempotency_key` | Primary key for charges and reconciliation |
| Provider | `provider` | Billing provider that performed the call |
| Mode | `mode` | `realtime` or `batch` execution mode |
| Time | `at_unix_nano` | Charge timestamp |
| Cost | `cost` | Charge in USD for that call |

The idempotency key is the primary attribution key: all costs for the same key
are summed, then rolled up by tenant, task, provider and mode. Billing exports
that include optional `tenant` or `task_id` columns are tolerated, but
reconciliation itself is keyed by `idempotency_key`.

## Rescue and duplicate handling

Slackline calls providers **at least once**:

- A deferred batch call can be rescued by a duplicate realtime call. The
  earlier completion is delivered to the client, and **both calls are charged**
  (invariant I3). The journal therefore contains two `result` records with the
  same idempotency key; reconciliation sums both ledger charges and expects the
  billing export to contain both charges under that key.
- A crash between the provider charge and a persisted result can replay the
  call, producing another charge for the same key. Again every result record is
  summed.
- A billing row whose `charge_id` repeats for the same idempotency key is an
  export duplicate, not a second provider charge. The repeated row is ignored
  and counted as `ignored_duplicate_charges`; the key is marked `duplicate`.
- Keys with more than one kept charge on either side are flagged `duplicate`
  but compared on their totals. Reconciliation never drops a legitimate rescue
  or replay charge.

## Rounding

- Per-call token-based estimates are rounded half away from zero to **micro-USD**
  (6 decimal places): `math.Round(cost * 1e6) / 1e6`.
- Journal `Cost` values and billing export amounts are compared as given.
  Totals are the sum of the per-call amounts; they are not re-rounded per key.
- Delta is `billed - ledger`. Percent is `delta / ledger * 100`; when the ledger
  amount is zero and the billed amount is non-zero, percent is reported as
  `100`.
- A key **matches** when `|delta| <= max(abs_tolerance, |ledger| * percent_tolerance / 100)`.
  Defaults: `abs_tolerance = 0.000001` USD (1 micro-USD) and
  `percent_tolerance = 0.1` percent. This tolerates sub-0.1% drift in large
  exports while still flagging real mismatches.

## Reconciliation workflow

1. Export the journal WAL from the gateway (or any `journal.ReadAll`-readable
   WAL with `result` records).
2. Download the provider billing export. Accepted JSON shapes:
   an array of rows, or an object with an `entries`, `charges`, `rows` or
   `items` array, or a single row object. Row fields accept the canonical names
   and common aliases:

   ```json
   [
     {"charge_id": "ch-001", "idempotency_key": "idem-001", "amount": 0.05},
     {"charge_id": "ch-002", "idempotency_key": "idem-002", "cost": "0.07", "provider": "realtime"}
   ]
   ```

   Accepted CSV headers (case, spaces and hyphens are normalized):
   `idempotency_key` (or `key`), `amount` (or `cost`, `billed`,
   `charge_amount`, `total`), and optional `charge_id` (or `transaction_id`,
   `id`), `provider`, `tenant`, `task_id`.

3. Run:

   ```sh
   slackline reconcile -journal bench/demo/journal.wal -billing billing.csv
   slackline reconcile -journal journal.wal -billing billing.json -json
   ```

   `.csv` files are auto-detected by extension, and content without a JSON
   opening bracket is sniffed as CSV. Use `-csv` to force CSV parsing,
   `-abs-tolerance` and `-percent-tolerance` to override the defaults.

4. Read the per-key report. Statuses are:

   | Status | Meaning |
   |--------|---------|
   | `match` | Totals agree within tolerance |
   | `mismatch` | Both sides charged the key, but the delta exceeds tolerance |
   | `missing_in_billing` | Journal has charges, billing has none |
   | `missing_in_ledger` | Billing has charges, journal has none |

   Each row reports ledger, billed, delta, percent, record counts and ignored
   duplicate charges. Entries are sorted by idempotency key, so reports are
   byte-for-byte deterministic for a given input and tolerance pair.

5. The command exits `0` only when there are no unexplained mismatches
   (`mismatch`, `missing_in_billing` or `missing_in_ledger`); otherwise it
   prints the report and exits non-zero. Re-run after fixing the export, or
   adjust tolerances only when the drift is explained by provider rounding.

## Anomaly thresholds

`internal/costanomaly` watches actual cost against an estimate (the prior
estimate or `PriceTable.Expected` from token counts) per provider:

- It keeps Welford statistics for the residual `actual - estimated` and for
  `actual`, over a bounded sliding window of the last `MaxHistory` observations
  (default 128).
- `MinSamples` (default 8) observations warm the baseline; during warmup
  nothing is flagged.
- After warmup a call is flagged when `residual - mean > Sigma * sigma`, with
  `Sigma = 2` and `sigma` the population standard deviation of the residual
  window. Only positive deviations (cost overruns) are flagged.
- When the baseline is flat (`sigma == 0`), a relative floor of
  `Epsilon * max(|mean|, 1)` (default `Epsilon = 1e-9`) prevents zero-width
  bands; a genuine increase above the flat mean still flags.
- `Summary()` returns counter-friendly totals (`observations`, `anomalies`,
  `clean`, `providers`) and `Stats(provider)` / `AllStats()` expose the
  per-provider Welford mean/stddev plus observation and anomaly counters.
