# Slackline security checklist

Status: complete for SL-P5-02 (2026-12-24). Each item names its enforcement point
and the test that proves it.

| # | Control | Enforcement | Test |
|---|---|---|---|
| 1 | Tenant isolation | Per-tenant token buckets; one tenant's exhaustion never affects another; unknown tenants are capped, not auto-vivified unboundedly | `internal/admission.TestTenantIsolation`, `TestTenantCapStopsAutovivification` |
| 2 | Header sanitization | `X-Slackline-Mode` uses `types.Mode.String()` (fixed lowercase ASCII); `X-Slackline-Reason` goes through `sanitizeHeader` (printable ASCII only, CR/LF/NUL stripped, 120-char cap) | `internal/gateway.TestReasonHeaderIsSanitized` |
| 3 | Request body cap | `http.MaxBytesReader` with `Config.MaxBodyBytes` (default 1 MiB) returns 413; bodies must be a single JSON object | `internal/gateway.TestOversizedBodyIs413`, `TestQueueCapsRejectOversizedAdmissionQueue` |
| 4 | Queue and tenant caps | Admission queue is bounded (`MaxQueue`), tenant registry is bounded (`MaxTenants`), dispatcher batch queue is bounded by `MaxBatch` | `internal/admission.TestQueueBounded`, `TestInvariantI4Under5xOverload` |
| 5 | Journal redaction | `journal.Redact` replaces payload values under keys containing token/secret/password/authorization/api_key/cookie/credential (recursively) with `[redacted]`; every append passes through it | `internal/journal.TestRedactionStripsSensitivePayloadFields` |
| 6 | Idempotency / duplicate protection | Gateway requires `Idempotency-Key` (or `call.idempotency_key`) and replays completed results without re-calling the provider | `internal/gateway.TestDuplicateKeyReplaysWithoutSecondProviderCall` |
| 7 | Cancellation propagation | Request context is passed to `provider.Call`; cancellation/deadline aborts before charging | `internal/gateway.TestCancellationPropagatesToProvider`, `internal/provider.TestContextCancellationAndDeadline` |
| 8 | Journal integrity | Frames carry CRC32C; torn tails are discarded; corrupt mid-log data is an error; record length is bounded (16 MiB) | `internal/journal` tests (`TestCorruptionInTheMiddleIsReported`, `TestAbsurdLengthIsNotAllocated`) |
| 9 | Dependency vulnerabilities | `govulncheck ./...` reports `No vulnerabilities found` after upgrading `golang.org/x/net` to v0.64.0 | CI step `Vulnerability scan` |
| 10 | No secrets in logs | Journal payload redaction (#5); gateway never logs request bodies | same as #5 |

## Notes

- The simulated providers are not real network clients; there are no API keys in
  the runtime path. Redaction is defence in depth for payloads forwarded by
  callers.
- `govulncheck` is run in CI (`.github/workflows/ci.yml`) and locally; the last
  local run on 2026-12-24 printed `No vulnerabilities found.`
