# Configuration and secrets

Slackline keeps configuration and secret material separate:

- `internal/config` loads a JSON document describing providers, tenants,
  gateway limits, provider timeouts and retries. It validates every field at
  startup, rejects unknown fields, and can hot-reload the document by polling.
- `internal/secrets` resolves secret values from the environment, a JSON file,
  Vault KV v2, or a cloud CLI. Resolved values never appear in formatting,
  JSON encoding, logs, errors, or audit events.

Both packages take an injected `clock.Clock`; nothing in them calls the wall
clock directly.

## Startup flow

1. `config.LoadFile(path)` (or `config.Parse(data)`) decodes the JSON with
   unknown fields and trailing data rejected, validates every field with its
   dotted path in the error message, and applies the defaults below.
2. Hand the parsed values to the runtime components:
   `bootstrap.Build(ctx, cfg, opts)` builds one provider per mode (a real
   vendor adapter when `real_providers` claims the mode, otherwise the
   simulated provider from `providers.<mode>`),
   `cfg.TenantConfigs()` feeds `admission.Config`,
   `cfg.Gateway` feeds `gateway.Config` (use the `*Timeout()` helpers), and
   `cfg.Timeouts` / `cfg.Retries` feed the client wrapper that calls providers.
3. For hot reload, create a `config.Manager` and call `Start()`. It polls the
   file on the configured clock, swaps the configuration atomically, and calls
   `OnChange` with the new document. Invalid updates leave the previous
   configuration active and are reported through `OnError`.

## Configuration schema

All durations are integers in milliseconds with an `_ms` suffix. Unknown
fields are an error. Zero values in optional fields select the defaults listed
below.

```json
{
  "providers": {
    "realtime": {
      "name": "realtime-sim",
      "prices": [
        {"fraction": 0.5, "price": 0.02},
        {"fraction": 1.0, "price": 0.05}
      ],
      "latencies": [
        {"fraction": 0.5, "duration_ms": 80},
        {"fraction": 1.0, "duration_ms": 150}
      ],
      "failure_chance": 0.01,
      "rate_limit": 50,
      "burst": 10,
      "seed": 7
    },
    "batch": {
      "name": "batch-sim",
      "prices": [{"fraction": 1.0, "price": 0.01}],
      "latencies": [{"fraction": 1.0, "duration_ms": 300}],
      "failure_chance": 0.0,
      "rate_limit": 0,
      "burst": 0,
      "seed": 2
    }
  },
  "tenants": {
    "acme": {"rate": 10, "burst": 20, "quota_per_minute": 600}
  },
  "default_tenant": {"rate": 5, "burst": 10, "quota_per_minute": 0},
  "gateway": {
    "max_body_bytes": 1048576,
    "read_header_timeout_ms": 5000,
    "read_timeout_ms": 10000,
    "write_timeout_ms": 30000,
    "idle_timeout_ms": 60000,
    "shutdown_timeout_ms": 10000
  },
  "timeouts": {"realtime_ms": 30000, "batch_ms": 120000},
  "retries": {"max_attempts": 3, "base_delay_ms": 100, "max_delay_ms": 2000}
}
```

### Providers

`providers.realtime` and `providers.batch` are required unless a real vendor
in `real_providers` claims that mode. Each simulated provider needs at least
one price point and one latency point that form a valid CDF:

- `fraction` is in `(0, 1]`, monotonically non-decreasing, and the last point
  must be exactly `1.0`.
- `price` is non-negative; `duration_ms` is non-negative.
- `failure_chance` is in `[0, 1]`.
- `rate_limit` is calls per second (`0` disables rate limiting); `burst` is the
  token bucket capacity (`0` means `1` when `rate_limit > 0`).
- `name` defaults to `realtime` or `batch`; `seed` seeds the deterministic RNG.

### Real providers

`real_providers` maps a vendor name (`openai`, `anthropic`, `gemini`) to the
settings for a real adapter built by `internal/bootstrap`:

```json
"real_providers": {
  "openai": {
    "mode": "realtime",
    "api_key": "OPENAI_API_KEY",
    "model": "gpt-4o-mini",
    "base_url": "https://api.openai.com/v1",
    "max_tokens": 256,
    "timeout_ms": 30000,
    "price_input_per_1m": 0.15,
    "price_output_per_1m": 0.60
  }
}
```

| Field | Meaning |
|---|---|
| `api_key` | Required. The **name** of a secret resolved through `secrets`; never the literal key. |
| `mode` | `realtime` (default) or `batch`. At most one vendor may claim each mode. |
| `model` | Overrides the adapter default model. |
| `base_url` | Overrides the vendor API root (proxies, test servers). |
| `max_tokens` | Completion token cap; `0` uses the adapter default. |
| `timeout_ms` | Per-call timeout; `0` uses `timeouts.<mode>_ms`. |
| `price_input_per_1m`, `price_output_per_1m` | USD per million tokens used for usage-based cost. |

A mode covered by a real vendor no longer needs its simulated provider block,
and omitted mode blocks still resolve to the documented defaults. Real
adapters get the configured `retries` policy and a circuit breaker (5
consecutive failures open it for 30s, doubling to 5m). Startup fails with the
secret key name, never its value, when a configured key cannot be resolved.

### Secret resolution

`secrets` selects how `real_providers.*.api_key` names are resolved:

```json
"secrets": {"provider": "env", "prefix": "SLACKLINE_"}
```

| `provider` | Required block | Behavior |
|---|---|---|
| `env` (default) | — | Reads `prefix + key` from the environment (`prefix` defaults to empty). |
| `file` | `file` | JSON object of key names to values, loaded at startup. |
| `vault` | `vault.path` | Vault KV v2; `addr` defaults to `VAULT_ADDR`, token to `VAULT_TOKEN`. Optional `mount` (default `secret`) and `namespace`. |
| `cloudcli` | `cloudcli.command` | Runs a cloud CLI; `args` may contain `{key}`, `json_field` selects a dotted path in JSON output. |

Blocks that do not belong to the selected provider are rejected so a
misconfigured file fails at startup. No credential is ever stored in the
configuration document.

### Tenants

`tenants` maps tenant identifiers to admission settings:

| Field | Meaning |
|---|---|
| `rate` | Token bucket refill rate in calls per second; `0` disables rate limiting. |
| `burst` | Bucket capacity; `0` uses the admission default when `rate > 0`. |
| `quota_per_minute` | Hard cap on admitted calls per fixed one-minute window; `0` disables it. Calls over the quota are shed with reason `tenant quota exceeded`. |

`default_tenant` supplies the settings for tenants not listed in `tenants`.

### Gateway, timeouts and retries

| Field | Default |
|---|---|
| `gateway.max_body_bytes` | `1048576` |
| `gateway.read_header_timeout_ms` | `5000` |
| `gateway.read_timeout_ms` | `10000` |
| `gateway.write_timeout_ms` | `30000` |
| `gateway.idle_timeout_ms` | `60000` |
| `gateway.shutdown_timeout_ms` | `10000` |
| `timeouts.realtime_ms` | `30000` |
| `timeouts.batch_ms` | `120000` |
| `retries.max_attempts` | `3` |
| `retries.base_delay_ms` | `100` |
| `retries.max_delay_ms` | `2000` |

`retries.max_delay_ms` must be greater than or equal to
`retries.base_delay_ms` when both are set.

## Hot reload

```go
mgr, err := config.NewManager(config.ManagerConfig{
    Path:     "/etc/slackline/config.json",
    Interval: 5 * time.Second,
    OnChange: func(cfg config.Config) {
        // Reconfigure admission, providers or the gateway here.
        _ = cfg
    },
    OnError: func(err error) {
        // Log the rejected update; the previous config stays active.
    },
})
if err != nil {
    return err
}
mgr.Start()
defer mgr.Stop()

cfg := mgr.Current() // atomic load, no lock on the hot path
```

- Polling uses `ManagerConfig.Clock` (`clock.NewReal()` by default), so tests
  drive reloads with `clock.NewVirtual` and `Advance`.
- `Reload()` performs one poll synchronously and reports whether the file
  changed. Unchanged content is a no-op.
- A file that fails to parse or validate never replaces the active config;
  the error goes to `OnError` and is returned from `Reload`.
- `Start` and `Stop` are idempotent. `OnChange` runs on the polling goroutine
  and must treat the configuration as immutable.

### Applying tenant changes at runtime

`admission.Admission.SetTenantConfig(tenant, cfg)` installs or updates one
tenant's bucket and quota without recreating the controller. The existing
token balance is preserved and clamped to the new burst; changing the rate
restarts refill accounting at the current time; an unlimited tenant that
becomes limited starts with a full bucket. The method rejects an empty tenant
name, negative parameters, and new tenants beyond `MaxTenants`.

```go
for tenant, tc := range cfg.Tenants {
    if err := adm.SetTenantConfig(tenant, admission.TenantConfig{
        Rate:           tc.Rate,
        Burst:          tc.Burst,
        QuotaPerMinute: tc.QuotaPerMinute,
    }); err != nil {
        // handle cap or validation error
    }
}
```

## Secrets

```go
var provider secrets.TokenProvider
```

All providers implement `secrets.TokenProvider`:

```go
type TokenProvider interface {
    Get(ctx context.Context, key string) (string, error)
}
```

### Never-leaking values

Wrap every resolved value in `secrets.Secret`:

```go
sec := secrets.NewSecret(value)
fmt.Sprint(sec)                    // [redacted]
fmt.Sprintf("%#v", sec)            // secrets.Secret{[redacted]}
json.Marshal(sec)                  // "[redacted]"
slog.Info("token", "value", sec)   // value=[redacted]
raw := sec.Reveal()                // explicit opt-in to the raw value
```

`Secret.String`, `GoString`, `MarshalJSON`, `MarshalText` and `LogValue` never
reveal the value. Errors from the providers include key names, env variable
names, file paths and HTTP status codes, never secret values or CLI output.

### Audit events

Every `Get` call—successful or not—invokes the optional `Audit` hook with an
`AccessEvent`:

```go
type AccessEvent struct {
    Key    string    // key name, not the value
    Source string    // "env", "file", "vault", or "cloudcli"
    OK     bool
    Reason string    // "", "not_found", "invalid_key", "provider_error", ...
    At     time.Time // from the injected clock, never the wall clock
}
```

`Reason` is one of `not_found`, `invalid_key`, `invalid_config`,
`deadline_exceeded`, `cancelled`, or `provider_error` on failure, and empty on
success. Hooks must not block; buffer to a log or sink if the sink is slow.

### Environment provider

```go
p, err := secrets.NewEnvTokenProvider(secrets.EnvConfig{
    Prefix: "SLACKLINE_",
    Audit:  auditHook,
})
token, err := p.Get(ctx, "OPENAI_API_KEY") // reads SLACKLINE_OPENAI_API_KEY
```

Missing or empty variables return `secrets.ErrNotFound`.

### File provider

```go
p, err := secrets.NewFileTokenProvider(secrets.FileConfig{
    Path:  "/run/secrets/slackline.json",
    Audit: auditHook,
})
// File contents: {"OPENAI_API_KEY": "sk-...", "ANTHROPIC_API_KEY": "..."}

err = p.Reload() // atomic swap for key rotation; keeps old values on error
```

The file is loaded eagerly so bad JSON or a missing file fails at startup.

### Vault KV v2 provider

```go
p, err := secrets.NewVaultTokenProvider(secrets.VaultConfig{
    Addr:      "https://vault.internal:8200", // defaults to VAULT_ADDR
    Token:     os.Getenv("VAULT_TOKEN"),       // defaults to VAULT_TOKEN
    Mount:     "secret",                       // default
    Path:      "slackline/providers",
    Namespace: "team-a",                       // optional X-Vault-Namespace
    Audit:     auditHook,
})
token, err := p.Get(ctx, "OPENAI_API_KEY")
```

The provider issues `GET {addr}/v1/{mount}/data/{path}` with the
`X-Vault-Token` header and reads the KV v2 `data.data[key]` string. A missing
path or key maps to `secrets.ErrNotFound`; non-200 responses and non-string
values map to `secrets.ErrProviderFailed`.

### Cloud CLI provider

```go
p, err := secrets.NewCloudCLITokenProvider(secrets.CloudCLIConfig{
    Command:   "aws",
    Args:      []string{"secretsmanager", "get-secret-value", "--secret-id", "{key}", "--output", "json"},
    JSONField: "SecretString",
    Env:       []string{"AWS_PROFILE=prod"},
    Audit:     auditHook,
})
```

Every `{key}` placeholder in `Args` is replaced with the requested key. When
`JSONField` is set, stdout is decoded as JSON and the dotted path is extracted
as a string (for example `data.value` for Azure). When it is empty, stdout is
used as plain text after trimming a trailing newline. The provider verifies at
construction that the command resolves on `PATH`, discards stderr, caps
captured output at 1 MiB, and never includes CLI output in errors or audit
events.
