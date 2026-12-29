# Real provider guide

Slackline ships simulated providers as the default for tests and simulation.
Real HTTP adapters live in `provider/openai`, `provider/anthropic` and
`provider/gemini`; each implements `internal/provider.Provider`,
`provider.StreamingProvider` and `provider.Pinger`.

## Wiring an adapter into the gateway

```go
import (
    "net/http"
    "time"

    slackline "github.com/elcoosp/slackline"
    "github.com/elcoosp/slackline/internal/clock"
    "github.com/elcoosp/slackline/internal/gateway"
    "github.com/elcoosp/slackline/internal/httpx"
    "github.com/elcoosp/slackline/internal/provider"
    "github.com/elcoosp/slackline/provider/openai"
)

clk := clock.NewReal()
oai, err := openai.New(openai.Config{
    APIKey:  os.Getenv("OPENAI_API_KEY"), // resolve through internal/secrets in production
    Model:   "gpt-4o-mini",
    Clock:   clk,
    Timeout: 30 * time.Second,
    Prices:  httpx.PriceTable{InputPer1M: 0.15, OutputPer1M: 0.60},
    Retry:   httpx.RetryPolicy{MaxAttempts: 3, BaseDelay: 200 * time.Millisecond, MaxDelay: 2 * time.Second},
    Breaker: httpx.BreakerConfig{Threshold: 5, OpenFor: 2 * time.Second, MaxOpenFor: 30 * time.Second},
})
if err != nil { return err }

gw, err := gateway.New(gateway.Config{
    Policy:    slackline.NewPolicy(),
    Providers: map[types.Mode]provider.Provider{types.Realtime: oai},
    Clock:     clk,
    ...
})
srv := gw.Server()
srv.Addr = ":8080"
_ = srv.ListenAndServe()
```

The simulated provider remains the default in every test: point adapters at an
`httptest.Server` serving the fixtures in `provider/<vendor>/testdata/`.

## What the adapters do

- **Timeout + cancellation**: every request uses `context.WithTimeout`
  (configurable `Timeout`) and the caller's context; truncated connections map
  to `httpx.ErrTimeout`.
- **Retries**: `429` and `5xx` are retried with exponential backoff plus seeded
  jitter (`Retry`); `Retry-After` is honoured when it fits inside `MaxDelay`.
  `401/403` map to `httpx.ErrTokenExpired` and are never retried.
- **Circuit breaker**: `Breaker.Threshold` consecutive failures open the
  circuit for `OpenFor`, doubling up to `MaxOpenFor`; the next call after the
  window is a single half-open probe. An open circuit returns
  `httpx.ErrCircuitOpen` without touching the network.
- **Streaming**: `CallStream` parses the vendor SSE stream, invokes `onDelta`
  per chunk, and returns the same `CallResult` with the final cost. The gateway
  forwards deltas over `/decide` SSE when the provider implements
  `StreamingProvider`.
- **Cost accounting**: cost = `input_tokens * InputPer1M / 1e6 + output_tokens *
  OutputPer1M / 1e6`, using the provider's usage object; when usage is absent a
  conservative four-bytes-per-token estimate is used. Prices are configuration,
  not hardcoded.
- **Rate-limit compliance**: the client parses each vendor's rate-limit headers
  (OpenAI `x-ratelimit-*-requests`, Anthropic `anthropic-ratelimit-requests-*`)
  into `httpx.RateLimit`, publishes `rate_limit_remaining{provider}` and, when
  the last response reported zero remaining with a reset inside `Retry.MaxDelay`,
  sleeps proactively until the reset before issuing the next request. A reset
  further out fails fast with `httpx.ErrRateLimited` instead of busy-looping.
- **Health**: `Ping(ctx)` performs a lightweight `GET /models` request used by
  the gateway readiness probe.
- **Secrets**: API keys are only sent in headers (`Authorization: Bearer`,
  `x-api-key`, `x-goog-api-key`) and are never written to errors or metrics
  labels. Use `internal/secrets` to resolve them from env/Vault/cloud secret
  managers.

## Provider-specific notes

| Vendor | Endpoint | Auth header | Usage fields | Stream framing |
|---|---|---|---|---|
| OpenAI | `POST /chat/completions` | `Authorization: Bearer` | `usage.prompt_tokens`, `usage.completion_tokens` | `data: {...}` + `[DONE]` |
| Anthropic | `POST /messages` | `x-api-key` + `anthropic-version` | `usage.input_tokens`, `usage.output_tokens` | `message_start` / `content_block_delta` / `message_delta` |
| Gemini | `POST /models/{model}:generateContent` | `x-goog-api-key` | `usageMetadata.promptTokenCount`, `candidatesTokenCount` | `?alt=sse` chunks + `usageMetadata` |

## Golden tests

Each adapter has `testdata/` fixtures captured from the vendor's documented
response shapes (redacted) and tests asserting exact costs, header usage,
error mapping, retries, circuit behaviour and streamed deltas:

```sh
go test ./provider/...
```
