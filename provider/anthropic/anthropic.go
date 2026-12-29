// Package anthropic implements a real Anthropic Messages API provider adapter
// with retries, a circuit breaker, token-based cost accounting and SSE
// streaming. The API key is never logged or included in errors.
package anthropic

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/httpx"
	"github.com/elcoosp/slackline/internal/metrics"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// DefaultBaseURL is the Anthropic API root.
const DefaultBaseURL = "https://api.anthropic.com/v1"

// APIVersion pins the Anthropic API version header.
const APIVersion = "2023-06-01"

// Config configures the Anthropic adapter.
type Config struct {
	APIKey     string
	BaseURL    string
	Model      string
	MaxTokens  int
	Timeout    time.Duration
	Clock      clock.Clock
	HTTPClient *http.Client
	Retry      httpx.RetryPolicy
	Breaker    httpx.BreakerConfig
	Prices     httpx.PriceTable
	Name       string
	Metrics    *metrics.Registry
}

// Provider is a real Anthropic adapter.
type Provider struct {
	cfg    Config
	client *httpx.Client
	clk    clock.Clock
}

var (
	_ provider.Provider          = (*Provider)(nil)
	_ provider.StreamingProvider = (*Provider)(nil)
	_ provider.Pinger            = (*Provider)(nil)
)

// New validates cfg and builds an adapter.
func New(cfg Config) (*Provider, error) {
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, errors.New("anthropic: API key is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.Model == "" {
		cfg.Model = "claude-3-5-sonnet-latest"
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 256
	}
	if cfg.Name == "" {
		cfg.Name = "anthropic"
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.NewReal()
	}
	var breaker *httpx.Breaker
	if cfg.Breaker.Threshold > 0 {
		breaker = httpx.NewBreaker(cfg.Name, cfg.Breaker)
	}
	client := httpx.NewClient(httpx.ClientConfig{
		HTTPClient: cfg.HTTPClient, Timeout: cfg.Timeout, Retry: cfg.Retry,
		Breaker: breaker, Clock: cfg.Clock, Metrics: cfg.Metrics,
		RateLimitParser: parseRateLimit,
	})
	return &Provider{cfg: cfg, client: client, clk: cfg.Clock}, nil
}

// Name returns the provider name.
func (p *Provider) Name() string { return p.cfg.Name }

// Mode returns types.Realtime.
func (p *Provider) Mode() types.Mode { return types.Realtime }

// Close is a no-op.
func (p *Provider) Close() error { return nil }

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type messagesRequest struct {
	Model     string    `json:"model"`
	MaxTokens int       `json:"max_tokens"`
	Messages  []message `json:"messages"`
	Stream    bool      `json:"stream,omitempty"`
}

type messagesResponse struct {
	ID      string `json:"id"`
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
	Usage      struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

func (p *Provider) build(ctx context.Context, call types.Call, stream bool) (*http.Request, error) {
	body := messagesRequest{
		Model:     p.cfg.Model,
		MaxTokens: p.cfg.MaxTokens,
		Messages:  []message{{Role: "user", Content: call.Prompt}},
		Stream:    stream,
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cfg.BaseURL+"/messages", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", p.cfg.APIKey)
	req.Header.Set("anthropic-version", APIVersion)
	if call.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", call.IdempotencyKey)
	}
	return req, nil
}

// parseRateLimit reads the anthropic-ratelimit-* headers (reset is RFC3339).
func parseRateLimit(h http.Header, now time.Time) httpx.RateLimit {
	var rl httpx.RateLimit
	if v := h.Get("anthropic-ratelimit-requests-limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			rl.HasLimit, rl.Limit = true, n
		}
	}
	if v := h.Get("anthropic-ratelimit-requests-remaining"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			rl.HasRemaining, rl.Remaining = true, n
		}
	}
	if v := h.Get("anthropic-ratelimit-requests-reset"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			rl.HasReset, rl.Reset = true, t
		} else if d, err := time.ParseDuration(v); err == nil {
			rl.HasReset, rl.Reset = true, now.Add(d)
		}
	}
	return rl
}

func parseError(_ int, body []byte) (string, error) {
	var e struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &e); err != nil || e.Error.Message == "" {
		return "provider error", nil
	}
	return e.Error.Message, nil
}

// Ping checks connectivity with a lightweight models request.
func (p *Provider) Ping(ctx context.Context) error {
	return p.client.Do(ctx, p.cfg.Name, "ping", func(ctx context.Context) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.cfg.BaseURL+"/models", nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("x-api-key", p.cfg.APIKey)
		req.Header.Set("anthropic-version", APIVersion)
		return req, nil
	}, parseError, func(resp *http.Response) error {
		_, err := bufio.NewReader(resp.Body).Discard(0)
		return err
	})
}

// Call performs a messages call starting at the clock's current time.
func (p *Provider) Call(ctx context.Context, call types.Call) (provider.CallResult, error) {
	return p.CallAt(ctx, p.clk.Now(), call)
}

// CallAt performs a messages call with an explicit start time.
func (p *Provider) CallAt(ctx context.Context, at time.Time, call types.Call) (provider.CallResult, error) {
	var parsed messagesResponse
	err := p.client.Do(ctx, p.cfg.Name, "messages", func(ctx context.Context) (*http.Request, error) {
		return p.build(ctx, call, false)
	}, parseError, func(resp *http.Response) error {
		return json.NewDecoder(resp.Body).Decode(&parsed)
	})
	if err != nil {
		return provider.CallResult{}, err
	}
	in, out := parsed.Usage.InputTokens, parsed.Usage.OutputTokens
	var text strings.Builder
	for _, c := range parsed.Content {
		text.WriteString(c.Text)
	}
	if in == 0 {
		in = httpx.EstimateTokens(call.Prompt)
	}
	if out == 0 {
		out = httpx.EstimateTokens(text.String())
	}
	return p.result(call, at, in, out), nil
}

func (p *Provider) result(call types.Call, at time.Time, in, out int) provider.CallResult {
	finished := p.clk.Now()
	if finished.Before(at) {
		finished = at
	}
	cost := p.cfg.Prices.Cost(in, out)
	if p.cfg.Metrics != nil {
		p.cfg.Metrics.CounterVec("cost_usd_total", "Provider call cost in USD, by provider.").
			AddLabels(map[string]string{"provider": p.cfg.Name}, cost)
	}
	return provider.CallResult{
		ProviderID:     p.cfg.Name,
		IdempotencyKey: call.IdempotencyKey,
		Cost:           cost,
		Latency:        finished.Sub(at),
		StartedAt:      at,
		FinishedAt:     finished,
	}
}

// CallStream performs a streaming messages call, invoking onDelta per text chunk.
func (p *Provider) CallStream(ctx context.Context, call types.Call, onDelta func(text string) error) (provider.CallResult, error) {
	at := p.clk.Now()
	var in, out int
	var text strings.Builder
	err := p.client.Do(ctx, p.cfg.Name, "messages.stream", func(ctx context.Context) (*http.Request, error) {
		return p.build(ctx, call, true)
	}, parseError, func(resp *http.Response) error {
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if !strings.HasPrefix(line, "data:") {
				continue
			}
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			var ev struct {
				Type    string `json:"type"`
				Message struct {
					Usage struct {
						InputTokens int `json:"input_tokens"`
					} `json:"usage"`
				} `json:"message"`
				Delta struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"delta"`
				Usage struct {
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
			}
			if err := json.Unmarshal([]byte(payload), &ev); err != nil {
				return fmt.Errorf("anthropic: malformed stream event")
			}
			switch ev.Type {
			case "message_start":
				in = ev.Message.Usage.InputTokens
			case "content_block_delta":
				if ev.Delta.Text != "" {
					text.WriteString(ev.Delta.Text)
					if onDelta != nil {
						if err := onDelta(ev.Delta.Text); err != nil {
							return err
						}
					}
				}
			case "message_delta":
				if ev.Usage.OutputTokens > 0 {
					out = ev.Usage.OutputTokens
				}
			}
		}
		return sc.Err()
	})
	if err != nil {
		return provider.CallResult{}, err
	}
	if in == 0 {
		in = httpx.EstimateTokens(call.Prompt)
	}
	if out == 0 {
		out = httpx.EstimateTokens(text.String())
	}
	return p.result(call, at, in, out), nil
}
