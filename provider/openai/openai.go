// Package openai implements a real OpenAI chat-completions provider adapter.
// It honours an injected clock, retries rate limits and upstream failures with
// jittered backoff, tracks cost from token usage, supports SSE streaming and
// never logs API keys.
package openai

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

// DefaultBaseURL is the OpenAI API root.
const DefaultBaseURL = "https://api.openai.com/v1"

// Config configures the OpenAI adapter.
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

// Provider is a real OpenAI adapter implementing provider.Provider,
// provider.StreamingProvider and provider.Pinger.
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

// New validates cfg and builds an adapter. The API key is kept in the config
// only and is never included in errors.
func New(cfg Config) (*Provider, error) {
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, errors.New("openai: API key is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.Model == "" {
		cfg.Model = "gpt-4o-mini"
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 256
	}
	if cfg.Name == "" {
		cfg.Name = "openai"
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

// Close is a no-op (the HTTP transport is shared).
func (p *Provider) Close() error { return nil }

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatRequest struct {
	Model     string        `json:"model"`
	Messages  []chatMessage `json:"messages"`
	MaxTokens int           `json:"max_tokens,omitempty"`
	Stream    bool          `json:"stream,omitempty"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
}

type chatResponse struct {
	ID      string `json:"id"`
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Usage *usage `json:"usage"`
}

func (p *Provider) build(ctx context.Context, call types.Call, stream bool) (*http.Request, error) {
	body := chatRequest{
		Model:     p.cfg.Model,
		Messages:  []chatMessage{{Role: "user", Content: call.Prompt}},
		MaxTokens: p.cfg.MaxTokens,
		Stream:    stream,
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	endpoint := p.cfg.BaseURL + "/chat/completions"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
	if call.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", call.IdempotencyKey)
	}
	return req, nil
}

// parseRateLimit reads the x-ratelimit-* request headers.
func parseRateLimit(h http.Header, now time.Time) httpx.RateLimit {
	var rl httpx.RateLimit
	if v := h.Get("x-ratelimit-limit-requests"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			rl.HasLimit, rl.Limit = true, n
		}
	}
	if v := h.Get("x-ratelimit-remaining-requests"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			rl.HasRemaining, rl.Remaining = true, n
		}
	}
	if v := h.Get("x-ratelimit-reset-requests"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			rl.HasReset, rl.Reset = true, now.Add(d)
		}
	}
	return rl
}

func parseError(_ int, body []byte) (string, error) {
	var e struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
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
		req.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
		return req, nil
	}, parseError, func(resp *http.Response) error {
		_, err := bufio.NewReader(resp.Body).Discard(0)
		return err
	})
}

// Call performs a chat completion starting at the clock's current time.
func (p *Provider) Call(ctx context.Context, call types.Call) (provider.CallResult, error) {
	return p.CallAt(ctx, p.clk.Now(), call)
}

// CallAt performs a chat completion with an explicit start time.
func (p *Provider) CallAt(ctx context.Context, at time.Time, call types.Call) (provider.CallResult, error) {
	var parsed chatResponse
	err := p.client.Do(ctx, p.cfg.Name, "chat.completions", func(ctx context.Context) (*http.Request, error) {
		return p.build(ctx, call, false)
	}, parseError, func(resp *http.Response) error {
		return json.NewDecoder(resp.Body).Decode(&parsed)
	})
	if err != nil {
		return provider.CallResult{}, err
	}
	in, out := httpx.EstimateTokens(call.Prompt), 0
	if len(parsed.Choices) > 0 {
		out = httpx.EstimateTokens(parsed.Choices[0].Message.Content)
	}
	if parsed.Usage != nil {
		in, out = parsed.Usage.PromptTokens, parsed.Usage.CompletionTokens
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

// CallStream performs a streaming chat completion, invoking onDelta per chunk.
func (p *Provider) CallStream(ctx context.Context, call types.Call, onDelta func(text string) error) (provider.CallResult, error) {
	at := p.clk.Now()
	var in, out int
	var text strings.Builder
	err := p.client.Do(ctx, p.cfg.Name, "chat.completions.stream", func(ctx context.Context) (*http.Request, error) {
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
			if payload == "[DONE]" {
				break
			}
			var chunk struct {
				Choices []struct {
					Delta struct {
						Content string `json:"content"`
					} `json:"delta"`
				} `json:"choices"`
				Usage *usage `json:"usage"`
			}
			if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
				return fmt.Errorf("openai: malformed stream chunk")
			}
			if chunk.Usage != nil {
				in, out = chunk.Usage.PromptTokens, chunk.Usage.CompletionTokens
			}
			for _, c := range chunk.Choices {
				if c.Delta.Content == "" {
					continue
				}
				text.WriteString(c.Delta.Content)
				if onDelta != nil {
					if err := onDelta(c.Delta.Content); err != nil {
						return err
					}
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
