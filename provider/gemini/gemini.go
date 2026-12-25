// Package gemini implements a real Google Gemini generateContent provider
// adapter with retries, a circuit breaker, token-based cost accounting and SSE
// streaming. The API key is sent in a header and never logged.
package gemini

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/httpx"
	"github.com/elcoosp/slackline/internal/metrics"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// DefaultBaseURL is the Gemini API root.
const DefaultBaseURL = "https://generativelanguage.googleapis.com/v1beta"

// Config configures the Gemini adapter.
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

// Provider is a real Gemini adapter.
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
		return nil, errors.New("gemini: API key is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.Model == "" {
		cfg.Model = "gemini-1.5-flash"
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 256
	}
	if cfg.Name == "" {
		cfg.Name = "gemini"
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
	})
	return &Provider{cfg: cfg, client: client, clk: cfg.Clock}, nil
}

// Name returns the provider name.
func (p *Provider) Name() string { return p.cfg.Name }

// Mode returns types.Realtime.
func (p *Provider) Mode() types.Mode { return types.Realtime }

// Close is a no-op.
func (p *Provider) Close() error { return nil }

type generateRequest struct {
	Contents         []content         `json:"contents"`
	GenerationConfig *generationConfig `json:"generationConfig,omitempty"`
}

type content struct {
	Role  string `json:"role,omitempty"`
	Parts []part `json:"parts"`
}

type part struct {
	Text string `json:"text"`
}

type generationConfig struct {
	MaxOutputTokens int `json:"maxOutputTokens,omitempty"`
}

type generateResponse struct {
	Candidates []struct {
		Content struct {
			Parts []part `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata *struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
		TotalTokenCount      int `json:"totalTokenCount"`
	} `json:"usageMetadata"`
}

func (p *Provider) endpoint(stream bool) string {
	escaped := url.PathEscape(p.cfg.Model)
	if stream {
		return p.cfg.BaseURL + "/models/" + escaped + ":streamGenerateContent?alt=sse"
	}
	return p.cfg.BaseURL + "/models/" + escaped + ":generateContent"
}

func (p *Provider) build(ctx context.Context, call types.Call, stream bool) (*http.Request, error) {
	body := generateRequest{
		Contents:         []content{{Role: "user", Parts: []part{{Text: call.Prompt}}}},
		GenerationConfig: &generationConfig{MaxOutputTokens: p.cfg.MaxTokens},
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint(stream), bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", p.cfg.APIKey)
	if call.IdempotencyKey != "" {
		req.Header.Set("Idempotency-Key", call.IdempotencyKey)
	}
	return req, nil
}

func parseError(_ int, body []byte) (string, error) {
	var e struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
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
		req.Header.Set("x-goog-api-key", p.cfg.APIKey)
		return req, nil
	}, parseError, func(resp *http.Response) error {
		_, err := bufio.NewReader(resp.Body).Discard(0)
		return err
	})
}

// Call performs a generateContent call starting at the clock's current time.
func (p *Provider) Call(ctx context.Context, call types.Call) (provider.CallResult, error) {
	return p.CallAt(ctx, p.clk.Now(), call)
}

// CallAt performs a generateContent call with an explicit start time.
func (p *Provider) CallAt(ctx context.Context, at time.Time, call types.Call) (provider.CallResult, error) {
	var parsed generateResponse
	err := p.client.Do(ctx, p.cfg.Name, "generateContent", func(ctx context.Context) (*http.Request, error) {
		return p.build(ctx, call, false)
	}, parseError, func(resp *http.Response) error {
		return json.NewDecoder(resp.Body).Decode(&parsed)
	})
	if err != nil {
		return provider.CallResult{}, err
	}
	var text strings.Builder
	for _, c := range parsed.Candidates {
		for _, part := range c.Content.Parts {
			text.WriteString(part.Text)
		}
	}
	in, out := 0, 0
	if parsed.UsageMetadata != nil {
		in, out = parsed.UsageMetadata.PromptTokenCount, parsed.UsageMetadata.CandidatesTokenCount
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

// CallStream performs a streaming generateContent call, invoking onDelta per chunk.
func (p *Provider) CallStream(ctx context.Context, call types.Call, onDelta func(text string) error) (provider.CallResult, error) {
	at := p.clk.Now()
	var in, out int
	var text strings.Builder
	err := p.client.Do(ctx, p.cfg.Name, "generateContent.stream", func(ctx context.Context) (*http.Request, error) {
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
			var chunk generateResponse
			if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
				return fmt.Errorf("gemini: malformed stream chunk")
			}
			if chunk.UsageMetadata != nil {
				in, out = chunk.UsageMetadata.PromptTokenCount, chunk.UsageMetadata.CandidatesTokenCount
			}
			for _, c := range chunk.Candidates {
				for _, part := range c.Content.Parts {
					if part.Text == "" {
						continue
					}
					text.WriteString(part.Text)
					if onDelta != nil {
						if err := onDelta(part.Text); err != nil {
							return err
						}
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
