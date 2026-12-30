// Package bootstrap turns a validated configuration into gateway providers.
//
// For each gateway mode it builds either a real vendor adapter (OpenAI,
// Anthropic or Gemini) whose API key is resolved through internal/secrets, or
// the simulated provider described by providers.<mode>. Vendor API keys are
// fetched by secret name and never logged or embedded in errors.
package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/config"
	"github.com/elcoosp/slackline/internal/httpx"
	"github.com/elcoosp/slackline/internal/metrics"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/secrets"
	"github.com/elcoosp/slackline/internal/types"
	"github.com/elcoosp/slackline/provider/anthropic"
	"github.com/elcoosp/slackline/provider/gemini"
	"github.com/elcoosp/slackline/provider/openai"
)

// Default circuit breaker settings applied to real adapters. Five consecutive
// failures open the circuit for 30s, doubling up to 5m.
const (
	DefaultBreakerThreshold = 5
	DefaultBreakerOpenFor   = 30 * time.Second
	DefaultBreakerMaxOpen   = 5 * time.Minute
)

// Options carries runtime dependencies for Build. All fields are optional.
type Options struct {
	// Clock drives adapter timeouts, breakers and secret audit timestamps.
	Clock clock.Clock
	// Metrics receives adapter request and retry metrics. Defaults to a new
	// registry; callers that expose /metrics should pass the gateway's.
	Metrics *metrics.Registry
	// HTTPClient overrides the transport used by real adapters.
	HTTPClient *http.Client
	// Audit receives one value-free event per secret lookup.
	Audit secrets.AuditHook
	// LookupEnv overrides environment lookup for the env secret provider.
	LookupEnv func(string) (string, bool)
	// Breaker overrides the default circuit breaker settings.
	Breaker *httpx.BreakerConfig
}

// Set is the result of Build: one provider per gateway mode plus a
// human-readable description of what backs each mode.
type Set struct {
	Providers    map[types.Mode]provider.Provider
	Descriptions map[types.Mode]string
}

// Close closes every provider in the set.
func (s *Set) Close() error {
	var errs []error
	for _, p := range s.Providers {
		if p == nil {
			continue
		}
		if err := p.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Build constructs the providers described by cfg. Modes without a real
// vendor entry fall back to the simulated provider built from
// providers.<mode>. A configured vendor whose secret cannot be resolved is a
// startup error naming the secret key, never its value.
func Build(ctx context.Context, cfg *config.Config, opts Options) (*Set, error) {
	if cfg == nil {
		return nil, errors.New("bootstrap: nil config")
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.NewReal()
	}
	reg := opts.Metrics
	if reg == nil {
		reg = metrics.NewRegistry()
	}
	breaker := httpx.BreakerConfig{
		Threshold:  DefaultBreakerThreshold,
		OpenFor:    DefaultBreakerOpenFor,
		MaxOpenFor: DefaultBreakerMaxOpen,
	}
	if opts.Breaker != nil {
		breaker = *opts.Breaker
	}

	set := &Set{
		Providers:    make(map[types.Mode]provider.Provider, 2),
		Descriptions: make(map[types.Mode]string, 2),
	}
	var resolve secrets.TokenProvider

	for _, mode := range []types.Mode{types.Realtime, types.Batch} {
		vendor, spec, ok := cfg.RealProviderFor(mode)
		if !ok {
			sim, err := provider.NewSimulated(cfg.ProviderConfigs()[mode], clk)
			if err != nil {
				_ = set.Close()
				return nil, fmt.Errorf("bootstrap: simulated %s provider: %w", mode, err)
			}
			set.Providers[mode] = sim
			set.Descriptions[mode] = "simulated:" + sim.Name()
			continue
		}
		if resolve == nil {
			rp, err := newSecretProvider(cfg.Secrets, clk, opts)
			if err != nil {
				_ = set.Close()
				return nil, err
			}
			resolve = rp
		}
		raw, err := resolve.Get(ctx, spec.APIKey)
		if err != nil {
			_ = set.Close()
			return nil, fmt.Errorf("bootstrap: %s api key %q: %w", vendor, spec.APIKey, err)
		}
		if strings.TrimSpace(raw) == "" {
			_ = set.Close()
			return nil, fmt.Errorf("bootstrap: %s api key %q resolved to an empty value", vendor, spec.APIKey)
		}
		p, err := buildVendor(vendor, spec, mode, raw, cfg, clk, reg, opts, breaker)
		if err != nil {
			_ = set.Close()
			return nil, err
		}
		set.Providers[mode] = p
		set.Descriptions[mode] = vendor + ":" + describeModel(vendor, spec.Model)
	}
	return set, nil
}

func describeModel(vendor, model string) string {
	if model != "" {
		return model
	}
	switch vendor {
	case "openai":
		return "gpt-4o-mini"
	case "anthropic":
		return "claude-3-5-sonnet-latest"
	case "gemini":
		return "gemini-1.5-flash"
	default:
		return "default"
	}
}

func buildVendor(vendor string, spec config.RealProvider, mode types.Mode, apiKey string, cfg *config.Config, clk clock.Clock, reg *metrics.Registry, opts Options, breaker httpx.BreakerConfig) (provider.Provider, error) {
	retry := httpx.RetryPolicy{
		MaxAttempts: cfg.Retries.MaxAttempts,
		BaseDelay:   cfg.Retries.BaseDelay(),
		MaxDelay:    cfg.Retries.MaxDelay(),
	}
	timeout := spec.ResolvedTimeout(mode, cfg.Timeouts)
	prices := httpx.PriceTable{InputPer1M: spec.PriceInputPer1M, OutputPer1M: spec.PriceOutputPer1M}
	switch vendor {
	case "openai":
		p, err := openai.New(openai.Config{
			APIKey: apiKey, BaseURL: spec.BaseURL, Model: spec.Model, MaxTokens: spec.MaxTokens,
			Timeout: timeout, Clock: clk, HTTPClient: opts.HTTPClient, Retry: retry, Breaker: breaker,
			Prices: prices, Name: vendor, Metrics: reg,
		})
		if err != nil {
			return nil, fmt.Errorf("bootstrap: openai adapter: %w", err)
		}
		return p, nil
	case "anthropic":
		p, err := anthropic.New(anthropic.Config{
			APIKey: apiKey, BaseURL: spec.BaseURL, Model: spec.Model, MaxTokens: spec.MaxTokens,
			Timeout: timeout, Clock: clk, HTTPClient: opts.HTTPClient, Retry: retry, Breaker: breaker,
			Prices: prices, Name: vendor, Metrics: reg,
		})
		if err != nil {
			return nil, fmt.Errorf("bootstrap: anthropic adapter: %w", err)
		}
		return p, nil
	case "gemini":
		p, err := gemini.New(gemini.Config{
			APIKey: apiKey, BaseURL: spec.BaseURL, Model: spec.Model, MaxTokens: spec.MaxTokens,
			Timeout: timeout, Clock: clk, HTTPClient: opts.HTTPClient, Retry: retry, Breaker: breaker,
			Prices: prices, Name: vendor, Metrics: reg,
		})
		if err != nil {
			return nil, fmt.Errorf("bootstrap: gemini adapter: %w", err)
		}
		return p, nil
	default:
		return nil, fmt.Errorf("bootstrap: unsupported vendor %q", vendor)
	}
}

func newSecretProvider(cfg config.Secrets, clk clock.Clock, opts Options) (secrets.TokenProvider, error) {
	provider := cfg.Provider
	if provider == "" {
		provider = config.SecretProviderEnv
	}
	switch provider {
	case config.SecretProviderEnv:
		p, err := secrets.NewEnvTokenProvider(secrets.EnvConfig{
			Prefix: cfg.Prefix, Lookup: opts.LookupEnv, Clock: clk, Audit: opts.Audit,
		})
		if err != nil {
			return nil, fmt.Errorf("bootstrap: env secret provider: %w", err)
		}
		return p, nil
	case config.SecretProviderFile:
		p, err := secrets.NewFileTokenProvider(secrets.FileConfig{Path: cfg.File, Clock: clk, Audit: opts.Audit})
		if err != nil {
			return nil, fmt.Errorf("bootstrap: file secret provider: %w", err)
		}
		return p, nil
	case config.SecretProviderVault:
		if cfg.Vault == nil {
			return nil, errors.New("bootstrap: vault secret provider has no vault block")
		}
		p, err := secrets.NewVaultTokenProvider(secrets.VaultConfig{
			Addr: cfg.Vault.Addr, Mount: cfg.Vault.Mount, Path: cfg.Vault.Path,
			Namespace: cfg.Vault.Namespace, Clock: clk, Audit: opts.Audit,
		})
		if err != nil {
			return nil, fmt.Errorf("bootstrap: vault secret provider: %w", err)
		}
		return p, nil
	case config.SecretProviderCloudCLI:
		if cfg.CloudCLI == nil {
			return nil, errors.New("bootstrap: cloudcli secret provider has no cloudcli block")
		}
		p, err := secrets.NewCloudCLITokenProvider(secrets.CloudCLIConfig{
			Command: cfg.CloudCLI.Command, Args: cfg.CloudCLI.Args,
			JSONField: cfg.CloudCLI.JSONField, Clock: clk, Audit: opts.Audit,
		})
		if err != nil {
			return nil, fmt.Errorf("bootstrap: cloudcli secret provider: %w", err)
		}
		return p, nil
	default:
		return nil, fmt.Errorf("bootstrap: unsupported secret provider %q", provider)
	}
}
