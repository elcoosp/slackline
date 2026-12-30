// Package config defines the JSON configuration schema for slackline, validates
// it at startup with unknown fields rejected, and reloads it at runtime by
// polling through the injected clock.
//
// Durations in the JSON document are expressed in milliseconds with an "_ms"
// suffix so the format stays explicit and portable. Zero values in optional
// fields select the documented defaults during parsing.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"time"

	"github.com/elcoosp/slackline/internal/admission"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// ErrInvalid marks configuration validation and decoding failures.
var ErrInvalid = errors.New("config: invalid")

// Defaults applied when a field is omitted or zero.
const (
	DefaultMaxBodyBytes      = 1 << 20
	DefaultReadHeaderTimeout = 5000
	DefaultReadTimeout       = 10000
	DefaultWriteTimeout      = 30000
	DefaultIdleTimeout       = 60000
	DefaultShutdownTimeout   = 10000
	DefaultRealtimeTimeout   = 30000
	DefaultBatchTimeout      = 120000
	DefaultMaxAttempts       = 3
	DefaultBaseDelayMS       = 100
	DefaultMaxDelayMS        = 2000
	DefaultPollInterval      = 5 * time.Second
)

// Config is the root configuration document.
type Config struct {
	Providers     Providers               `json:"providers"`
	RealProviders map[string]RealProvider `json:"real_providers,omitempty"`
	Secrets       Secrets                 `json:"secrets,omitempty"`
	Tenants       map[string]Tenant       `json:"tenants,omitempty"`
	DefaultTenant *Tenant                 `json:"default_tenant,omitempty"`
	Gateway       Gateway                 `json:"gateway"`
	Timeouts      Timeouts                `json:"timeouts"`
	Retries       Retries                 `json:"retries"`
}

// Secret provider names accepted in Secrets.Provider.
const (
	SecretProviderEnv      = "env"
	SecretProviderFile     = "file"
	SecretProviderVault    = "vault"
	SecretProviderCloudCLI = "cloudcli"
)

// RealProvider configures one real vendor adapter. The map key is the vendor
// name ("openai", "anthropic" or "gemini").
type RealProvider struct {
	// Mode selects the gateway mode the adapter serves: "realtime" (default)
	// or "batch". At most one vendor may claim each mode.
	Mode string `json:"mode,omitempty"`
	// APIKey is the secret name resolved through the configured secret
	// provider. It is never the literal key value.
	APIKey string `json:"api_key"`
	// Model overrides the adapter's default model.
	Model string `json:"model,omitempty"`
	// BaseURL overrides the vendor API root, for proxies and test servers.
	BaseURL string `json:"base_url,omitempty"`
	// MaxTokens caps completion tokens; zero selects the adapter default.
	MaxTokens int `json:"max_tokens,omitempty"`
	// TimeoutMS overrides the per-call timeout; zero uses the mode timeout.
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
	// PriceInputPer1M and PriceOutputPer1M price tokens in USD per million.
	PriceInputPer1M  float64 `json:"price_input_per_1m,omitempty"`
	PriceOutputPer1M float64 `json:"price_output_per_1m,omitempty"`
}

// Secrets configures how vendor API keys are resolved. Provider selects the
// backing store; the matching block carries its settings.
type Secrets struct {
	Provider string          `json:"provider,omitempty"`
	Prefix   string          `json:"prefix,omitempty"`
	File     string          `json:"file,omitempty"`
	Vault    *VaultSecret    `json:"vault,omitempty"`
	CloudCLI *CloudCLISecret `json:"cloudcli,omitempty"`
}

// VaultSecret configures the Vault KV v2 secret provider. The Vault token and
// address default to VAULT_TOKEN and VAULT_ADDR, so no credential is ever
// stored in the configuration file.
type VaultSecret struct {
	Addr      string `json:"addr,omitempty"`
	Mount     string `json:"mount,omitempty"`
	Path      string `json:"path"`
	Namespace string `json:"namespace,omitempty"`
}

// CloudCLISecret configures the cloud CLI secret provider. Each "{key}"
// placeholder in Args is replaced with the requested secret name.
type CloudCLISecret struct {
	Command   string   `json:"command"`
	Args      []string `json:"args,omitempty"`
	JSONField string   `json:"json_field,omitempty"`
}

// Providers groups the realtime and batch provider definitions.
type Providers struct {
	Realtime Provider `json:"realtime"`
	Batch    Provider `json:"batch"`
}

// Provider describes one simulated provider.
type Provider struct {
	// Name is the provider identifier; defaults to "realtime" or "batch".
	Name string `json:"name,omitempty"`
	// Prices is a price CDF; the last fraction must be 1.0.
	Prices []PricePoint `json:"prices"`
	// Latencies is a latency CDF; the last fraction must be 1.0.
	Latencies []LatencyPoint `json:"latencies"`
	// FailureChance is the simulated failure probability in [0,1].
	FailureChance float64 `json:"failure_chance,omitempty"`
	// RateLimit is the sustained call rate in calls per second; zero disables
	// rate limiting.
	RateLimit float64 `json:"rate_limit,omitempty"`
	// Burst is the token bucket capacity; zero defaults to 1 when RateLimit > 0.
	Burst int `json:"burst,omitempty"`
	// Seed seeds the deterministic provider RNG.
	Seed int64 `json:"seed,omitempty"`
}

// PricePoint is one point of a price CDF: a uniform draw in (0,1] maps to
// Price when it falls in (previous.Fraction, Fraction].
type PricePoint struct {
	Fraction float64 `json:"fraction"`
	Price    float64 `json:"price"`
}

// LatencyPoint is one point of a latency CDF, with the duration in
// milliseconds.
type LatencyPoint struct {
	Fraction   float64 `json:"fraction"`
	DurationMS float64 `json:"duration_ms"`
}

// Tenant configures one tenant's admission bucket and optional quota.
type Tenant struct {
	// Rate is tokens per second; zero disables rate limiting.
	Rate float64 `json:"rate"`
	// Burst is the bucket capacity; zero means the admission default when
	// Rate > 0.
	Burst float64 `json:"burst"`
	// QuotaPerMinute caps admitted calls per minute window; zero disables the
	// quota.
	QuotaPerMinute int `json:"quota_per_minute,omitempty"`
}

// Gateway configures HTTP limits and timeouts.
type Gateway struct {
	MaxBodyBytes        int64 `json:"max_body_bytes,omitempty"`
	ReadHeaderTimeoutMS int64 `json:"read_header_timeout_ms,omitempty"`
	ReadTimeoutMS       int64 `json:"read_timeout_ms,omitempty"`
	WriteTimeoutMS      int64 `json:"write_timeout_ms,omitempty"`
	IdleTimeoutMS       int64 `json:"idle_timeout_ms,omitempty"`
	ShutdownTimeoutMS   int64 `json:"shutdown_timeout_ms,omitempty"`
}

// Timeouts configures per-mode provider call timeouts in milliseconds.
type Timeouts struct {
	RealtimeMS int64 `json:"realtime_ms,omitempty"`
	BatchMS    int64 `json:"batch_ms,omitempty"`
}

// Retries configures provider retry behaviour.
type Retries struct {
	MaxAttempts int   `json:"max_attempts,omitempty"`
	BaseDelayMS int64 `json:"base_delay_ms,omitempty"`
	MaxDelayMS  int64 `json:"max_delay_ms,omitempty"`
}

// Parse decodes, validates and normalizes a JSON configuration document.
// Unknown fields and trailing data are rejected.
func Parse(data []byte) (*Config, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: trailing data after JSON document", ErrInvalid)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.Normalize()
	return &cfg, nil
}

// LoadFile reads, parses and validates the configuration at path.
func LoadFile(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	cfg, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	return cfg, nil
}

// Validate checks the raw configuration and reports the first problem with its
// field path. It does not apply defaults first, so omitted required fields are
// reported as missing.
func (c *Config) Validate() error {
	if err := c.validateRealProviders(); err != nil {
		return err
	}
	_, _, realRealtime := c.RealProviderFor(types.Realtime)
	_, _, realBatch := c.RealProviderFor(types.Batch)
	if err := c.Providers.Realtime.validate("providers.realtime", realRealtime); err != nil {
		return err
	}
	if err := c.Providers.Batch.validate("providers.batch", realBatch); err != nil {
		return err
	}
	if err := c.Secrets.validate(); err != nil {
		return err
	}
	for name, tenant := range c.Tenants {
		if err := tenant.validate("tenants." + name); err != nil {
			return err
		}
	}
	if c.DefaultTenant != nil {
		if err := c.DefaultTenant.validate("default_tenant"); err != nil {
			return err
		}
	}
	if err := c.Gateway.validate(); err != nil {
		return err
	}
	if err := c.Timeouts.validate(); err != nil {
		return err
	}
	if err := c.Retries.validate(); err != nil {
		return err
	}
	return nil
}

// validate checks one simulated provider section. When covered is true a
// real vendor serves this mode, so the simulated section may be empty; when it
// is present it is still validated in full.
func (p *Provider) validate(path string, covered bool) error {
	if len(p.Prices) == 0 && len(p.Latencies) == 0 {
		if covered {
			return nil
		}
		return fmt.Errorf("%w: %s is required", ErrInvalid, path)
	}
	if err := validatePrices(path+".prices", p.Prices); err != nil {
		return err
	}
	if err := validateLatencies(path+".latencies", p.Latencies); err != nil {
		return err
	}
	if math.IsNaN(p.FailureChance) || math.IsInf(p.FailureChance, 0) || p.FailureChance < 0 || p.FailureChance > 1 {
		return fmt.Errorf("%w: %s.failure_chance=%v outside [0,1]", ErrInvalid, path, p.FailureChance)
	}
	if math.IsNaN(p.RateLimit) || math.IsInf(p.RateLimit, 0) || p.RateLimit < 0 {
		return fmt.Errorf("%w: %s.rate_limit=%v must be non-negative", ErrInvalid, path, p.RateLimit)
	}
	if p.Burst < 0 {
		return fmt.Errorf("%w: %s.burst=%d must be non-negative", ErrInvalid, path, p.Burst)
	}
	return nil
}

func validatePrices(path string, pts []PricePoint) error {
	if len(pts) == 0 {
		return fmt.Errorf("%w: %s must contain at least one point", ErrInvalid, path)
	}
	fractions := make([]float64, len(pts))
	for i, pt := range pts {
		if math.IsNaN(pt.Price) || math.IsInf(pt.Price, 0) || pt.Price < 0 {
			return fmt.Errorf("%w: %s[%d].price=%v must be non-negative", ErrInvalid, path, i, pt.Price)
		}
		fractions[i] = pt.Fraction
	}
	return validateFractions(path, fractions)
}

func validateLatencies(path string, pts []LatencyPoint) error {
	if len(pts) == 0 {
		return fmt.Errorf("%w: %s must contain at least one point", ErrInvalid, path)
	}
	fractions := make([]float64, len(pts))
	for i, pt := range pts {
		if math.IsNaN(pt.DurationMS) || math.IsInf(pt.DurationMS, 0) || pt.DurationMS < 0 {
			return fmt.Errorf("%w: %s[%d].duration_ms=%v must be non-negative", ErrInvalid, path, i, pt.DurationMS)
		}
		fractions[i] = pt.Fraction
	}
	return validateFractions(path, fractions)
}

func validateFractions(path string, fractions []float64) error {
	prev := 0.0
	for i, f := range fractions {
		if math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 || f > 1 {
			return fmt.Errorf("%w: %s[%d].fraction=%v outside (0,1]", ErrInvalid, path, i, f)
		}
		if i > 0 && f < prev {
			return fmt.Errorf("%w: %s[%d].fraction=%v is not monotone", ErrInvalid, path, i, f)
		}
		prev = f
	}
	if last := fractions[len(fractions)-1]; last != 1.0 {
		return fmt.Errorf("%w: %s last fraction must be 1.0, got %v", ErrInvalid, path, last)
	}
	return nil
}

func (t *Tenant) validate(path string) error {
	if math.IsNaN(t.Rate) || math.IsInf(t.Rate, 0) || t.Rate < 0 {
		return fmt.Errorf("%w: %s.rate=%v must be non-negative", ErrInvalid, path, t.Rate)
	}
	if math.IsNaN(t.Burst) || math.IsInf(t.Burst, 0) || t.Burst < 0 {
		return fmt.Errorf("%w: %s.burst=%v must be non-negative", ErrInvalid, path, t.Burst)
	}
	if t.QuotaPerMinute < 0 {
		return fmt.Errorf("%w: %s.quota_per_minute=%d must be non-negative", ErrInvalid, path, t.QuotaPerMinute)
	}
	return nil
}

// realVendors lists the vendor names accepted under real_providers.
var realVendors = map[string]bool{"openai": true, "anthropic": true, "gemini": true}

func (c *Config) validateRealProviders() error {
	if len(c.RealProviders) == 0 {
		return nil
	}
	names := make([]string, 0, len(c.RealProviders))
	for name := range c.RealProviders {
		names = append(names, name)
	}
	sort.Strings(names)
	claimed := make(map[string]string, len(names))
	for _, name := range names {
		spec := c.RealProviders[name]
		path := "real_providers." + name
		if !realVendors[name] {
			return fmt.Errorf("%w: %s is not a supported vendor (openai, anthropic, gemini)", ErrInvalid, path)
		}
		if spec.APIKey == "" {
			return fmt.Errorf("%w: %s.api_key is required and must name a secret", ErrInvalid, path)
		}
		mode := spec.Mode
		if mode == "" {
			mode = types.Realtime.String()
		}
		if mode != types.Realtime.String() && mode != types.Batch.String() {
			return fmt.Errorf("%w: %s.mode=%q must be realtime or batch", ErrInvalid, path, spec.Mode)
		}
		if other, dup := claimed[mode]; dup {
			return fmt.Errorf("%w: %s and %s both claim mode %s", ErrInvalid, "real_providers."+other, path, mode)
		}
		claimed[mode] = name
		if spec.MaxTokens < 0 {
			return fmt.Errorf("%w: %s.max_tokens=%d must be non-negative", ErrInvalid, path, spec.MaxTokens)
		}
		if spec.TimeoutMS < 0 {
			return fmt.Errorf("%w: %s.timeout_ms=%d must be non-negative", ErrInvalid, path, spec.TimeoutMS)
		}
		for _, p := range []struct {
			field string
			value float64
		}{
			{"price_input_per_1m", spec.PriceInputPer1M},
			{"price_output_per_1m", spec.PriceOutputPer1M},
		} {
			if math.IsNaN(p.value) || math.IsInf(p.value, 0) || p.value < 0 {
				return fmt.Errorf("%w: %s.%s=%v must be non-negative", ErrInvalid, path, p.field, p.value)
			}
		}
	}
	return nil
}

func (s *Secrets) validate() error {
	provider := s.Provider
	if provider == "" {
		provider = SecretProviderEnv
	}
	switch provider {
	case SecretProviderEnv:
		if s.File != "" {
			return fmt.Errorf("%w: secrets.file is only valid when secrets.provider=file", ErrInvalid)
		}
		if s.Vault != nil {
			return fmt.Errorf("%w: secrets.vault is only valid when secrets.provider=vault", ErrInvalid)
		}
		if s.CloudCLI != nil {
			return fmt.Errorf("%w: secrets.cloudcli is only valid when secrets.provider=cloudcli", ErrInvalid)
		}
	case SecretProviderFile:
		if s.File == "" {
			return fmt.Errorf("%w: secrets.file is required when secrets.provider=file", ErrInvalid)
		}
		if s.Vault != nil || s.CloudCLI != nil {
			return fmt.Errorf("%w: secrets.vault and secrets.cloudcli are not valid with provider=file", ErrInvalid)
		}
	case SecretProviderVault:
		if s.Vault == nil || s.Vault.Path == "" {
			return fmt.Errorf("%w: secrets.vault.path is required when secrets.provider=vault", ErrInvalid)
		}
		if s.File != "" || s.CloudCLI != nil {
			return fmt.Errorf("%w: secrets.file and secrets.cloudcli are not valid with provider=vault", ErrInvalid)
		}
	case SecretProviderCloudCLI:
		if s.CloudCLI == nil || s.CloudCLI.Command == "" {
			return fmt.Errorf("%w: secrets.cloudcli.command is required when secrets.provider=cloudcli", ErrInvalid)
		}
		if s.File != "" || s.Vault != nil {
			return fmt.Errorf("%w: secrets.file and secrets.vault are not valid with provider=cloudcli", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: secrets.provider=%q must be env, file, vault or cloudcli", ErrInvalid, s.Provider)
	}
	return nil
}

func (g *Gateway) validate() error {
	fields := []struct {
		name  string
		value int64
	}{
		{"gateway.max_body_bytes", g.MaxBodyBytes},
		{"gateway.read_header_timeout_ms", g.ReadHeaderTimeoutMS},
		{"gateway.read_timeout_ms", g.ReadTimeoutMS},
		{"gateway.write_timeout_ms", g.WriteTimeoutMS},
		{"gateway.idle_timeout_ms", g.IdleTimeoutMS},
		{"gateway.shutdown_timeout_ms", g.ShutdownTimeoutMS},
	}
	for _, f := range fields {
		if f.value < 0 {
			return fmt.Errorf("%w: %s=%d must be non-negative", ErrInvalid, f.name, f.value)
		}
	}
	return nil
}

func (t *Timeouts) validate() error {
	if t.RealtimeMS < 0 {
		return fmt.Errorf("%w: timeouts.realtime_ms=%d must be non-negative", ErrInvalid, t.RealtimeMS)
	}
	if t.BatchMS < 0 {
		return fmt.Errorf("%w: timeouts.batch_ms=%d must be non-negative", ErrInvalid, t.BatchMS)
	}
	return nil
}

func (r *Retries) validate() error {
	if r.MaxAttempts < 0 {
		return fmt.Errorf("%w: retries.max_attempts=%d must be non-negative", ErrInvalid, r.MaxAttempts)
	}
	if r.BaseDelayMS < 0 {
		return fmt.Errorf("%w: retries.base_delay_ms=%d must be non-negative", ErrInvalid, r.BaseDelayMS)
	}
	if r.MaxDelayMS < 0 {
		return fmt.Errorf("%w: retries.max_delay_ms=%d must be non-negative", ErrInvalid, r.MaxDelayMS)
	}
	if r.BaseDelayMS > 0 && r.MaxDelayMS > 0 && r.MaxDelayMS < r.BaseDelayMS {
		return fmt.Errorf("%w: retries.max_delay_ms=%d is below base_delay_ms=%d", ErrInvalid, r.MaxDelayMS, r.BaseDelayMS)
	}
	return nil
}

// Normalize applies documented defaults to zero-valued fields. Call Validate
// first; Normalize assumes the values are already in range.
func (c *Config) Normalize() {
	if c.Providers.Realtime.Name == "" {
		c.Providers.Realtime.Name = "realtime"
	}
	if c.Providers.Batch.Name == "" {
		c.Providers.Batch.Name = "batch"
	}
	c.Gateway.defaults()
	c.Timeouts.defaults()
	c.Retries.defaults()
	if c.Secrets.Provider == "" {
		c.Secrets.Provider = SecretProviderEnv
	}
	for name, spec := range c.RealProviders {
		if spec.Mode == "" {
			spec.Mode = types.Realtime.String()
		}
		c.RealProviders[name] = spec
	}
}

// RealProviderFor returns the vendor name and spec configured for mode, if
// any. Vendors are visited in name order so the result is deterministic.
func (c *Config) RealProviderFor(mode types.Mode) (string, RealProvider, bool) {
	names := make([]string, 0, len(c.RealProviders))
	for name := range c.RealProviders {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		spec := c.RealProviders[name]
		if spec.Mode == "" {
			spec.Mode = types.Realtime.String()
		}
		if spec.Mode == mode.String() {
			return name, spec, true
		}
	}
	return "", RealProvider{}, false
}

// ResolvedTimeout returns the per-call timeout for mode, preferring the
// provider override and falling back to the mode timeout.
func (r RealProvider) ResolvedTimeout(mode types.Mode, timeouts Timeouts) time.Duration {
	if r.TimeoutMS > 0 {
		return time.Duration(r.TimeoutMS) * time.Millisecond
	}
	if mode == types.Batch {
		return timeouts.Batch()
	}
	return timeouts.Realtime()
}

func (g *Gateway) defaults() {
	if g.MaxBodyBytes == 0 {
		g.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if g.ReadHeaderTimeoutMS == 0 {
		g.ReadHeaderTimeoutMS = DefaultReadHeaderTimeout
	}
	if g.ReadTimeoutMS == 0 {
		g.ReadTimeoutMS = DefaultReadTimeout
	}
	if g.WriteTimeoutMS == 0 {
		g.WriteTimeoutMS = DefaultWriteTimeout
	}
	if g.IdleTimeoutMS == 0 {
		g.IdleTimeoutMS = DefaultIdleTimeout
	}
	if g.ShutdownTimeoutMS == 0 {
		g.ShutdownTimeoutMS = DefaultShutdownTimeout
	}
}

func (t *Timeouts) defaults() {
	if t.RealtimeMS == 0 {
		t.RealtimeMS = DefaultRealtimeTimeout
	}
	if t.BatchMS == 0 {
		t.BatchMS = DefaultBatchTimeout
	}
}

func (r *Retries) defaults() {
	if r.MaxAttempts == 0 {
		r.MaxAttempts = DefaultMaxAttempts
	}
	if r.BaseDelayMS == 0 {
		r.BaseDelayMS = DefaultBaseDelayMS
	}
	if r.MaxDelayMS == 0 {
		r.MaxDelayMS = DefaultMaxDelayMS
	}
}

// TenantConfigs converts the tenant section into admission bucket configs. The
// default is zero when default_tenant is omitted, letting admission apply its
// own defaults.
func (c *Config) TenantConfigs() (tenants map[string]admission.TenantConfig, def admission.TenantConfig) {
	tenants = make(map[string]admission.TenantConfig, len(c.Tenants))
	for name, t := range c.Tenants {
		tenants[name] = admission.TenantConfig{Rate: t.Rate, Burst: t.Burst, QuotaPerMinute: t.QuotaPerMinute}
	}
	if c.DefaultTenant != nil {
		def = admission.TenantConfig{
			Rate:           c.DefaultTenant.Rate,
			Burst:          c.DefaultTenant.Burst,
			QuotaPerMinute: c.DefaultTenant.QuotaPerMinute,
		}
	}
	return tenants, def
}

// ProviderConfigs converts both providers into provider.Config values keyed by
// mode, suitable for provider.NewSimulated.
func (c *Config) ProviderConfigs() map[types.Mode]provider.Config {
	return map[types.Mode]provider.Config{
		types.Realtime: c.Providers.Realtime.providerConfig(types.Realtime),
		types.Batch:    c.Providers.Batch.providerConfig(types.Batch),
	}
}

func (p *Provider) providerConfig(mode types.Mode) provider.Config {
	prices := make([]provider.PricePoint, len(p.Prices))
	for i, pt := range p.Prices {
		prices[i] = provider.PricePoint{Fraction: pt.Fraction, Price: pt.Price}
	}
	latencies := make([]provider.LatencyPoint, len(p.Latencies))
	for i, pt := range p.Latencies {
		latencies[i] = provider.LatencyPoint{
			Fraction: pt.Fraction,
			Duration: time.Duration(pt.DurationMS * float64(time.Millisecond)),
		}
	}
	return provider.Config{
		Name:          p.Name,
		Mode:          mode,
		Prices:        prices,
		Latencies:     latencies,
		FailureChance: p.FailureChance,
		RateLimit:     p.RateLimit,
		Burst:         p.Burst,
		Seed:          p.Seed,
	}
}

// Realtime returns the realtime provider timeout.
func (t Timeouts) Realtime() time.Duration { return time.Duration(t.RealtimeMS) * time.Millisecond }

// Batch returns the batch provider timeout.
func (t Timeouts) Batch() time.Duration { return time.Duration(t.BatchMS) * time.Millisecond }

// BaseDelay returns the first retry delay.
func (r Retries) BaseDelay() time.Duration { return time.Duration(r.BaseDelayMS) * time.Millisecond }

// MaxDelay returns the retry delay ceiling.
func (r Retries) MaxDelay() time.Duration { return time.Duration(r.MaxDelayMS) * time.Millisecond }

// ReadHeaderTimeout returns the gateway read-header timeout.
func (g Gateway) ReadHeaderTimeout() time.Duration {
	return time.Duration(g.ReadHeaderTimeoutMS) * time.Millisecond
}

// ReadTimeout returns the gateway read timeout.
func (g Gateway) ReadTimeout() time.Duration {
	return time.Duration(g.ReadTimeoutMS) * time.Millisecond
}

// WriteTimeout returns the gateway write timeout.
func (g Gateway) WriteTimeout() time.Duration {
	return time.Duration(g.WriteTimeoutMS) * time.Millisecond
}

// IdleTimeout returns the gateway idle timeout.
func (g Gateway) IdleTimeout() time.Duration {
	return time.Duration(g.IdleTimeoutMS) * time.Millisecond
}

// ShutdownTimeout returns the gateway shutdown timeout.
func (g Gateway) ShutdownTimeout() time.Duration {
	return time.Duration(g.ShutdownTimeoutMS) * time.Millisecond
}
