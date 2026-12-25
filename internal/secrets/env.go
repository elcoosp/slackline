package secrets

import (
	"context"
	"fmt"
	"os"

	"github.com/elcoosp/slackline/internal/clock"
)

// EnvConfig configures an EnvTokenProvider.
type EnvConfig struct {
	// Prefix is prepended verbatim to every key, for example "SLACKLINE_".
	Prefix string
	// Lookup resolves an environment variable name. Defaults to os.LookupEnv.
	Lookup func(string) (string, bool)
	// Clock supplies audit timestamps. Defaults to clock.NewReal().
	Clock clock.Clock
	// Audit receives one value-free event per lookup.
	Audit AuditHook
}

// EnvTokenProvider reads secrets from environment variables named
// Prefix+key. It is safe for concurrent use.
type EnvTokenProvider struct {
	prefix string
	lookup func(string) (string, bool)
	clk    clock.Clock
	audit  AuditHook
}

// NewEnvTokenProvider returns a provider backed by environment variables.
func NewEnvTokenProvider(cfg EnvConfig) (*EnvTokenProvider, error) {
	lookup := cfg.Lookup
	if lookup == nil {
		lookup = os.LookupEnv
	}
	return &EnvTokenProvider{
		prefix: cfg.Prefix,
		lookup: lookup,
		clk:    clockOrReal(cfg.Clock),
		audit:  cfg.Audit,
	}, nil
}

// Source returns the audit source name.
func (p *EnvTokenProvider) Source() string { return SourceEnv }

// Get returns the value of the environment variable Prefix+key.
func (p *EnvTokenProvider) Get(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		audit(p.audit, p.clk, key, SourceEnv, err)
		return "", err
	}
	if err := validateKey(key); err != nil {
		audit(p.audit, p.clk, key, SourceEnv, err)
		return "", err
	}
	name := p.prefix + key
	value, ok := p.lookup(name)
	if !ok {
		err := fmt.Errorf("%w: environment variable %s is not set", ErrNotFound, name)
		audit(p.audit, p.clk, key, SourceEnv, err)
		return "", err
	}
	if value == "" {
		err := fmt.Errorf("%w: environment variable %s is empty", ErrNotFound, name)
		audit(p.audit, p.clk, key, SourceEnv, err)
		return "", err
	}
	audit(p.audit, p.clk, key, SourceEnv, nil)
	return value, nil
}
