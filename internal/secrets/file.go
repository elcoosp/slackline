package secrets

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"

	"github.com/elcoosp/slackline/internal/clock"
)

// FileConfig configures a FileTokenProvider.
type FileConfig struct {
	// Path is the JSON file mapping key names to secret values.
	Path string
	// Clock supplies audit timestamps. Defaults to clock.NewReal().
	Clock clock.Clock
	// Audit receives one value-free event per lookup.
	Audit AuditHook
}

// FileTokenProvider reads secrets from a JSON object keyed by secret name.
// NewFileTokenProvider loads the file eagerly so misconfiguration fails at
// startup; Reload refreshes the map atomically for key rotation. It is safe
// for concurrent use.
type FileTokenProvider struct {
	path  string
	clk   clock.Clock
	audit AuditHook

	mu     sync.RWMutex
	values map[string]string
}

// NewFileTokenProvider loads and validates the JSON secret file at cfg.Path.
func NewFileTokenProvider(cfg FileConfig) (*FileTokenProvider, error) {
	if cfg.Path == "" {
		return nil, fmt.Errorf("%w: file path is empty", ErrInvalidConfig)
	}
	p := &FileTokenProvider{
		path:  cfg.Path,
		clk:   clockOrReal(cfg.Clock),
		audit: cfg.Audit,
	}
	if err := p.Reload(); err != nil {
		return nil, err
	}
	return p, nil
}

// Source returns the audit source name.
func (p *FileTokenProvider) Source() string { return SourceFile }

// Reload re-reads the JSON file and swaps the secret map atomically. On error
// the previously loaded secrets remain active.
func (p *FileTokenProvider) Reload() error {
	b, err := os.ReadFile(p.path)
	if err != nil {
		return fmt.Errorf("%w: read %s: %w", ErrProviderFailed, p.path, err)
	}
	var values map[string]string
	if err := json.Unmarshal(b, &values); err != nil {
		return fmt.Errorf("%w: parse %s: %w", ErrProviderFailed, p.path, err)
	}
	if values == nil {
		values = map[string]string{}
	}
	p.mu.Lock()
	p.values = values
	p.mu.Unlock()
	return nil
}

// Get returns the secret stored under key in the loaded JSON file.
func (p *FileTokenProvider) Get(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		audit(p.audit, p.clk, key, SourceFile, err)
		return "", err
	}
	if err := validateKey(key); err != nil {
		audit(p.audit, p.clk, key, SourceFile, err)
		return "", err
	}
	p.mu.RLock()
	value, ok := p.values[key]
	p.mu.RUnlock()
	if !ok || value == "" {
		err := fmt.Errorf("%w: key %q in %s", ErrNotFound, key, p.path)
		audit(p.audit, p.clk, key, SourceFile, err)
		return "", err
	}
	audit(p.audit, p.clk, key, SourceFile, nil)
	return value, nil
}
