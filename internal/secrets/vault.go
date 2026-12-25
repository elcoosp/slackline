package secrets

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

// Vault defaults.
const (
	DefaultVaultMount   = "secret"
	defaultVaultTimeout = 10 * time.Second
	maxVaultBody        = 1 << 20
)

// VaultConfig configures a VaultTokenProvider speaking the KV v2 API.
type VaultConfig struct {
	// Addr is the Vault base URL; defaults to VAULT_ADDR.
	Addr string
	// Token is the Vault token; defaults to VAULT_TOKEN.
	Token string
	// Mount is the KV v2 mount point; defaults to "secret".
	Mount string
	// Path is the secret path inside the mount, for example "slackline/providers".
	Path string
	// Namespace sets the X-Vault-Namespace header when non-empty.
	Namespace string
	// Client overrides the HTTP client; defaults to a client with a 10s timeout.
	Client *http.Client
	// Clock supplies audit timestamps. Defaults to clock.NewReal().
	Clock clock.Clock
	// Audit receives one value-free event per lookup.
	Audit AuditHook
}

// VaultTokenProvider resolves keys from one Vault KV v2 secret.
// It is safe for concurrent use.
type VaultTokenProvider struct {
	endpoint  string
	token     string
	namespace string
	client    *http.Client
	clk       clock.Clock
	audit     AuditHook
}

// NewVaultTokenProvider validates cfg and returns a KV v2 token provider.
func NewVaultTokenProvider(cfg VaultConfig) (*VaultTokenProvider, error) {
	addr := cfg.Addr
	if addr == "" {
		addr = os.Getenv("VAULT_ADDR")
	}
	if addr == "" {
		return nil, fmt.Errorf("%w: vault address is empty (set VAULT_ADDR)", ErrInvalidConfig)
	}
	u, err := url.Parse(addr)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("%w: invalid Vault address %q", ErrInvalidConfig, addr)
	}
	token := cfg.Token
	if token == "" {
		token = os.Getenv("VAULT_TOKEN")
	}
	if token == "" {
		return nil, fmt.Errorf("%w: vault token is empty (set VAULT_TOKEN)", ErrInvalidConfig)
	}
	mount := strings.Trim(cfg.Mount, "/")
	if mount == "" {
		mount = DefaultVaultMount
	}
	path := strings.Trim(cfg.Path, "/")
	if path == "" {
		return nil, fmt.Errorf("%w: vault secret path is empty", ErrInvalidConfig)
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: defaultVaultTimeout}
	}
	return &VaultTokenProvider{
		endpoint:  strings.TrimRight(addr, "/") + "/v1/" + escapePath(mount) + "/data/" + escapePath(path),
		token:     token,
		namespace: cfg.Namespace,
		client:    client,
		clk:       clockOrReal(cfg.Clock),
		audit:     cfg.Audit,
	}, nil
}

// Source returns the audit source name.
func (p *VaultTokenProvider) Source() string { return SourceVault }

// Get reads the KV v2 secret and returns the string stored under key.
func (p *VaultTokenProvider) Get(ctx context.Context, key string) (string, error) {
	value, err := p.get(ctx, key)
	audit(p.audit, p.clk, key, SourceVault, err)
	return value, err
}

func (p *VaultTokenProvider) get(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := validateKey(key); err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.endpoint, nil)
	if err != nil {
		return "", fmt.Errorf("%w: build request: %w", ErrProviderFailed, err)
	}
	req.Header.Set("X-Vault-Token", p.token)
	req.Header.Set("Accept", "application/json")
	if p.namespace != "" {
		req.Header.Set("X-Vault-Namespace", p.namespace)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("%w: vault request: %w", ErrProviderFailed, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxVaultBody))
	if err != nil {
		return "", fmt.Errorf("%w: read vault response: %w", ErrProviderFailed, err)
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return "", fmt.Errorf("%w: vault path %s", ErrNotFound, p.endpoint)
	case resp.StatusCode != http.StatusOK:
		return "", fmt.Errorf("%w: vault status %d", ErrProviderFailed, resp.StatusCode)
	}
	var payload struct {
		Data struct {
			Data map[string]any `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", fmt.Errorf("%w: decode vault response: %w", ErrProviderFailed, err)
	}
	raw, ok := payload.Data.Data[key]
	if !ok || raw == nil {
		return "", fmt.Errorf("%w: key %q in vault path %s", ErrNotFound, key, p.endpoint)
	}
	value, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("%w: vault key %q is not a string", ErrProviderFailed, key)
	}
	if value == "" {
		return "", fmt.Errorf("%w: vault key %q is empty", ErrNotFound, key)
	}
	return value, nil
}

// escapePath escapes each slash-separated segment of a Vault path.
func escapePath(p string) string {
	parts := strings.Split(strings.Trim(p, "/"), "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}
