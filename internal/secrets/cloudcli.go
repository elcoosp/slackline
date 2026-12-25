package secrets

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	"github.com/elcoosp/slackline/internal/clock"
)

// maxCLIOutput bounds captured process output so a misbehaving CLI cannot
// exhaust memory.
const maxCLIOutput = 1 << 20

// keyPlaceholder is replaced with the requested key in every configured arg.
const keyPlaceholder = "{key}"

// CloudCLIConfig configures a CloudCLITokenProvider.
type CloudCLIConfig struct {
	// Command is the executable name or path, for example "aws", "gcloud" or
	// "az".
	Command string
	// Args are passed verbatim except that each "{key}" placeholder is
	// replaced with the requested key.
	Args []string
	// JSONField is an optional dot-separated path into a JSON document on
	// stdout that holds the secret string, for example "SecretString" for
	// `aws secretsmanager get-secret-value`. When empty, stdout is treated as
	// plain text.
	JSONField string
	// Env adds KEY=VALUE entries to the process environment. The parent
	// environment is inherited.
	Env []string
	// Clock supplies audit timestamps. Defaults to clock.NewReal().
	Clock clock.Clock
	// Audit receives one value-free event per lookup.
	Audit AuditHook
}

// CloudCLITokenProvider resolves keys by running a configured cloud CLI and
// parsing its stdout. It is safe for concurrent use.
type CloudCLITokenProvider struct {
	command   string
	args      []string
	jsonField []string
	env       []string
	clk       clock.Clock
	audit     AuditHook
}

// NewCloudCLITokenProvider validates cfg and checks that Command resolves on
// PATH so misconfiguration fails at startup.
func NewCloudCLITokenProvider(cfg CloudCLIConfig) (*CloudCLITokenProvider, error) {
	if strings.TrimSpace(cfg.Command) == "" {
		return nil, fmt.Errorf("%w: empty command", ErrInvalidConfig)
	}
	if _, err := exec.LookPath(cfg.Command); err != nil {
		return nil, fmt.Errorf("%w: command %q not found: %w", ErrInvalidConfig, cfg.Command, err)
	}
	var field []string
	if cfg.JSONField != "" {
		if strings.HasPrefix(cfg.JSONField, ".") || strings.HasSuffix(cfg.JSONField, ".") || strings.Contains(cfg.JSONField, "..") {
			return nil, fmt.Errorf("%w: invalid JSON field %q", ErrInvalidConfig, cfg.JSONField)
		}
		field = strings.Split(cfg.JSONField, ".")
	}
	return &CloudCLITokenProvider{
		command:   cfg.Command,
		args:      append([]string(nil), cfg.Args...),
		jsonField: field,
		env:       append([]string(nil), cfg.Env...),
		clk:       clockOrReal(cfg.Clock),
		audit:     cfg.Audit,
	}, nil
}

// Source returns the audit source name.
func (p *CloudCLITokenProvider) Source() string { return SourceCloudCLI }

// Get runs the configured command for key and returns the resolved secret.
// Command output is never included in returned errors or audit events.
func (p *CloudCLITokenProvider) Get(ctx context.Context, key string) (string, error) {
	value, err := p.get(ctx, key)
	audit(p.audit, p.clk, key, SourceCloudCLI, err)
	return value, err
}

func (p *CloudCLITokenProvider) get(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := validateKey(key); err != nil {
		return "", err
	}
	args := make([]string, len(p.args))
	for i, arg := range p.args {
		args[i] = strings.ReplaceAll(arg, keyPlaceholder, key)
	}
	cmd := exec.CommandContext(ctx, p.command, args...) // #nosec G204 -- command and args come from operator configuration.
	if len(p.env) > 0 {
		cmd.Env = append(os.Environ(), p.env...)
	}
	stdout := &cappedBuffer{max: maxCLIOutput}
	cmd.Stdout = stdout
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		if errors.Is(err, exec.ErrNotFound) {
			return "", fmt.Errorf("%w: command %q not found", ErrProviderFailed, p.command)
		}
		return "", fmt.Errorf("%w: command %q failed: %w", ErrProviderFailed, p.command, err)
	}
	if stdout.overflow {
		return "", fmt.Errorf("%w: command %q output exceeds %d bytes", ErrProviderFailed, p.command, maxCLIOutput)
	}
	out := stdout.buf.String()
	if len(p.jsonField) == 0 {
		out = trimTrailingNewline(out)
		if out == "" {
			return "", fmt.Errorf("%w: command %q returned no value for key %q", ErrNotFound, p.command, key)
		}
		return out, nil
	}
	value, err := extractJSONField([]byte(out), p.jsonField)
	if err != nil {
		return "", fmt.Errorf("%w: command %q: %w", ErrProviderFailed, p.command, err)
	}
	if value == "" {
		return "", fmt.Errorf("%w: command %q returned an empty value for key %q", ErrNotFound, p.command, key)
	}
	return value, nil
}

// extractJSONField walks a decoded JSON document along path and returns the
// string value found there.
func extractJSONField(data []byte, path []string) (string, error) {
	var doc any
	if err := json.Unmarshal(data, &doc); err != nil {
		return "", fmt.Errorf("decode JSON output: %w", err)
	}
	cur := doc
	for i, seg := range path {
		obj, ok := cur.(map[string]any)
		if !ok {
			return "", fmt.Errorf("JSON field %q: value at %q is not an object", strings.Join(path, "."), strings.Join(path[:i], "."))
		}
		next, ok := obj[seg]
		if !ok {
			return "", fmt.Errorf("JSON field %q not found", strings.Join(path[:i+1], "."))
		}
		cur = next
	}
	s, ok := cur.(string)
	if !ok {
		return "", fmt.Errorf("JSON field %q is not a string", strings.Join(path, "."))
	}
	return s, nil
}

// cappedBuffer buffers up to max bytes and flags overflow while always
// reporting a full write so the child process never blocks on a full pipe.
type cappedBuffer struct {
	buf      bytes.Buffer
	max      int
	overflow bool
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	if room := c.max - c.buf.Len(); room < len(p) {
		if room > 0 {
			c.buf.Write(p[:room])
		}
		c.overflow = true
		return len(p), nil
	}
	return c.buf.Write(p)
}
