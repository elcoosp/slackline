// Package secrets resolves secret values for providers from the environment,
// JSON files, Vault KV v2, or cloud CLIs. Resolved values are wrapped in
// Secret so formatting, logging or JSON encoding never reveals them, and every
// lookup emits a value-free AccessEvent through an optional audit hook.
//
// No provider calls the wall clock directly: audit timestamps come from the
// injected clock.Clock.
package secrets

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

// Sentinel errors returned by token providers. Errors never embed secret
// values, only key names, locations and status codes.
var (
	// ErrNotFound reports that the key does not exist in the backing store.
	ErrNotFound = errors.New("secrets: secret not found")
	// ErrInvalidKey reports an empty or control-character key.
	ErrInvalidKey = errors.New("secrets: invalid key")
	// ErrInvalidConfig reports an unusable provider configuration.
	ErrInvalidConfig = errors.New("secrets: invalid config")
	// ErrProviderFailed reports a transport or upstream failure.
	ErrProviderFailed = errors.New("secrets: provider failed")
)

// Sources recorded in audit events.
const (
	SourceEnv      = "env"
	SourceFile     = "file"
	SourceVault    = "vault"
	SourceCloudCLI = "cloudcli"
)

const redacted = "[redacted]"

// TokenProvider resolves the secret stored under key.
type TokenProvider interface {
	Get(ctx context.Context, key string) (string, error)
}

// Secret wraps a resolved secret value. String, GoString, MarshalJSON,
// MarshalText and slog.LogValuer always render a placeholder; call Reveal
// explicitly to obtain the raw value.
type Secret struct {
	value string
}

// NewSecret wraps value. The empty string is a valid (zero) secret.
func NewSecret(value string) Secret { return Secret{value: value} }

// Reveal returns the raw secret value.
func (s Secret) Reveal() string { return s.value }

// IsZero reports whether the secret holds no value.
func (s Secret) IsZero() bool { return s.value == "" }

// String implements fmt.Stringer without revealing the value.
func (s Secret) String() string { return redacted }

// GoString implements fmt.GoStringer without revealing the value.
func (s Secret) GoString() string { return "secrets.Secret{" + redacted + "}" }

// MarshalJSON encodes the secret as a fixed placeholder so encoding/json and
// structured logs never reveal the value.
func (s Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// MarshalText implements encoding.TextMarshaler without revealing the value.
func (s Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// LogValue implements slog.LogValuer without revealing the value.
func (s Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// AccessEvent describes one secret lookup attempt. It intentionally carries no
// secret value: only the key name, the provider source, whether the lookup
// succeeded, a coarse failure reason, and the timestamp from the injected
// clock.
type AccessEvent struct {
	Key    string
	Source string
	OK     bool
	Reason string
	At     time.Time
}

// AuditHook receives one AccessEvent per Get call, successful or not. Hooks
// must not block; slow sinks should buffer internally.
type AuditHook func(AccessEvent)

// audit emits a value-free event for one lookup.
func audit(hook AuditHook, clk clock.Clock, key, source string, err error) {
	if hook == nil {
		return
	}
	ev := AccessEvent{Key: key, Source: source, OK: err == nil, At: clk.Now()}
	if err != nil {
		ev.Reason = reasonFor(err)
	}
	hook(ev)
}

// reasonFor maps an error to a coarse, value-free audit reason.
func reasonFor(err error) string {
	switch {
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrInvalidKey):
		return "invalid_key"
	case errors.Is(err, ErrInvalidConfig):
		return "invalid_config"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return "provider_error"
	}
}

// validateKey rejects empty keys and keys with control characters.
func validateKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: empty", ErrInvalidKey)
	}
	for i := 0; i < len(key); i++ {
		if key[i] < 0x20 || key[i] == 0x7f {
			return fmt.Errorf("%w: control character at %d", ErrInvalidKey, i)
		}
	}
	return nil
}

// trimTrailingNewline removes a single trailing CR/LF sequence. CLI tools
// commonly append one to their output.
func trimTrailingNewline(s string) string {
	s = strings.TrimSuffix(s, "\n")
	return strings.TrimSuffix(s, "\r")
}

// clockOrReal returns clk when non-nil, otherwise the wall-clock adapter.
func clockOrReal(clk clock.Clock) clock.Clock {
	if clk == nil {
		return clock.NewReal()
	}
	return clk
}
