package secrets

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type auditRecorder struct {
	events []AccessEvent
}

func (r *auditRecorder) hook() AuditHook {
	return func(ev AccessEvent) { r.events = append(r.events, ev) }
}

func (r *auditRecorder) last(t *testing.T) AccessEvent {
	t.Helper()
	if len(r.events) == 0 {
		t.Fatal("no audit events recorded")
	}
	return r.events[len(r.events)-1]
}

func TestSecretNeverRendersValue(t *testing.T) {
	const raw = "hunter2-super-secret"
	s := NewSecret(raw)
	if s.Reveal() != raw {
		t.Fatalf("Reveal() = %q, want raw value", s.Reveal())
	}
	if s.IsZero() {
		t.Fatal("IsZero() = true for non-empty secret")
	}
	if NewSecret("").IsZero() != true {
		t.Fatal("IsZero() = false for empty secret")
	}
	rendered := []string{
		s.String(),
		s.GoString(),
		fmt.Sprintf("%s %v %+v %#v %q", s, s, s, s, s),
	}
	for _, got := range rendered {
		if strings.Contains(got, raw) || !strings.Contains(got, redacted) {
			t.Errorf("rendered secret %q leaked value or missed placeholder", got)
		}
	}
	b, err := json.Marshal(map[string]any{"api": s, "nested": struct{ Token Secret }{Token: s}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), raw) {
		t.Fatalf("JSON leaked secret: %s", b)
	}
	var buf strings.Builder
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	logger.Info("configured", "api", s, "wrapped", struct{ Token Secret }{Token: s})
	if strings.Contains(buf.String(), raw) {
		t.Fatalf("slog leaked secret: %s", buf.String())
	}
}

func TestEnvTokenProvider(t *testing.T) {
	clk := clock.NewVirtual(epoch)
	rec := &auditRecorder{}
	p, err := NewEnvTokenProvider(EnvConfig{
		Prefix: "SLACKLINE_",
		Lookup: func(name string) (string, bool) {
			switch name {
			case "SLACKLINE_OPENAI_KEY":
				return "sk-test", true
			case "SLACKLINE_EMPTY":
				return "", true
			default:
				return "", false
			}
		},
		Clock: clk,
		Audit: rec.hook(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.Source() != SourceEnv {
		t.Fatalf("Source() = %q", p.Source())
	}
	got, err := p.Get(context.Background(), "OPENAI_KEY")
	if err != nil {
		t.Fatal(err)
	}
	if got != "sk-test" {
		t.Fatalf("Get = %q, want sk-test", got)
	}
	ev := rec.last(t)
	if !ev.OK || ev.Key != "OPENAI_KEY" || ev.Source != SourceEnv || !ev.At.Equal(epoch) || ev.Reason != "" {
		t.Fatalf("success audit event = %+v", ev)
	}

	if _, err := p.Get(context.Background(), "MISSING"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing key err = %v, want ErrNotFound", err)
	}
	ev = rec.last(t)
	if ev.OK || ev.Reason != "not_found" || ev.Key != "MISSING" {
		t.Fatalf("failure audit event = %+v", ev)
	}
	if strings.Contains(fmt.Sprint(ev), "sk-test") {
		t.Fatalf("audit event leaked a value: %+v", ev)
	}

	if _, err := p.Get(context.Background(), "EMPTY"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty env err = %v, want ErrNotFound", err)
	}
	if _, err := p.Get(context.Background(), "bad\nkey"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("control key err = %v, want ErrInvalidKey", err)
	}
	if _, err := p.Get(context.Background(), ""); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("empty key err = %v, want ErrInvalidKey", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.Get(ctx, "OPENAI_KEY"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled ctx err = %v", err)
	}
	if ev := rec.last(t); ev.Reason != "cancelled" {
		t.Fatalf("cancelled audit event = %+v", ev)
	}
}

func TestEnvTokenProviderReadsOSEnv(t *testing.T) {
	t.Setenv("SLACKLINE_TEST_TOKEN", "from-env")
	p, err := NewEnvTokenProvider(EnvConfig{Prefix: "SLACKLINE_", Audit: func(AccessEvent) {}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Get(context.Background(), "TEST_TOKEN")
	if err != nil || got != "from-env" {
		t.Fatalf("Get = %q, %v", got, err)
	}
}

func TestFileTokenProvider(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secrets.json")
	if err := os.WriteFile(path, []byte(`{"api":"first","other":"two"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	clk := clock.NewVirtual(epoch)
	rec := &auditRecorder{}
	p, err := NewFileTokenProvider(FileConfig{Path: path, Clock: clk, Audit: rec.hook()})
	if err != nil {
		t.Fatal(err)
	}
	if p.Source() != SourceFile {
		t.Fatalf("Source() = %q", p.Source())
	}
	got, err := p.Get(context.Background(), "api")
	if err != nil || got != "first" {
		t.Fatalf("Get = %q, %v", got, err)
	}
	if ev := rec.last(t); !ev.OK || ev.Source != SourceFile || ev.Key != "api" {
		t.Fatalf("audit event = %+v", ev)
	}
	if _, err := p.Get(context.Background(), "absent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("absent err = %v", err)
	}
	if err := os.WriteFile(path, []byte(`{"api":"rotated"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.Reload(); err != nil {
		t.Fatal(err)
	}
	got, err = p.Get(context.Background(), "api")
	if err != nil || got != "rotated" {
		t.Fatalf("after reload Get = %q, %v", got, err)
	}
	// A failed reload keeps the previous values.
	if err := os.WriteFile(path, []byte(`not json`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.Reload(); err == nil {
		t.Fatal("Reload succeeded on invalid JSON")
	}
	if got, err := p.Get(context.Background(), "api"); err != nil || got != "rotated" {
		t.Fatalf("after failed reload Get = %q, %v", got, err)
	}
	if _, err := NewFileTokenProvider(FileConfig{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty path err = %v", err)
	}
	if _, err := NewFileTokenProvider(FileConfig{Path: filepath.Join(dir, "missing.json")}); err == nil {
		t.Fatal("missing file accepted")
	}
}
