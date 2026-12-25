package secrets

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elcoosp/slackline/internal/clock"
)

// writeScript writes an executable shell script into dir and returns its path.
func writeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCloudCLITokenProviderJSONField(t *testing.T) {
	dir := t.TempDir()
	script := writeScript(t, dir, "fake-aws", `
if [ "$1" = "secretsmanager" ] && [ "$2" = "get-secret-value" ] && [ "$3" = "--secret-id" ]; then
  printf '{"ARN":"arn:aws:secretsmanager:...","Name":"%s","SecretString":"value-for-%s"}\n' "$4" "$4"
  exit 0
fi
echo "bad args" >&2
exit 2
`)
	rec := &auditRecorder{}
	clk := clock.NewVirtual(epoch)
	p, err := NewCloudCLITokenProvider(CloudCLIConfig{
		Command:   script,
		Args:      []string{"secretsmanager", "get-secret-value", "--secret-id", "{key}"},
		JSONField: "SecretString",
		Clock:     clk,
		Audit:     rec.hook(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.Source() != SourceCloudCLI {
		t.Fatalf("Source() = %q", p.Source())
	}
	got, err := p.Get(context.Background(), "openai/api")
	if err != nil {
		t.Fatal(err)
	}
	if got != "value-for-openai/api" {
		t.Fatalf("Get = %q", got)
	}
	if ev := rec.last(t); !ev.OK || ev.Source != SourceCloudCLI || ev.Key != "openai/api" || !ev.At.Equal(epoch) {
		t.Fatalf("audit event = %+v", ev)
	}
}

func TestCloudCLITokenProviderPlainTextAndNestedJSON(t *testing.T) {
	dir := t.TempDir()
	plain := writeScript(t, dir, "fake-gcloud", `printf '%s\n' "plain-$4"`)
	p, err := NewCloudCLITokenProvider(CloudCLIConfig{
		Command: plain,
		Args:    []string{"secrets", "versions", "access", "{key}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Get(context.Background(), "my-secret")
	if err != nil {
		t.Fatal(err)
	}
	// The script reads $4 as the argument; Args has 4 entries so the key is $4.
	if got != "plain-my-secret" {
		t.Fatalf("plain Get = %q", got)
	}

	nested := writeScript(t, dir, "fake-az", `printf '{"data":{"value":"nested-%s"}}\n' "$2"`)
	p, err = NewCloudCLITokenProvider(CloudCLIConfig{
		Command:   nested,
		Args:      []string{"--name", "{key}"},
		JSONField: "data.value",
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err = p.Get(context.Background(), "kv-name")
	if err != nil {
		t.Fatal(err)
	}
	if got != "nested-kv-name" {
		t.Fatalf("nested Get = %q", got)
	}
}

func TestCloudCLITokenProviderUsesPATH(t *testing.T) {
	dir := t.TempDir()
	writeScript(t, dir, "slackline-fake-cli", `printf 'from-path'`)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	p, err := NewCloudCLITokenProvider(CloudCLIConfig{
		Command: "slackline-fake-cli",
		Args:    []string{"{key}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Get(context.Background(), "k")
	if err != nil || got != "from-path" {
		t.Fatalf("Get = %q, %v", got, err)
	}
}

func TestCloudCLITokenProviderFailures(t *testing.T) {
	dir := t.TempDir()
	failing := writeScript(t, dir, "fail-cli", `echo "secret-should-not-leak" >&2; exit 3`)
	p, err := NewCloudCLITokenProvider(CloudCLIConfig{Command: failing})
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Get(context.Background(), "k")
	if !errors.Is(err, ErrProviderFailed) {
		t.Fatalf("failing err = %v, want ErrProviderFailed", err)
	}
	if strings.Contains(err.Error(), "secret-should-not-leak") {
		t.Fatalf("error leaked stderr: %v", err)
	}

	empty := writeScript(t, dir, "empty-cli", `exit 0`)
	p, err = NewCloudCLITokenProvider(CloudCLIConfig{Command: empty})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Get(context.Background(), "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty output err = %v, want ErrNotFound", err)
	}

	missingField := writeScript(t, dir, "field-cli", `printf '{"other":"x"}'`)
	p, err = NewCloudCLITokenProvider(CloudCLIConfig{Command: missingField, JSONField: "SecretString"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Get(context.Background(), "k"); !errors.Is(err, ErrProviderFailed) {
		t.Fatalf("missing field err = %v, want ErrProviderFailed", err)
	}

	nonString := writeScript(t, dir, "num-cli", `printf '{"value":42}'`)
	p, err = NewCloudCLITokenProvider(CloudCLIConfig{Command: nonString, JSONField: "value"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Get(context.Background(), "k"); !errors.Is(err, ErrProviderFailed) {
		t.Fatalf("non-string err = %v, want ErrProviderFailed", err)
	}

	if _, err := NewCloudCLITokenProvider(CloudCLIConfig{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty command err = %v", err)
	}
	if _, err := NewCloudCLITokenProvider(CloudCLIConfig{Command: "definitely-not-a-real-binary-xyz"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing command err = %v", err)
	}
	if _, err := NewCloudCLITokenProvider(CloudCLIConfig{Command: failing, JSONField: "a..b"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad field err = %v", err)
	}
}

func TestCloudCLITokenProviderPassesEnv(t *testing.T) {
	dir := t.TempDir()
	script := writeScript(t, dir, "env-cli", `printf '%s' "$SLACKLINE_FAKE_PROFILE"`)
	p, err := NewCloudCLITokenProvider(CloudCLIConfig{
		Command: script,
		Env:     []string{"SLACKLINE_FAKE_PROFILE=prod"},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Get(context.Background(), "k")
	if err != nil || got != "prod" {
		t.Fatalf("Get = %q, %v", got, err)
	}
}

func TestExtractJSONFieldErrors(t *testing.T) {
	if _, err := extractJSONField([]byte(`{`), []string{"a"}); err == nil {
		t.Fatal("invalid JSON accepted")
	}
	if _, err := extractJSONField([]byte(`{"a":1}`), []string{"a", "b"}); err == nil {
		t.Fatal("non-object traversal accepted")
	}
}
