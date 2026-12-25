package secrets

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/elcoosp/slackline/internal/clock"
)

func TestVaultTokenProvider(t *testing.T) {
	const wantPath = "/v1/secret/data/slackline/providers"
	clk := clock.NewVirtual(epoch)
	rec := &auditRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != wantPath {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("X-Vault-Token") != "vault-token" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Header.Get("X-Vault-Namespace") != "team-a" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"data":     map[string]any{"api": "vault-secret"},
				"metadata": map[string]any{"version": 1},
			},
		})
	}))
	defer srv.Close()

	p, err := NewVaultTokenProvider(VaultConfig{
		Addr:      srv.URL,
		Token:     "vault-token",
		Mount:     "secret",
		Path:      "slackline/providers",
		Namespace: "team-a",
		Clock:     clk,
		Audit:     rec.hook(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if p.Source() != SourceVault {
		t.Fatalf("Source() = %q", p.Source())
	}
	got, err := p.Get(context.Background(), "api")
	if err != nil || got != "vault-secret" {
		t.Fatalf("Get = %q, %v", got, err)
	}
	if ev := rec.last(t); !ev.OK || ev.Source != SourceVault || ev.Key != "api" || !ev.At.Equal(epoch) {
		t.Fatalf("audit event = %+v", ev)
	}
	if _, err := p.Get(context.Background(), "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing key err = %v", err)
	}
	if ev := rec.last(t); ev.Reason != "not_found" {
		t.Fatalf("missing audit event = %+v", ev)
	}
	if _, err := p.Get(context.Background(), "bad\x01key"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("invalid key err = %v", err)
	}
}

func TestVaultTokenProviderFailures(t *testing.T) {
	clk := clock.NewVirtual(epoch)
	var mode string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode {
		case "404":
			w.WriteHeader(http.StatusNotFound)
		case "500":
			w.WriteHeader(http.StatusInternalServerError)
		case "garbage":
			_, _ = w.Write([]byte("not json"))
		case "non-string":
			_, _ = w.Write([]byte(`{"data":{"data":{"api":42}}}`))
		}
	}))
	defer srv.Close()
	p, err := NewVaultTokenProvider(VaultConfig{Addr: srv.URL, Token: "t", Path: "kv/app", Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		mode string
		want error
	}{
		{"404", ErrNotFound},
		{"500", ErrProviderFailed},
		{"garbage", ErrProviderFailed},
		{"non-string", ErrProviderFailed},
	}
	for _, tc := range cases {
		mode = tc.mode
		if _, err := p.Get(context.Background(), "api"); !errors.Is(err, tc.want) {
			t.Errorf("mode %s: err = %v, want %v", tc.mode, err, tc.want)
		}
	}
}

func TestVaultTokenProviderConfig(t *testing.T) {
	t.Setenv("VAULT_ADDR", "")
	t.Setenv("VAULT_TOKEN", "")
	if _, err := NewVaultTokenProvider(VaultConfig{Token: "t"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing addr err = %v", err)
	}
	if _, err := NewVaultTokenProvider(VaultConfig{Addr: "http://127.0.0.1:8200"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing token err = %v", err)
	}
	if _, err := NewVaultTokenProvider(VaultConfig{Addr: "not-a-url", Token: "t", Path: "p"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bad addr err = %v", err)
	}
	if _, err := NewVaultTokenProvider(VaultConfig{Addr: "http://127.0.0.1:8200", Token: "t"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("missing path err = %v", err)
	}

	t.Setenv("VAULT_ADDR", "http://127.0.0.1:8200")
	t.Setenv("VAULT_TOKEN", "from-env")
	p, err := NewVaultTokenProvider(VaultConfig{Path: "kv/app"})
	if err != nil {
		t.Fatal(err)
	}
	if p.endpoint != "http://127.0.0.1:8200/v1/secret/data/kv/app" {
		t.Fatalf("endpoint = %q", p.endpoint)
	}
}
