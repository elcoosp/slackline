package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elcoosp/slackline/internal/config"
	"github.com/elcoosp/slackline/internal/secrets"
	"github.com/elcoosp/slackline/internal/types"
)

const testOpenAIKey = "sk-test-secret-value-001"

func openAIFixture(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "provider", "openai", "testdata", "chat.json"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// fakeOpenAI serves the recorded chat-completions fixture and records the
// Authorization header it received.
func fakeOpenAI(t *testing.T, body []byte) (*httptest.Server, *[]string) {
	t.Helper()
	var auths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auths = append(auths, r.Header.Get("Authorization"))
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv, &auths
}

func parseConfig(t *testing.T, doc string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(doc))
	if err != nil {
		t.Fatalf("config.Parse: %v", err)
	}
	return cfg
}

func TestBuildOpenAIFromEnvSecret(t *testing.T) {
	srv, auths := fakeOpenAI(t, openAIFixture(t))
	t.Setenv("TEST_SLACKLINE_OPENAI_API_KEY", testOpenAIKey)
	cfg := parseConfig(t, `{
		"providers": {
			"batch": {"name": "batch", "prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 10}]}
		},
		"real_providers": {
			"openai": {"api_key": "OPENAI_API_KEY", "base_url": "`+srv.URL+`", "model": "gpt-4o-mini", "timeout_ms": 2000,
				"price_input_per_1m": 0.15, "price_output_per_1m": 0.60}
		},
		"secrets": {"provider": "env", "prefix": "TEST_SLACKLINE_"}
	}`)

	var audited []secrets.AccessEvent
	set, err := Build(context.Background(), cfg, Options{
		Audit: func(ev secrets.AccessEvent) { audited = append(audited, ev) },
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = set.Close() }()

	if got := set.Descriptions[types.Realtime]; got != "openai:gpt-4o-mini" {
		t.Fatalf("realtime description = %q", got)
	}
	if got := set.Providers[types.Realtime].Name(); got != "openai" {
		t.Fatalf("realtime provider name = %q", got)
	}
	if got := set.Providers[types.Batch].Name(); got != "batch" {
		t.Fatalf("batch provider name = %q (want simulated fallback)", got)
	}
	if len(audited) != 1 || !audited[0].OK || audited[0].Key != "OPENAI_API_KEY" || audited[0].Source != secrets.SourceEnv {
		t.Fatalf("audit = %+v", audited)
	}
	for _, ev := range audited {
		if strings.Contains(ev.Key, testOpenAIKey) || strings.Contains(ev.Reason, testOpenAIKey) {
			t.Fatalf("audit leaked secret: %+v", ev)
		}
	}

	res, err := set.Providers[types.Realtime].Call(context.Background(), types.Call{TaskID: "t1", Step: 1, Prompt: "hi"})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	wantCost := 0.15*12/1e6 + 0.60*34/1e6
	if math.Abs(res.Cost-wantCost) > 1e-12 {
		t.Fatalf("cost = %v, want %v", res.Cost, wantCost)
	}
	if len(*auths) == 0 || (*auths)[0] != "Bearer "+testOpenAIKey {
		t.Fatalf("authorization header = %v", *auths)
	}
}

func TestBuildMissingSecretNamesKeyNotValue(t *testing.T) {
	t.Setenv("SENTINEL_OTHER_KEY", "sentinel-secret-value-xyz")
	cfg := parseConfig(t, `{
		"providers": {
			"batch": {"name": "batch", "prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 10}]}
		},
		"real_providers": {
			"openai": {"api_key": "OPENAI_API_KEY", "base_url": "http://127.0.0.1:1"}
		},
		"secrets": {"provider": "env", "prefix": "TEST_SLACKLINE_"}
	}`)
	_, err := Build(context.Background(), cfg, Options{
		LookupEnv: func(name string) (string, bool) { return os.LookupEnv(name) },
	})
	if err == nil {
		t.Fatal("want error for missing secret")
	}
	if !errors.Is(err, secrets.ErrNotFound) {
		t.Fatalf("error = %v, want secrets.ErrNotFound", err)
	}
	if !strings.Contains(err.Error(), "OPENAI_API_KEY") {
		t.Fatalf("error should name the secret key: %v", err)
	}
	if strings.Contains(err.Error(), "sentinel-secret-value-xyz") {
		t.Fatalf("error leaked an unrelated secret value: %v", err)
	}
}

func TestBuildFromFileSecret(t *testing.T) {
	srv, auths := fakeOpenAI(t, openAIFixture(t))
	dir := t.TempDir()
	path := filepath.Join(dir, "secrets.json")
	b, err := json.Marshal(map[string]string{"OPENAI_API_KEY": testOpenAIKey})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := parseConfig(t, `{
		"providers": {
			"batch": {"name": "batch", "prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 10}]}
		},
		"real_providers": {
			"openai": {"api_key": "OPENAI_API_KEY", "base_url": "`+srv.URL+`"}
		},
		"secrets": {"provider": "file", "file": "`+path+`"}
	}`)
	set, err := Build(context.Background(), cfg, Options{})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = set.Close() }()
	if _, err := set.Providers[types.Realtime].Call(context.Background(), types.Call{TaskID: "t1", Step: 1, Prompt: "hi"}); err != nil {
		t.Fatalf("Call: %v", err)
	}
	if len(*auths) == 0 || (*auths)[0] != "Bearer "+testOpenAIKey {
		t.Fatalf("authorization header = %v", *auths)
	}
}

func TestBuildSimulatedFallbackWhenNoRealProviders(t *testing.T) {
	cfg := parseConfig(t, `{
		"providers": {
			"realtime": {"name": "rt", "prices": [{"fraction": 1, "price": 0.05}], "latencies": [{"fraction": 1, "duration_ms": 10}], "seed": 1},
			"batch": {"name": "bt", "prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 10}], "seed": 2}
		}
	}`)
	set, err := Build(context.Background(), cfg, Options{})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = set.Close() }()
	if !strings.HasPrefix(set.Descriptions[types.Realtime], "simulated:") || !strings.HasPrefix(set.Descriptions[types.Batch], "simulated:") {
		t.Fatalf("descriptions = %v", set.Descriptions)
	}
}

func TestBuildAnthropicAndGeminiConstruct(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", testOpenAIKey)
	t.Setenv("GEMINI_API_KEY", testOpenAIKey)
	cfg := parseConfig(t, `{
		"providers": {
			"batch": {"name": "batch", "prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 10}]}
		},
		"real_providers": {
			"anthropic": {"api_key": "ANTHROPIC_API_KEY", "base_url": "http://127.0.0.1:1"}
		}
	}`)
	set, err := Build(context.Background(), cfg, Options{})
	if err != nil {
		t.Fatalf("Build anthropic: %v", err)
	}
	_ = set.Close()
	if got := set.Providers[types.Realtime].Name(); got != "anthropic" {
		t.Fatalf("provider = %q", got)
	}

	cfg = parseConfig(t, `{
		"providers": {
			"batch": {"name": "batch", "prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 10}]}
		},
		"real_providers": {
			"gemini": {"mode": "realtime", "api_key": "GEMINI_API_KEY", "base_url": "http://127.0.0.1:1"}
		}
	}`)
	set, err = Build(context.Background(), cfg, Options{LookupEnv: os.LookupEnv})
	if err != nil {
		t.Fatalf("Build gemini: %v", err)
	}
	defer func() { _ = set.Close() }()
	if got := set.Providers[types.Realtime].Name(); got != "gemini" {
		t.Fatalf("provider = %q", got)
	}
}

func TestConfigRejectsAmbiguousOrMalformedRealProviders(t *testing.T) {
	cases := []struct {
		name string
		doc  string
		want string
	}{
		{
			name: "two vendors same mode",
			doc: `{"providers":{"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"real_providers":{"openai":{"api_key":"OPENAI_API_KEY"},"anthropic":{"api_key":"ANTHROPIC_API_KEY"}}}`,
			want: "both claim mode realtime",
		},
		{
			name: "unknown vendor",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"real_providers":{"cohere":{"api_key":"COHERE_API_KEY"}}}`,
			want: "not a supported vendor",
		},
		{
			name: "missing api_key",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"real_providers":{"openai":{"model":"gpt-4o-mini"}}}`,
			want: "api_key is required",
		},
		{
			name: "bad mode",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"real_providers":{"openai":{"api_key":"OPENAI_API_KEY","mode":"turbo"}}}`,
			want: "must be realtime or batch",
		},
		{
			name: "negative price",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"real_providers":{"openai":{"api_key":"OPENAI_API_KEY","price_input_per_1m":-1}}}`,
			want: "price_input_per_1m",
		},
		{
			name: "unknown secrets provider",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"secrets":{"provider":"magic"}}`,
			want: "secrets.provider",
		},
		{
			name: "file block missing path",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"secrets":{"provider":"file"}}`,
			want: "secrets.file is required",
		},
		{
			name: "vault block missing path",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"secrets":{"provider":"vault","vault":{"addr":"http://vault:8200"}}}`,
			want: "secrets.vault.path is required",
		},
		{
			name: "cloudcli without command",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"secrets":{"provider":"cloudcli"}}`,
			want: "secrets.cloudcli.command is required",
		},
		{
			name: "mismatched secrets block",
			doc: `{"providers":{"realtime":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]},"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":10}]}},
				"secrets":{"provider":"env","file":"/tmp/secrets.json"}}`,
			want: "only valid when secrets.provider=file",
		},
		{
			name: "real vendor without simulated batch and no batch vendor",
			doc:  `{"providers":{},"real_providers":{"openai":{"api_key":"OPENAI_API_KEY"}}}`,
			want: "providers.batch is required",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Parse([]byte(tc.doc))
			if err == nil {
				t.Fatalf("want error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want substring %q", err, tc.want)
			}
		})
	}
}
