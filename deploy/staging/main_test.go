package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/bootstrap"
	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/metrics"
	"github.com/elcoosp/slackline/internal/types"
)

const stagingTestKey = "sk-staging-test-key"

// TestStagingRealProviderEndToEnd loads a configuration file that selects the
// OpenAI adapter with an env secret, wires the gateway the way run() does, and
// checks readiness, a /decide call and shared provider metrics.
func TestStagingRealProviderEndToEnd(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "provider", "openai", "testdata", "chat.json"))
	if err != nil {
		t.Fatal(err)
	}
	vendor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(fixture)
	}))
	defer vendor.Close()

	t.Setenv("SLACKLINE_STAGING_TEST_OPENAI_API_KEY", stagingTestKey)
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	doc := `{
		"providers": {
			"batch": {"name": "bt", "prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 10}], "seed": 2}
		},
		"real_providers": {
			"openai": {"api_key": "OPENAI_API_KEY", "base_url": "` + vendor.URL + `", "model": "gpt-4o-mini", "timeout_ms": 2000,
				"price_input_per_1m": 0.15, "price_output_per_1m": 0.60}
		},
		"secrets": {"provider": "env", "prefix": "SLACKLINE_STAGING_TEST_"},
		"gateway": {"max_body_bytes": 65536, "shutdown_timeout_ms": 1000}
	}`
	if err := os.WriteFile(cfgPath, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := loadConfig(cfgPath)
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	clk := clock.NewReal()
	reg := metrics.NewRegistry()
	set, err := bootstrap.Build(context.Background(), cfg, bootstrap.Options{Clock: clk, Metrics: reg})
	if err != nil {
		t.Fatalf("bootstrap.Build: %v", err)
	}
	defer func() { _ = set.Close() }()
	w, err := journal.Open(filepath.Join(dir, "journal.wal"), journal.Options{Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	gw, err := newGateway(cfg, set, w, clk, reg)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/readyz status = %d", resp.StatusCode)
	}
	var ready struct {
		Status string            `json:"status"`
		Checks map[string]string `json:"checks"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ready); err != nil {
		t.Fatal(err)
	}
	if ready.Status != "ready" {
		t.Fatalf("/readyz = %+v", ready)
	}

	now := time.Now().UTC()
	body := `{"task":{"ID":"t1","Deadline":"` + now.Add(10*time.Second).Format(time.RFC3339) + `","ExpectedSteps":1},"call":{"TaskID":"t1","Step":1,"IdempotencyKey":"k-staging","Prompt":"hi"}}`
	resp2, err := http.Post(srv.URL+"/decide", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp2.Body.Close() }()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("/decide status = %d", resp2.StatusCode)
	}
	var payload struct {
		Result struct {
			Cost float64 `json:"cost"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	wantCost := 0.15*12/1e6 + 0.60*34/1e6
	if diff := payload.Result.Cost - wantCost; diff < -1e-12 || diff > 1e-12 {
		t.Fatalf("cost = %v, want %v", payload.Result.Cost, wantCost)
	}

	metricsResp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = metricsResp.Body.Close() }()
	var buf strings.Builder
	b := make([]byte, 4096)
	for {
		n, err := metricsResp.Body.Read(b)
		buf.Write(b[:n])
		if err != nil {
			break
		}
	}
	if !strings.Contains(buf.String(), `provider_calls_total`) {
		t.Fatalf("shared metrics registry missing provider counters:\n%s", buf.String())
	}
}

func TestExampleRealConfigParses(t *testing.T) {
	cfg, err := loadConfig(filepath.Join("slackline.real.example.json"))
	if err != nil {
		t.Fatalf("example config: %v", err)
	}
	if _, _, ok := cfg.RealProviderFor(types.Realtime); !ok {
		t.Fatal("example config has no realtime vendor")
	}
}

func TestLoadConfigDefaultsToSimulated(t *testing.T) {
	cfg, err := loadConfig("")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Gateway.MaxBodyBytes <= 0 || cfg.Timeouts.Realtime() <= 0 {
		t.Fatalf("defaults not normalized: %+v", cfg.Gateway)
	}
	if len(cfg.Providers.Realtime.Prices) == 0 || len(cfg.Providers.Batch.Prices) == 0 {
		t.Fatal("default simulated providers missing")
	}
}
