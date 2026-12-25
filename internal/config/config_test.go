package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elcoosp/slackline/internal/types"
)

const validJSON = `{
  "providers": {
    "realtime": {
      "name": "rt",
      "prices": [{"fraction": 0.5, "price": 0.02}, {"fraction": 1.0, "price": 0.05}],
      "latencies": [{"fraction": 1.0, "duration_ms": 120}],
      "failure_chance": 0.01,
      "rate_limit": 50,
      "burst": 10,
      "seed": 7
    },
    "batch": {
      "prices": [{"fraction": 1.0, "price": 0.01}],
      "latencies": [{"fraction": 1.0, "duration_ms": 300}]
    }
  },
  "tenants": {
    "acme": {"rate": 5, "burst": 10, "quota_per_minute": 120}
  },
  "default_tenant": {"rate": 2, "burst": 4},
  "gateway": {
    "max_body_bytes": 2048,
    "read_header_timeout_ms": 1000,
    "read_timeout_ms": 2000,
    "write_timeout_ms": 3000,
    "idle_timeout_ms": 4000,
    "shutdown_timeout_ms": 5000
  },
  "timeouts": {"realtime_ms": 1500, "batch_ms": 4500},
  "retries": {"max_attempts": 4, "base_delay_ms": 50, "max_delay_ms": 500}
}`

func TestParseValid(t *testing.T) {
	cfg, err := Parse([]byte(validJSON))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Providers.Realtime.Name != "rt" {
		t.Fatalf("realtime name = %q", cfg.Providers.Realtime.Name)
	}
	if cfg.Providers.Batch.Name != "batch" {
		t.Fatalf("batch default name = %q", cfg.Providers.Batch.Name)
	}
	if cfg.Gateway.MaxBodyBytes != 2048 || cfg.Gateway.ReadHeaderTimeout() != 1000*1000000 {
		t.Fatalf("gateway = %+v", cfg.Gateway)
	}
	if cfg.Timeouts.Realtime() != 1500*1000000 || cfg.Timeouts.Batch() != 4500*1000000 {
		t.Fatalf("timeouts = %+v", cfg.Timeouts)
	}
	if cfg.Retries.MaxAttempts != 4 || cfg.Retries.BaseDelay() != 50*1000000 || cfg.Retries.MaxDelay() != 500*1000000 {
		t.Fatalf("retries = %+v", cfg.Retries)
	}
	tenants, def := cfg.TenantConfigs()
	if tenants["acme"].Rate != 5 || tenants["acme"].Burst != 10 || tenants["acme"].QuotaPerMinute != 120 {
		t.Fatalf("tenant acme = %+v", tenants["acme"])
	}
	if def.Rate != 2 || def.Burst != 4 {
		t.Fatalf("default tenant = %+v", def)
	}
	providers := cfg.ProviderConfigs()
	rt := providers[types.Realtime]
	if rt.Name != "rt" || len(rt.Prices) != 2 || rt.Prices[1].Price != 0.05 ||
		len(rt.Latencies) != 1 || rt.Latencies[0].Duration != 120*1000000 ||
		rt.FailureChance != 0.01 || rt.RateLimit != 50 || rt.Burst != 10 || rt.Seed != 7 {
		t.Fatalf("realtime provider config = %+v", rt)
	}
	if rt.Mode != types.Realtime {
		t.Fatalf("realtime mode = %v", rt.Mode)
	}
}

func TestParseAppliesDefaults(t *testing.T) {
	cfg, err := Parse([]byte(`{
      "providers": {
        "realtime": {"prices": [{"fraction": 1, "price": 0.05}], "latencies": [{"fraction": 1, "duration_ms": 10}]},
        "batch": {"prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 20}]}
      }
    }`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Providers.Realtime.Name != "realtime" || cfg.Providers.Batch.Name != "batch" {
		t.Fatalf("provider names = %q, %q", cfg.Providers.Realtime.Name, cfg.Providers.Batch.Name)
	}
	if cfg.Gateway.MaxBodyBytes != DefaultMaxBodyBytes ||
		cfg.Gateway.ReadHeaderTimeoutMS != DefaultReadHeaderTimeout ||
		cfg.Gateway.ShutdownTimeoutMS != DefaultShutdownTimeout {
		t.Fatalf("gateway defaults = %+v", cfg.Gateway)
	}
	if cfg.Timeouts.RealtimeMS != DefaultRealtimeTimeout || cfg.Timeouts.BatchMS != DefaultBatchTimeout {
		t.Fatalf("timeout defaults = %+v", cfg.Timeouts)
	}
	if cfg.Retries.MaxAttempts != DefaultMaxAttempts ||
		cfg.Retries.BaseDelayMS != DefaultBaseDelayMS ||
		cfg.Retries.MaxDelayMS != DefaultMaxDelayMS {
		t.Fatalf("retry defaults = %+v", cfg.Retries)
	}
}

func TestParseRejectsUnknownFields(t *testing.T) {
	_, err := Parse([]byte(`{
      "providers": {
        "realtime": {"prices": [{"fraction": 1, "price": 0.05}], "latencies": [{"fraction": 1, "duration_ms": 10}]},
        "batch": {"prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 20}]}
      },
      "mystery": true
    }`))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v, want ErrInvalid", err)
	}
	if !strings.Contains(err.Error(), `unknown field "mystery"`) {
		t.Fatalf("err = %v, want unknown field message", err)
	}
}

func TestParseRejectsTrailingData(t *testing.T) {
	_, err := Parse([]byte(`{
      "providers": {
        "realtime": {"prices": [{"fraction": 1, "price": 0.05}], "latencies": [{"fraction": 1, "duration_ms": 10}]},
        "batch": {"prices": [{"fraction": 1, "price": 0.01}], "latencies": [{"fraction": 1, "duration_ms": 20}]}
      }
    } {"extra": 1}`))
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err = %v, want ErrInvalid", err)
	}
}

func TestValidationErrors(t *testing.T) {
	base := func() string { return validJSON }
	cases := []struct {
		name    string
		mutate  func(string) string
		wantSub string
	}{
		{"malformed", func(string) string { return `{` }, "invalid"},
		{"missing realtime", func(s string) string {
			return strings.Replace(s, `"realtime"`, `"other"`, 1)
		}, `unknown field "other"`},
		{"empty prices", func(s string) string {
			return strings.Replace(s, `"prices": [{"fraction": 0.5, "price": 0.02}, {"fraction": 1.0, "price": 0.05}]`, `"prices": []`, 1)
		}, "providers.realtime.prices must contain at least one point"},
		{"empty latencies", func(s string) string {
			return strings.Replace(s, `"latencies": [{"fraction": 1.0, "duration_ms": 120}]`, `"latencies": []`, 1)
		}, "providers.realtime.latencies must contain at least one point"},
		{"fraction zero", func(s string) string {
			return strings.Replace(s, `"fraction": 0.5`, `"fraction": 0`, 1)
		}, "fraction"},
		{"fraction above one", func(s string) string {
			return strings.Replace(s, `"fraction": 1.0, "price": 0.05`, `"fraction": 1.2, "price": 0.05`, 1)
		}, "fraction"},
		{"non monotone", func(s string) string {
			return strings.Replace(s, `{"fraction": 0.5, "price": 0.02}, {"fraction": 1.0, "price": 0.05}`, `{"fraction": 0.8, "price": 0.02}, {"fraction": 0.7, "price": 0.05}`, 1)
		}, "not monotone"},
		{"last fraction not one", func(s string) string {
			return strings.Replace(s, `{"fraction": 0.5, "price": 0.02}, {"fraction": 1.0, "price": 0.05}`, `{"fraction": 0.5, "price": 0.02}`, 1)
		}, "last fraction must be 1.0"},
		{"negative price", func(s string) string {
			return strings.Replace(s, `"price": 0.02`, `"price": -1`, 1)
		}, "price"},
		{"negative latency", func(s string) string {
			return strings.Replace(s, `"duration_ms": 120`, `"duration_ms": -1`, 1)
		}, "duration_ms"},
		{"failure chance", func(s string) string {
			return strings.Replace(s, `"failure_chance": 0.01`, `"failure_chance": 1.5`, 1)
		}, "failure_chance"},
		{"negative rate limit", func(s string) string {
			return strings.Replace(s, `"rate_limit": 50`, `"rate_limit": -1`, 1)
		}, "rate_limit"},
		{"negative burst", func(s string) string {
			return strings.Replace(s, `"burst": 10`, `"burst": -1`, 1)
		}, "burst"},
		{"negative tenant rate", func(s string) string {
			return strings.Replace(s, `"rate": 5`, `"rate": -5`, 1)
		}, "tenants.acme.rate"},
		{"negative tenant quota", func(s string) string {
			return strings.Replace(s, `"quota_per_minute": 120`, `"quota_per_minute": -2`, 1)
		}, "quota_per_minute"},
		{"negative gateway body", func(s string) string {
			return strings.Replace(s, `"max_body_bytes": 2048`, `"max_body_bytes": -1`, 1)
		}, "gateway.max_body_bytes"},
		{"negative gateway timeout", func(s string) string {
			return strings.Replace(s, `"idle_timeout_ms": 4000`, `"idle_timeout_ms": -1`, 1)
		}, "gateway.idle_timeout_ms"},
		{"negative provider timeout", func(s string) string {
			return strings.Replace(s, `"batch_ms": 4500`, `"batch_ms": -1`, 1)
		}, "timeouts.batch_ms"},
		{"negative max attempts", func(s string) string {
			return strings.Replace(s, `"max_attempts": 4`, `"max_attempts": -1`, 1)
		}, "retries.max_attempts"},
		{"max delay below base", func(s string) string {
			return strings.Replace(s, `"max_delay_ms": 500`, `"max_delay_ms": 10`, 1)
		}, "below base_delay_ms"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.mutate(base())
			// Null default_tenant is rejected as a null value; JSON null must
			// actually decode to the pointer.
			_, err := Parse([]byte(in))
			if err == nil {
				t.Fatalf("Parse accepted invalid config:\n%s", in)
			}
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantSub)
			}
		})
	}
}

func TestMissingProvidersReported(t *testing.T) {
	_, err := Parse([]byte(`{"providers":{"batch":{"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":5}]}}}`))
	if err == nil || !strings.Contains(err.Error(), "providers.realtime is required") {
		t.Fatalf("err = %v", err)
	}
}

func TestLoadFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(validJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Providers.Realtime.Name != "rt" {
		t.Fatalf("realtime name = %q", cfg.Providers.Realtime.Name)
	}
	if _, err := LoadFile(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("missing file accepted")
	}
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte(`{"providers":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = LoadFile(bad)
	if !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), bad) {
		t.Fatalf("err = %v, want ErrInvalid mentioning path", err)
	}
}
