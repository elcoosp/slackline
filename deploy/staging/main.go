// Command staging runs a gateway backed either by simulated providers or by
// real vendor adapters, with a durable journal, a shared Prometheus metrics
// registry and optional OTLP trace export for the staging observability stack.
//
// Pass -config (or SLACKLINE_CONFIG) to load a JSON configuration that selects
// real providers and how their API keys are resolved. Without a configuration
// the server runs simulated realtime and batch providers.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/elcoosp/slackline/internal/bootstrap"
	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/config"
	"github.com/elcoosp/slackline/internal/gateway"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/metrics"
	sotel "github.com/elcoosp/slackline/internal/otel"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/secrets"
	"github.com/elcoosp/slackline/internal/types"
	"go.opentelemetry.io/otel"
)

func main() {
	if err := run(); err != nil {
		log.Println("slackline staging:", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", envOr("SLACKLINE_ADDR", ":8080"), "listen address")
	journalPath := flag.String("journal", envOr("SLACKLINE_JOURNAL", "journal.wal"), "journal WAL path")
	configPath := flag.String("config", envOr("SLACKLINE_CONFIG", ""), "JSON configuration path; enables real providers")
	serviceName := flag.String("service-name", envOr("OTEL_SERVICE_NAME", "slackline-staging"), "OTel service name")
	otlpEndpoint := flag.String("otlp-endpoint", envOr("OTEL_EXPORTER_OTLP_ENDPOINT", ""), "OTLP HTTP endpoint (host:port or URL)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if raw := strings.TrimSpace(*otlpEndpoint); raw != "" {
		endpoint, err := parseOTLPEndpoint(raw)
		if err != nil {
			return err
		}
		tp, err := sotel.NewTracerProvider(ctx, sotel.SetupConfig{
			ServiceName:  *serviceName,
			OTLPEndpoint: endpoint,
			Insecure:     true,
		})
		if err != nil {
			return err
		}
		otel.SetTracerProvider(tp)
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := tp.Shutdown(shutdownCtx); err != nil {
				log.Println("otel shutdown:", err)
			}
		}()
	}

	cfg, err := loadConfig(*configPath)
	if err != nil {
		return err
	}
	clk := clock.NewReal()
	reg := metrics.NewRegistry()
	set, err := bootstrap.Build(ctx, cfg, bootstrap.Options{
		Clock:   clk,
		Metrics: reg,
		Audit:   logSecretAudit,
	})
	if err != nil {
		return err
	}
	defer func() { _ = set.Close() }()

	w, err := journal.Open(*journalPath, journal.Options{Clock: clk})
	if err != nil {
		return err
	}
	defer func() { _ = w.Close() }()

	gw, err := newGateway(cfg, set, w, clk, reg)
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	log.Printf("slackline staging listening on %s (service %s, realtime=%s, batch=%s)",
		ln.Addr(), *serviceName, set.Descriptions[types.Realtime], set.Descriptions[types.Batch])
	return gw.Serve(ctx, ln)
}

// newGateway wires the gateway with the configured HTTP limits, journal,
// decision log and the shared metrics registry used by both gateway and
// provider adapters.
func newGateway(cfg *config.Config, set *bootstrap.Set, w *journal.Journal, clk clock.Clock, reg *metrics.Registry) (*gateway.Gateway, error) {
	return gateway.New(gateway.Config{
		Policy:            policy.New(),
		Providers:         set.Providers,
		Journal:           w,
		DecisionLog:       sotel.NewDecideLog(4096),
		Clock:             clk,
		Estimates:         types.Estimates{RealtimeQ: 80 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true},
		MaxBodyBytes:      cfg.Gateway.MaxBodyBytes,
		ReadHeaderTimeout: cfg.Gateway.ReadHeaderTimeout(),
		ReadTimeout:       cfg.Gateway.ReadTimeout(),
		WriteTimeout:      cfg.Gateway.WriteTimeout(),
		IdleTimeout:       cfg.Gateway.IdleTimeout(),
		ShutdownTimeout:   cfg.Gateway.ShutdownTimeout(),
		Metrics:           reg,
	})
}

// loadConfig reads the JSON configuration at path, or returns the built-in
// simulated configuration when path is empty.
func loadConfig(path string) (*config.Config, error) {
	if strings.TrimSpace(path) != "" {
		return config.LoadFile(path)
	}
	return defaultConfig(), nil
}

// defaultConfig mirrors the staging defaults: one simulated realtime provider
// and one simulated batch provider.
func defaultConfig() *config.Config {
	cfg := &config.Config{
		Providers: config.Providers{
			Realtime: config.Provider{
				Name: "rt",
				Prices: []config.PricePoint{
					{Fraction: 1, Price: 0.05},
				},
				Latencies: []config.LatencyPoint{
					{Fraction: 0.5, DurationMS: 20},
					{Fraction: 0.95, DurationMS: 80},
					{Fraction: 1, DurationMS: 200},
				},
				Seed: 1,
			},
			Batch: config.Provider{
				Name: "bt",
				Prices: []config.PricePoint{
					{Fraction: 1, Price: 0.01},
				},
				Latencies: []config.LatencyPoint{
					{Fraction: 0.5, DurationMS: 200},
					{Fraction: 0.95, DurationMS: 500},
					{Fraction: 1, DurationMS: 1000},
				},
				Seed: 2,
			},
		},
	}
	cfg.Normalize()
	return cfg
}

// logSecretAudit records value-free secret lookups: key name, source, outcome.
func logSecretAudit(ev secrets.AccessEvent) {
	if ev.OK {
		log.Printf("secret lookup ok key=%s source=%s", ev.Key, ev.Source)
		return
	}
	log.Printf("secret lookup failed key=%s source=%s reason=%s", ev.Key, ev.Source, ev.Reason)
}

func parseOTLPEndpoint(raw string) (string, error) {
	if !strings.Contains(raw, "://") {
		return raw, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	if u.Host == "" {
		return "", errors.New("otlp endpoint URL has no host")
	}
	return u.Host, nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
