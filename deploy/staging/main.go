// Command staging runs a gateway configured with simulated providers, a
// durable journal and OTLP trace export for the staging observability stack.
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

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/gateway"
	"github.com/elcoosp/slackline/internal/journal"
	sotel "github.com/elcoosp/slackline/internal/otel"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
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

	clk := clock.NewReal()
	rt, err := provider.NewSimulated(provider.Config{
		Name: "rt",
		Mode: types.Realtime,
		Seed: 1,
		Prices: []provider.PricePoint{
			{Fraction: 1, Price: 0.05},
		},
		Latencies: []provider.LatencyPoint{
			{Fraction: 0.5, Duration: 20 * time.Millisecond},
			{Fraction: 0.95, Duration: 80 * time.Millisecond},
			{Fraction: 1, Duration: 200 * time.Millisecond},
		},
	}, clk)
	if err != nil {
		return err
	}
	defer func() { _ = rt.Close() }()
	bt, err := provider.NewSimulated(provider.Config{
		Name: "bt",
		Mode: types.Batch,
		Seed: 2,
		Prices: []provider.PricePoint{
			{Fraction: 1, Price: 0.01},
		},
		Latencies: []provider.LatencyPoint{
			{Fraction: 0.5, Duration: 200 * time.Millisecond},
			{Fraction: 0.95, Duration: 500 * time.Millisecond},
			{Fraction: 1, Duration: time.Second},
		},
	}, clk)
	if err != nil {
		return err
	}
	defer func() { _ = bt.Close() }()

	w, err := journal.Open(*journalPath, journal.Options{Clock: clk})
	if err != nil {
		return err
	}
	defer func() { _ = w.Close() }()

	gw, err := gateway.New(gateway.Config{
		Policy:      policy.New(),
		Providers:   map[types.Mode]provider.Provider{types.Realtime: rt, types.Batch: bt},
		Journal:     w,
		DecisionLog: sotel.NewDecideLog(4096),
		Clock:       clk,
		Estimates:   types.Estimates{RealtimeQ: 80 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true},
	})
	if err != nil {
		return err
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	log.Printf("slackline staging listening on %s (service %s)", ln.Addr(), *serviceName)
	return gw.Serve(ctx, ln)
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
