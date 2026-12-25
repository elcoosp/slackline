package gemini

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/httpx"
	"github.com/elcoosp/slackline/internal/types"
)

const testKey = "AIza-test-secret"

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newAdapter(t *testing.T, baseURL string, mut func(*Config)) *Provider {
	t.Helper()
	cfg := Config{
		APIKey: testKey, BaseURL: baseURL, Model: "gemini-1.5-flash",
		Prices:  httpx.PriceTable{InputPer1M: 0.075, OutputPer1M: 0.30},
		Clock:   clock.NewReal(),
		Retry:   httpx.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond, Seed: 3},
		Timeout: 2 * time.Second,
	}
	if mut != nil {
		mut(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestGenerateGoldenCostAndHeader(t *testing.T) {
	body := fixture(t, "generate.json")
	var gotKey, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("x-goog-api-key")
		gotPath = r.URL.Path
		_, _ = io.ReadAll(r.Body)
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	res, err := p.CallAt(context.Background(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if gotKey != testKey {
		t.Fatalf("api key header = %q", gotKey)
	}
	if gotPath != "/models/gemini-1.5-flash:generateContent" {
		t.Fatalf("path = %q", gotPath)
	}
	const want = 12*0.075/1e6 + 34*0.30/1e6
	if diff := res.Cost - want; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("cost = %v, want %v", res.Cost, want)
	}
	if res.ProviderID != "gemini" {
		t.Fatalf("provider = %q", res.ProviderID)
	}
}

func TestStreaming(t *testing.T) {
	stream := fixture(t, "stream.txt")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, ":streamGenerateContent") {
			t.Errorf("stream path = %s", r.URL.Path)
		}
		_, _ = w.Write(stream)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	var deltas []string
	res, err := p.CallStream(context.Background(), types.Call{IdempotencyKey: "s", Prompt: "hi"}, func(text string) error {
		deltas = append(deltas, text)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(deltas, "") != "Hello" {
		t.Fatalf("deltas = %v", deltas)
	}
	const want = 10*0.075/1e6 + 5*0.30/1e6
	if diff := res.Cost - want; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("stream cost = %v, want %v", res.Cost, want)
	}
}

func TestInvalidKeyIsTokenExpiredWithoutLeak(t *testing.T) {
	body := fixture(t, "error_401.json")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	_, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"})
	if !errors.Is(err, httpx.ErrInvalidRequest) {
		t.Fatalf("err = %v, want ErrInvalidRequest", err)
	}
	if strings.Contains(err.Error(), testKey) {
		t.Fatal("error leaked API key")
	}
}

func TestRetryOnRateLimit(t *testing.T) {
	body := fixture(t, "generate.json")
	var attempts int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write(body)
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	if _, err := p.Call(context.Background(), types.Call{IdempotencyKey: "k", Prompt: "hi"}); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
}

func TestPing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models" {
			t.Errorf("ping path = %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"models":[]}`))
	}))
	defer srv.Close()
	p := newAdapter(t, srv.URL, nil)
	if err := p.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
}
