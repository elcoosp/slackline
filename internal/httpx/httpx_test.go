package httpx

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestClassifyAndRetryable(t *testing.T) {
	cases := []struct {
		status int
		want   error
		retry  bool
	}{
		{401, ErrTokenExpired, false},
		{403, ErrTokenExpired, false},
		{400, ErrInvalidRequest, false},
		{429, ErrRateLimited, true},
		{500, ErrUpstream, true},
		{503, ErrUpstream, true},
	}
	for _, tc := range cases {
		got := Classify(tc.status)
		if !errors.Is(got, tc.want) {
			t.Errorf("Classify(%d) = %v, want %v", tc.status, got, tc.want)
		}
		if Retryable(got) != tc.retry {
			t.Errorf("Retryable(%d) = %v, want %v", tc.status, Retryable(got), tc.retry)
		}
	}
}

func TestPriceTableCost(t *testing.T) {
	p := PriceTable{InputPer1M: 3, OutputPer1M: 15}
	got := p.Cost(1000, 1000)
	want := 0.003 + 0.015
	if diff := got - want; diff > 1e-12 || diff < -1e-12 {
		t.Fatalf("cost = %v, want %v", got, want)
	}
}

func TestEstimateTokens(t *testing.T) {
	if EstimateTokens("") != 0 {
		t.Fatal("empty text should be 0 tokens")
	}
	if n := EstimateTokens("hello world"); n < 1 {
		t.Fatalf("tokens = %d", n)
	}
}

type errParser struct{}

func TestErrorNeverContainsSecrets(t *testing.T) {
	e := &Error{Provider: "openai", Op: "chat.completions", StatusCode: 401, Cause: ErrTokenExpired, Message: "invalid key"}
	if strings.Contains(e.Error(), "Bearer") {
		t.Fatalf("error string leaks auth: %v", e)
	}
	if !errors.Is(e, ErrTokenExpired) {
		t.Fatal("error does not unwrap to sentinel")
	}
}

func TestBreakerStatesAndBackoffCap(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := NewBreaker("p", BreakerConfig{Threshold: 2, OpenFor: time.Second, MaxOpenFor: 3 * time.Second})
	if !b.Allow(now) || b.State(now) != "closed" {
		t.Fatal("breaker should start closed")
	}
	b.RecordFailure(now)
	if b.State(now) != "closed" {
		t.Fatal("opened before threshold")
	}
	b.RecordFailure(now)
	if b.State(now) != "open" {
		t.Fatal("did not open at threshold")
	}
	if b.Allow(now.Add(500 * time.Millisecond)) {
		t.Fatal("open breaker allowed a call")
	}
	half := now.Add(2 * time.Second)
	if !b.Allow(half) || b.State(half) != "half-open" {
		t.Fatal("breaker did not enter half-open")
	}
	if b.Allow(half) {
		t.Fatal("half-open allowed a second concurrent probe")
	}
	b.RecordSuccess()
	if b.State(half) != "closed" {
		t.Fatal("success did not close breaker")
	}
	// Re-open from half-open doubles the open window and caps it.
	b2 := NewBreaker("p", BreakerConfig{Threshold: 1, OpenFor: time.Second, MaxOpenFor: 3 * time.Second})
	b2.RecordFailure(now)
	if b2.Allow(now.Add(time.Second - time.Millisecond)) {
		t.Fatal("allowed before open window elapsed")
	}
	if !b2.Allow(now.Add(time.Second)) {
		t.Fatal("did not probe after open window")
	}
	b2.RecordFailure(now.Add(time.Second))
	if b2.Allow(now.Add(2 * time.Second)) {
		t.Fatal("second open window should be 2s")
	}
	if !b2.Allow(now.Add(3 * time.Second)) {
		t.Fatal("did not allow after second window")
	}
	b2.RecordFailure(now.Add(3 * time.Second))
	if b2.Allow(now.Add(5*time.Second + 999*time.Millisecond)) {
		t.Fatal("open window should cap at 3s")
	}
	if !b2.Allow(now.Add(6 * time.Second)) {
		t.Fatal("did not allow after capped window")
	}
}

func TestRetryAfterParsing(t *testing.T) {
	if got := parseRetryAfter("2"); got != 2*time.Second {
		t.Fatalf("got %v", got)
	}
	if got := parseRetryAfter(""); got != 0 {
		t.Fatalf("got %v", got)
	}
	if got := parseRetryAfter("soon"); got != 0 {
		t.Fatalf("got %v", got)
	}
}

func TestBreakerOpenErrorIsTyped(t *testing.T) {
	c := NewClient(ClientConfig{Breaker: NewBreaker("p", BreakerConfig{Threshold: 1})})
	c.Breaker.RecordFailure(c.Clock.Now())
	err := c.Do(t.Context(), "p", "op", func(ctx context.Context) (*http.Request, error) { return nil, nil }, nil, nil)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err = %v, want ErrCircuitOpen", err)
	}
}
