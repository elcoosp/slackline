package gateway

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
)

// FuzzDecideRequest throws arbitrary request bodies at the decide handler and
// checks that the response is always one of the defined statuses with a bounded
// body.
func FuzzDecideRequest(f *testing.F) {
	f.Add([]byte(`{"task":{"ID":"t","Deadline":"2026-01-01T00:00:02Z","ExpectedSteps":3},"call":{"TaskID":"t","Step":1,"IdempotencyKey":"k","Deferrable":true}}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`null`))
	f.Add([]byte(`{"task":`))
	f.Add(bytes.Repeat([]byte("a"), 2048))
	f.Fuzz(func(t *testing.T, body []byte) {
		g, _, _ := newTestGateway(t, func(c *Config) { c.MaxBodyBytes = 512 })
		req := httptest.NewRequest(http.MethodPost, "/decide", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		g.Handler().ServeHTTP(rec, req)
		switch rec.Code {
		case http.StatusOK, http.StatusBadRequest, http.StatusRequestEntityTooLarge,
			http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusMethodNotAllowed:
		default:
			t.Fatalf("unexpected status %d", rec.Code)
		}
		if rec.Body.Len() > 4096 {
			t.Fatalf("response body grew to %d bytes", rec.Body.Len())
		}
	})
}
