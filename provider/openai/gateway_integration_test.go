package openai

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/gateway"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// TestGatewayStreamsOpenAIDeltasEndToEnd wires the real adapter into the
// gateway and checks that /decide?stream=1 forwards provider deltas as SSE
// events and ends with the usage-based cost.
func TestGatewayStreamsOpenAIDeltasEndToEnd(t *testing.T) {
	stream := readFixture(t, "stream.txt")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(stream)
	}))
	defer srv.Close()

	adapter := newAdapter(t, srv.URL, nil)
	gw, err := gateway.New(gateway.Config{
		Policy:    policy.New(),
		Providers: map[types.Mode]provider.Provider{types.Realtime: adapter},
		Clock:     clock.NewReal(),
		Estimates: types.Estimates{RealtimeQ: 50 * time.Millisecond, BatchQ: 500 * time.Millisecond, Healthy: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	body := `{"task":{"ID":"t1","Deadline":"` + now.Add(10*time.Second).Format(time.RFC3339) + `","ExpectedSteps":1},"call":{"TaskID":"t1","Step":1,"IdempotencyKey":"k-stream","Prompt":"hi"}}`
	req := httptest.NewRequest(http.MethodPost, "/decide?stream=1", strings.NewReader(body))
	rec := httptest.NewRecorder()
	gw.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	out := rec.Body.String()
	for _, want := range []string{"event: decision", "event: delta", `"Hel"`, `"lo"`, "event: result"} {
		if !strings.Contains(out, want) {
			t.Fatalf("SSE output missing %q:\n%s", want, out)
		}
	}
	wantCost := prices().Cost(10, 5)
	resLine := out[strings.LastIndex(out, "event: result"):]
	var payload struct {
		Cost float64 `json:"cost"`
	}
	dataIdx := strings.Index(resLine, "data: ")
	if dataIdx < 0 {
		t.Fatalf("no data line in result event:\n%s", resLine)
	}
	dataLine := resLine[dataIdx+len("data: "):]
	if nl := strings.IndexByte(dataLine, '\n'); nl >= 0 {
		dataLine = dataLine[:nl]
	}
	if err := json.Unmarshal([]byte(dataLine), &payload); err != nil {
		t.Fatalf("result payload: %v (%q)", err, dataLine)
	}
	if payload.Cost != wantCost {
		t.Fatalf("cost = %v, want %v", payload.Cost, wantCost)
	}
}
