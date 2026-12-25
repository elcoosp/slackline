package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func writeConfig(t *testing.T, path, name string) {
	t.Helper()
	body := strings.Replace(validJSON, `"name": "rt"`, `"name": "`+name+`"`, 1)
	tmp, err := os.CreateTemp(filepath.Dir(path), "config-*.tmp")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tmp.WriteString(body); err != nil {
		t.Fatal(err)
	}
	if err := tmp.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		t.Fatal(err)
	}
}

func TestManagerReloadAndRollback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	writeConfig(t, path, "v1")
	clk := clock.NewVirtual(epoch)
	var changes []string
	var errs []error
	m, err := NewManager(ManagerConfig{
		Path:     path,
		Clock:    clk,
		OnChange: func(c Config) { changes = append(changes, c.Providers.Realtime.Name) },
		OnError:  func(err error) { errs = append(errs, err) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := m.Current().Providers.Realtime.Name; got != "v1" {
		t.Fatalf("initial name = %q, want v1", got)
	}
	if len(changes) != 0 {
		t.Fatalf("initial load triggered OnChange: %v", changes)
	}

	// Unchanged file is a no-op.
	changed, err := m.Reload()
	if err != nil || changed {
		t.Fatalf("unchanged Reload = %v, %v", changed, err)
	}

	writeConfig(t, path, "v2")
	changed, err = m.Reload()
	if err != nil || !changed {
		t.Fatalf("changed Reload = %v, %v", changed, err)
	}
	if got := m.Current().Providers.Realtime.Name; got != "v2" {
		t.Fatalf("after reload name = %q, want v2", got)
	}
	if len(changes) != 1 || changes[0] != "v2" {
		t.Fatalf("OnChange changes = %v", changes)
	}

	// Invalid update keeps the previous config active.
	if err := os.WriteFile(path, []byte(`{"providers":{"realtime":{"prices":[]}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	changed, err = m.Reload()
	if changed || !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid Reload = %v, %v", changed, err)
	}
	if len(errs) != 1 || !errors.Is(errs[0], ErrInvalid) {
		t.Fatalf("OnError errs = %v", errs)
	}
	if got := m.Current().Providers.Realtime.Name; got != "v2" {
		t.Fatalf("after failed reload name = %q, want v2", got)
	}
	if len(changes) != 1 {
		t.Fatalf("failed reload triggered OnChange: %v", changes)
	}

	// Unknown field is rejected without disturbing the active config.
	if err := os.WriteFile(path, []byte(`{
	  "providers": {
	    "realtime": {"name":"v3","prices":[{"fraction":1,"price":0.05}],"latencies":[{"fraction":1,"duration_ms":10}]},
	    "batch": {"prices":[{"fraction":1,"price":0.01}],"latencies":[{"fraction":1,"duration_ms":20}]}
	  }, "bogus": 1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if changed, err = m.Reload(); changed || err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("unknown field Reload = %v, %v", changed, err)
	}
	if got := m.Current().Providers.Realtime.Name; got != "v2" {
		t.Fatalf("after unknown field name = %q, want v2", got)
	}

	// Removing the file is also a reload error, not a crash.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if changed, err = m.Reload(); changed || err == nil {
		t.Fatalf("missing file Reload = %v, %v", changed, err)
	}
	if got := m.Current().Providers.Realtime.Name; got != "v2" {
		t.Fatalf("after missing file name = %q, want v2", got)
	}
}

func TestManagerPollingHotReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	writeConfig(t, path, "v1")
	clk := clock.NewVirtual(epoch)
	changes := make(chan string, 4)
	m, err := NewManager(ManagerConfig{
		Path:     path,
		Clock:    clk,
		Interval: 10 * time.Second,
		OnChange: func(c Config) { changes <- c.Providers.Realtime.Name },
	})
	if err != nil {
		t.Fatal(err)
	}
	if m.Interval() != 10*time.Second {
		t.Fatalf("interval = %v", m.Interval())
	}
	m.Start()
	m.Start() // idempotent

	// Let the polling goroutine arm its first timer on the virtual clock.
	waitForTimer(t)

	writeConfig(t, path, "v2")
	clk.Advance(10 * time.Second)
	if got := waitChange(t, changes); got != "v2" {
		t.Fatalf("polled change = %q, want v2", got)
	}
	if got := m.Current().Providers.Realtime.Name; got != "v2" {
		t.Fatalf("current after poll = %q, want v2", got)
	}

	// Next poll with an invalid file reports an error and keeps v2.
	if err := os.WriteFile(path, []byte(`{"providers":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	clk.Advance(10 * time.Second)
	// A second valid update is picked up on a later poll.
	waitForTimer(t)
	writeConfig(t, path, "v3")
	clk.Advance(10 * time.Second)
	if got := waitChange(t, changes); got != "v3" {
		t.Fatalf("polled change = %q, want v3", got)
	}

	m.Stop()
	m.Stop() // idempotent
	waitForTimer(t)
	writeConfig(t, path, "v4")
	clk.Advance(10 * time.Second)
	select {
	case got := <-changes:
		t.Fatalf("change after Stop = %q", got)
	case <-time.After(50 * time.Millisecond):
	}
	if got := m.Current().Providers.Realtime.Name; got != "v3" {
		t.Fatalf("current after Stop = %q, want v3", got)
	}
}

// waitForTimer yields briefly so the polling goroutine has registered its
// virtual-clock timer before the test advances the clock.
func waitForTimer(t *testing.T) {
	t.Helper()
	time.Sleep(10 * time.Millisecond)
}

func waitChange(t *testing.T, changes <-chan string) string {
	t.Helper()
	select {
	case got := <-changes:
		return got
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnChange")
		return ""
	}
}

func TestManagerConfigErrors(t *testing.T) {
	if _, err := NewManager(ManagerConfig{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty path err = %v", err)
	}
	dir := t.TempDir()
	if _, err := NewManager(ManagerConfig{Path: filepath.Join(dir, "missing.json")}); err == nil {
		t.Fatal("missing file accepted")
	}
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte(`{"providers":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewManager(ManagerConfig{Path: bad}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad config err = %v", err)
	}
	m, err := NewManager(ManagerConfig{Path: writeValid(t, dir)})
	if err != nil {
		t.Fatal(err)
	}
	if m.Interval() != DefaultPollInterval {
		t.Fatalf("default interval = %v", m.Interval())
	}
	// Stop without Start is a no-op.
	m.Stop()
}

func writeValid(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "valid.json")
	if err := os.WriteFile(path, []byte(validJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestManagerConcurrentReloadAndCurrent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	writeConfig(t, path, "v1")
	var mu sync.Mutex
	changes := 0
	m, err := NewManager(ManagerConfig{
		Path:     path,
		Clock:    clock.NewVirtual(epoch),
		OnChange: func(Config) { mu.Lock(); changes++; mu.Unlock() },
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				if _, err := m.Reload(); err != nil {
					t.Errorf("Reload: %v", err)
				}
				if m.Current() == nil {
					t.Error("Current returned nil")
				}
				writeConfig(t, path, "v"+string(rune('a'+i)))
			}
		}(i)
	}
	wg.Wait()
}
