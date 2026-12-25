package config

import (
	"bytes"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
)

// ManagerConfig configures a Manager.
type ManagerConfig struct {
	// Path is the JSON configuration file to load and watch.
	Path string
	// Clock drives the polling timer. Defaults to clock.NewReal().
	Clock clock.Clock
	// Interval is the polling period. Defaults to DefaultPollInterval.
	Interval time.Duration
	// OnChange is called with each newly loaded configuration after an atomic
	// swap. It runs on the polling goroutine and must not mutate the config.
	OnChange func(Config)
	// OnError receives reload failures. The previous configuration stays
	// active. When nil, failures are only returned from Reload.
	OnError func(error)
}

// Manager holds the current configuration and reloads it by polling Path on
// the injected clock. Readers call Current, which performs an atomic load, so
// no lock is taken on the hot path.
type Manager struct {
	path     string
	clk      clock.Clock
	interval time.Duration
	onChange func(Config)
	onError  func(error)

	current atomic.Pointer[Config]

	mu  sync.Mutex
	raw []byte

	started   atomic.Bool
	startOnce sync.Once
	stopOnce  sync.Once
	stop      chan struct{}
	done      chan struct{}
}

// NewManager loads the configuration once and returns a Manager. It does not
// start polling until Start is called.
func NewManager(cfg ManagerConfig) (*Manager, error) {
	if cfg.Path == "" {
		return nil, fmt.Errorf("%w: manager path is empty", ErrInvalid)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = clock.NewReal()
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultPollInterval
	}
	b, err := os.ReadFile(cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", cfg.Path, err)
	}
	parsed, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", cfg.Path, err)
	}
	m := &Manager{
		path:     cfg.Path,
		clk:      clk,
		interval: interval,
		onChange: cfg.OnChange,
		onError:  cfg.OnError,
		raw:      b,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	m.current.Store(parsed)
	return m, nil
}

// Current returns the active configuration. Callers must treat it as
// immutable.
func (m *Manager) Current() *Config {
	return m.current.Load()
}

// Interval returns the effective polling period.
func (m *Manager) Interval() time.Duration { return m.interval }

// Start begins polling Path on the configured clock. Start is idempotent.
func (m *Manager) Start() {
	m.startOnce.Do(func() {
		m.started.Store(true)
		go m.loop()
	})
}

// Stop halts polling and waits for the polling goroutine to exit. Stop is
// idempotent and safe to call without Start.
func (m *Manager) Stop() {
	m.stopOnce.Do(func() { close(m.stop) })
	if m.started.Load() {
		<-m.done
	}
}

func (m *Manager) loop() {
	defer close(m.done)
	for {
		timer := m.clk.NewTimer(m.interval)
		select {
		case <-timer.C():
			_, _ = m.Reload()
		case <-m.stop:
			timer.Stop()
			return
		}
	}
}

// Reload reads Path and swaps the configuration when the file content changed.
// It returns true when a new configuration was installed. Parse or validation
// failures keep the previous configuration active and are reported through
// OnError before being returned.
func (m *Manager) Reload() (bool, error) {
	m.mu.Lock()
	b, err := os.ReadFile(m.path)
	if err != nil {
		m.mu.Unlock()
		err = fmt.Errorf("config: read %s: %w", m.path, err)
		m.reportError(err)
		return false, err
	}
	if bytes.Equal(b, m.raw) {
		m.mu.Unlock()
		return false, nil
	}
	parsed, err := Parse(b)
	if err != nil {
		m.mu.Unlock()
		err = fmt.Errorf("config: %s: %w", m.path, err)
		m.reportError(err)
		return false, err
	}
	m.raw = b
	m.current.Store(parsed)
	m.mu.Unlock()
	if m.onChange != nil {
		m.onChange(*parsed)
	}
	return true, nil
}

func (m *Manager) reportError(err error) {
	if m.onError != nil {
		m.onError(err)
	}
}
