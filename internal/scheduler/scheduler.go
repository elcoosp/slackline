// Package scheduler wires the pure policy to real estimates (sliding-window
// quantile sketches) and routes the resulting decision through the dispatcher.
package scheduler

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/dispatcher"
	"github.com/elcoosp/slackline/internal/estimate"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/types"
)

// Config configures a Scheduler.
type Config struct {
	Policy     types.Policy
	Clock      clock.Clock
	Realtime   provider.Provider
	Batch      provider.Provider
	Dispatcher *dispatcher.Dispatcher
	Estimator  *estimate.Estimator
	Quantile   float64
	Class      func(types.Call) string
	Healthy    func() bool
}

// Scheduler makes policy decisions from measured quantiles and dispatches them.
type Scheduler struct {
	cfg Config

	mu        sync.Mutex
	queuedCls map[string][]string
}

// New validates cfg.
func New(cfg Config) (*Scheduler, error) {
	switch {
	case cfg.Policy == nil:
		return nil, errors.New("scheduler: nil policy")
	case cfg.Clock == nil:
		return nil, errors.New("scheduler: nil clock")
	case cfg.Realtime == nil || cfg.Batch == nil:
		return nil, errors.New("scheduler: missing provider")
	case cfg.Dispatcher == nil:
		return nil, errors.New("scheduler: nil dispatcher")
	case cfg.Estimator == nil:
		return nil, errors.New("scheduler: nil estimator")
	}
	if !(cfg.Quantile > 0 && cfg.Quantile <= 1) {
		cfg.Quantile = 0.9
	}
	if cfg.Class == nil {
		cfg.Class = func(types.Call) string { return "default" }
	}
	if cfg.Healthy == nil {
		cfg.Healthy = func() bool { return true }
	}
	return &Scheduler{cfg: cfg, queuedCls: make(map[string][]string)}, nil
}

// ClassOf returns the size class of a call.
func (s *Scheduler) ClassOf(c types.Call) string { return s.cfg.Class(c) }

// Estimates builds policy estimates from the estimator, falling back to its
// conservative priors while a series is cold.
func (s *Scheduler) Estimates(now time.Time, c types.Call) types.Estimates {
	class := s.cfg.Class(c)
	rq, _ := s.cfg.Estimator.Estimate(now, s.cfg.Realtime.Name(), class, s.cfg.Quantile)
	bq, _ := s.cfg.Estimator.Estimate(now, s.cfg.Batch.Name(), class, s.cfg.Quantile)
	return types.Estimates{RealtimeQ: rq, BatchQ: bq, Healthy: s.cfg.Healthy()}
}

// Decide runs the policy with current estimates.
func (s *Scheduler) Decide(now time.Time, t types.Task, c types.Call) types.Decision {
	return s.cfg.Policy.Decide(now, t, c, s.Estimates(now, c))
}

// Route decides and dispatches, feeding observed latencies back into the
// estimator.
func (s *Scheduler) Route(ctx context.Context, t types.Task, c types.Call) (types.Decision, []dispatcher.Outcome, error) {
	dec := s.Decide(s.cfg.Clock.Now(), t, c)
	class := s.cfg.Class(c)
	s.rememberClass(c.IdempotencyKey, class)
	outs, err := s.cfg.Dispatcher.Submit(ctx, c, t.Deadline, dec)
	if len(outs) == 0 {
		s.forgetClass(c.IdempotencyKey)
	}
	for _, o := range outs {
		outcomeClass := s.classOf(o.IdempotencyKey, class)
		if !o.Queued {
			s.forgetClass(o.IdempotencyKey)
		}
		if o.Result.Latency > 0 && o.Result.ProviderID != "" {
			s.cfg.Estimator.Observe(o.Result.FinishedAt, o.Result.ProviderID, outcomeClass, o.Result.Latency)
		}
	}
	return dec, outs, err
}

func (s *Scheduler) rememberClass(key, class string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queuedCls[key] = append(s.queuedCls[key], class)
}

func (s *Scheduler) classOf(key, fallback string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	classes := s.queuedCls[key]
	if len(classes) == 0 {
		return fallback
	}
	return classes[0]
}

func (s *Scheduler) forgetClass(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	classes := s.queuedCls[key]
	if len(classes) <= 1 {
		delete(s.queuedCls, key)
		return
	}
	s.queuedCls[key] = classes[1:]
}
