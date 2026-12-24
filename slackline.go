package slackline

import (
	"io"
	"net/http"
	"time"

	"github.com/elcoosp/slackline/internal/clock"
	"github.com/elcoosp/slackline/internal/dispatcher"
	"github.com/elcoosp/slackline/internal/estimate"
	"github.com/elcoosp/slackline/internal/explain"
	"github.com/elcoosp/slackline/internal/gateway"
	"github.com/elcoosp/slackline/internal/journal"
	"github.com/elcoosp/slackline/internal/policy"
	"github.com/elcoosp/slackline/internal/provider"
	"github.com/elcoosp/slackline/internal/recovery"
	"github.com/elcoosp/slackline/internal/scheduler"
	"github.com/elcoosp/slackline/internal/types"
)

// Core scheduling types.
type (
	// Task is a unit of work with an end-to-end deadline.
	Task = types.Task
	// Call is one provider call within a task.
	Call = types.Call
	// Mode is the execution mode chosen for a call.
	Mode = types.Mode
	// Decision is the policy output for one call.
	Decision = types.Decision
	// Estimates holds the latency quantiles and health flag used by a policy.
	Estimates = types.Estimates
	// Policy decides how a call should be routed.
	Policy = types.Policy
)

// Execution modes.
const (
	// Realtime runs the call immediately.
	Realtime = types.Realtime
	// Batch defers the call to cheap batch processing.
	Batch = types.Batch
	// Reject refuses the call because no mode can meet the deadline.
	Reject = types.Reject
)

// Clock is the time source injected into every simulated component.
type Clock = clock.Clock

// Timer is a single-shot timer driven by a Clock.
type Timer = clock.Timer

// NewVirtualClock returns a deterministic clock frozen at t. Call Advance to
// move time forward and fire due timers.
func NewVirtualClock(t time.Time) *clock.Virtual { return clock.NewVirtual(t) }

// NewRealClock returns an adapter over the wall clock.
func NewRealClock() *clock.Real { return clock.NewReal() }

// NewPolicy returns the default scheduling policy. Options are applied in
// order; policy.WithMargin overrides the default 10ms safety margin.
func NewPolicy(opts ...policy.Option) Policy { return policy.New(opts...) }

// Provider configuration and results.
type (
	// Config configures a simulated provider.
	Config = provider.Config
	// ProviderConfig is an explicit alias for Config.
	ProviderConfig = provider.Config
	// PricePoint is one point of a provider's price CDF.
	PricePoint = provider.PricePoint
	// LatencyPoint is one point of a provider's latency CDF.
	LatencyPoint = provider.LatencyPoint
	// Provider is implemented by realtime and batch providers.
	Provider = provider.Provider
	// CallResult describes one completed provider call.
	CallResult = provider.CallResult
	// SimulatedProvider is a deterministic simulated provider.
	SimulatedProvider = provider.Simulated
)

// NewSimulatedProvider validates cfg and returns a deterministic provider
// driven by clk.
func NewSimulatedProvider(cfg Config, clk Clock) (*SimulatedProvider, error) {
	return provider.NewSimulated(cfg, clk)
}

// Estimation types.
type (
	// EstimatorConfig configures a latency Estimator.
	EstimatorConfig = estimate.Config
	// EstimatorKey identifies one latency series.
	EstimatorKey = estimate.Key
	// Estimator keeps sliding-window latency sketches per provider and class.
	Estimator = estimate.Estimator
)

// NewEstimator returns an Estimator with defaults applied.
func NewEstimator(cfg EstimatorConfig) *Estimator { return estimate.New(cfg) }

// Dispatcher types.
type (
	// DispatcherConfig configures a Dispatcher.
	DispatcherConfig = dispatcher.Config
	// Event is a dispatcher lifecycle notification.
	Event = dispatcher.Event
	// Outcome describes what happened to one submitted call.
	Outcome = dispatcher.Outcome
	// Dispatcher routes policy decisions to providers.
	Dispatcher = dispatcher.Dispatcher
)

// NewDispatcher validates cfg and providers and returns a Dispatcher.
func NewDispatcher(cfg DispatcherConfig, clk Clock, realtime, batch Provider) (*Dispatcher, error) {
	return dispatcher.New(cfg, clk, realtime, batch)
}

// Scheduler types.
type (
	// SchedulerConfig configures a Scheduler.
	SchedulerConfig = scheduler.Config
	// Scheduler decides from measured estimates and dispatches the result.
	Scheduler = scheduler.Scheduler
)

// NewScheduler validates cfg and returns a Scheduler.
func NewScheduler(cfg SchedulerConfig) (*Scheduler, error) { return scheduler.New(cfg) }

// Journal types.
type (
	// Record is one journal entry.
	Record = journal.Record
	// RecordType identifies the kind of journal record.
	RecordType = journal.RecordType
	// JournalOptions configures a Journal.
	JournalOptions = journal.Options
	// Journal is an append-only framed write-ahead log.
	Journal = journal.Journal
)

// Journal record types.
const (
	RecordIntent    = journal.TypeIntent
	RecordResult    = journal.TypeResult
	RecordAdmission = journal.TypeAdmission
	RecordDefer     = journal.TypeDefer
	RecordRescue    = journal.TypeRescue
	RecordReject    = journal.TypeReject
)

// OpenJournal opens or creates the journal at path and starts its group
// commit loop.
func OpenJournal(path string, opts JournalOptions) (*Journal, error) {
	return journal.Open(path, opts)
}

// Recovery types.
type (
	// Recovery reads and reconciles one journal file.
	Recovery = recovery.Recovery
	// RecoveryReport is the outcome of reconciling a journal.
	RecoveryReport = recovery.Report
	// Delivered is the single result chosen for an idempotency key.
	Delivered = recovery.Delivered
)

// NewRecovery returns a Recovery bound to the journal at path. Call Load before
// Reconcile, or use Recovers for the common load-and-reconcile flow.
func NewRecovery(path string) *Recovery { return recovery.New(path) }

// Recovers loads the journal at path and reconciles it into a report keyed by
// idempotency key.
func Recovers(path string) (*RecoveryReport, error) {
	r := recovery.New(path)
	if err := r.Load(); err != nil {
		return nil, err
	}
	return r.Reconcile()
}

// ExplainTask writes a deterministic human-readable explanation of every
// journal record belonging to task (task id, client id or idempotency key).
func ExplainTask(path, task string, w io.Writer) error { return explain.Task(path, task, w) }

// Gateway types.
type (
	// GatewayConfig configures a Gateway.
	GatewayConfig = gateway.Config
	// DecisionExplain is the decision part of every gateway response.
	DecisionExplain = gateway.DecisionExplain
	// Gateway serves the /decide and /dispatch HTTP endpoints.
	Gateway = gateway.Gateway
)

// NewGateway validates cfg and returns a Gateway.
func NewGateway(cfg GatewayConfig) (*Gateway, error) { return gateway.New(cfg) }

// Server returns an http.Server wired to the gateway's handler and configured
// timeouts. The caller sets Addr and calls ListenAndServe.
func Server(g *Gateway) *http.Server { return g.Server() }
