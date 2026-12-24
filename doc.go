// Package slackline exposes the stable public API for the slackline
// realtime-vs-batch LLM scheduler.
//
// The implementation lives under internal/ and is not importable by other
// modules. The root package re-exports the supported types as aliases and
// wraps construction in thin, documented helpers so library users can build
// deterministic simulations and live gateways without depending on internal
// package paths.
//
// The entry points are:
//
//   - clocks: NewVirtualClock, NewRealClock, Clock
//   - policy: NewPolicy, Policy, Task, Call, Mode, Decision, Estimates
//   - simulation: NewSimulatedProvider, NewEstimator, NewDispatcher, NewScheduler
//   - durability: OpenJournal, Record, Recovers, ExplainTask
//   - serving: NewGateway, Server
//
// See docs/library.md for a quickstart and an API tour.
package slackline
