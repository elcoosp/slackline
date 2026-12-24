// Package clock provides the time abstraction used by every simulated
// component. Virtual time is driven by an event queue; the real adapter is the
// only file allowed to call the time package's wall-clock functions.
package clock

import "time"

// Clock is the time source injected everywhere. All simulation code must use
// Now/After/NewTimer/Sleep instead of the time package directly.
type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
	NewTimer(d time.Duration) Timer
	Sleep(d time.Duration)
}

// Timer is a single-shot timer driven by a Clock.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
	Reset(d time.Duration) bool
}
