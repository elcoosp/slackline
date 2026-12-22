package clock

import "time"

// MakeClock creates a deterministic clock set to the given time.
// The clock can be advanced in controlled steps for deterministic replay.
func MakeClock(t time.Time) Clock {
	return Clock{now: t}
}

// Clock is a deterministic clock that can be advanced in controlled steps.
// It wraps time.Time and provides deterministic "now" for testing/simulation.
type Clock struct {
	now time.Time
}

// Now returns the current time as seen by the clock.
func (c Clock) Now() time.Time {
	return c.now
}

// Advance advances the clock by the given duration.
func (c *Clock) Advance(d time.Duration) {
	c.now = c.now.Add(d)
}

// Caller is an interface for the virtual clock, used by providers and schedulers.
// It provides a Now() method for getting the current time in a deterministic simulation.
type Caller interface {
	Now() time.Time
	Advance(d time.Duration)
}
