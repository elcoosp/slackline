package clock

import "time"

// Real is the adapter over the wall clock used by the live serving path.
// It is the only file in the repository allowed to call time.Now, time.Sleep,
// time.After or time.NewTimer.
type Real struct{}

// NewReal returns a wall-clock adapter.
func NewReal() *Real { return &Real{} }

// Now returns the current wall-clock time.
func (r *Real) Now() time.Time { return time.Now() }

// After waits for d against the wall clock.
func (r *Real) After(d time.Duration) <-chan time.Time { return time.After(d) }

// NewTimer creates a wall-clock timer.
func (r *Real) NewTimer(d time.Duration) Timer { return realTimer{t: time.NewTimer(d)} }

// Sleep pauses the calling goroutine for d.
func (r *Real) Sleep(d time.Duration) { time.Sleep(d) }

type realTimer struct{ t *time.Timer }

func (t realTimer) C() <-chan time.Time        { return t.t.C }
func (t realTimer) Stop() bool                 { return t.t.Stop() }
func (t realTimer) Reset(d time.Duration) bool { return t.t.Reset(d) }
