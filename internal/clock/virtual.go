package clock

import (
	"container/heap"
	"sync"
	"time"
)

// Virtual is a deterministic clock with an event queue. Advance fires every
// timer due within the step, in (deadline, creation order). Time never moves
// backwards: a negative Advance is a no-op.
type Virtual struct {
	mu     sync.Mutex
	now    time.Time
	seq    uint64
	events eventHeap
}

// NewVirtual creates a virtual clock frozen at t.
func NewVirtual(t time.Time) *Virtual {
	return &Virtual{now: t}
}

// Now returns the current virtual time.
func (v *Virtual) Now() time.Time {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.now
}

// Advance moves the clock forward by d, firing every timer that becomes due.
// Timers fire at their own deadline: during a callback, Now() returns that
// timer's deadline. After advancing, Now() returns start+max(0, d).
func (v *Virtual) Advance(d time.Duration) {
	if d < 0 {
		return
	}
	v.mu.Lock()
	target := v.now.Add(d)
	v.mu.Unlock()

	for {
		v.mu.Lock()
		if len(v.events) == 0 || v.events[0].at.After(target) {
			if target.After(v.now) {
				v.now = target
			}
			v.mu.Unlock()
			return
		}
		ev := heap.Pop(&v.events).(*event)
		if ev.at.After(v.now) {
			v.now = ev.at
		}
		v.mu.Unlock()
		ev.fire(v.now)
	}
}

// After returns a channel that receives the current time when d has elapsed.
func (v *Virtual) After(d time.Duration) <-chan time.Time {
	return v.NewTimer(d).C()
}

// NewTimer schedules a timer for d from now.
func (v *Virtual) NewTimer(d time.Duration) Timer {
	v.mu.Lock()
	defer v.mu.Unlock()
	t := &virtualTimer{clock: v, ch: make(chan time.Time, 1)}
	t.arm(d)
	return t
}

// Sleep advances virtual time by d. In a single-goroutine simulation there is
// nothing else to run while sleeping, so sleeping is advancing the clock.
func (v *Virtual) Sleep(d time.Duration) {
	v.Advance(d)
}

func (v *Virtual) schedule(at time.Time, ch chan time.Time) *event {
	v.seq++
	ev := &event{at: at, seq: v.seq, ch: ch}
	heap.Push(&v.events, ev)
	return ev
}

func (v *Virtual) cancel(ev *event) bool {
	if ev == nil || ev.fired || ev.stopped {
		return false
	}
	ev.stopped = true
	if ev.index >= 0 {
		heap.Remove(&v.events, ev.index)
	}
	return true
}

type virtualTimer struct {
	clock *Virtual
	ev    *event
	ch    chan time.Time
}

func (t *virtualTimer) C() <-chan time.Time {
	if t.ch == nil {
		t.ch = make(chan time.Time, 1)
	}
	return t.ch
}

// arm schedules the timer. The caller must hold t.clock.mu.
func (t *virtualTimer) arm(d time.Duration) {
	v := t.clock
	at := v.now.Add(d)
	if d <= 0 {
		at = v.now
	}
	t.ev = v.schedule(at, t.ch)
}

func (t *virtualTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	return t.clock.cancel(t.ev)
}

func (t *virtualTimer) Reset(d time.Duration) bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	wasActive := t.clock.cancel(t.ev)
	if t.ev != nil && t.ev.fired {
		// Drain a fired timer's buffered value before re-arming.
		select {
		case <-t.ch:
		default:
		}
	}
	t.arm(d)
	return wasActive
}

type event struct {
	at      time.Time
	seq     uint64
	ch      chan time.Time
	fired   bool
	stopped bool
	index   int
}

func (e *event) fire(now time.Time) {
	e.fired = true
	e.index = -1
	select {
	case e.ch <- now:
	default:
	}
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at.Equal(h[j].at) {
		return h[i].seq < h[j].seq
	}
	return h[i].at.Before(h[j].at)
}
func (h eventHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *eventHeap) Push(x any) {
	e := x.(*event)
	e.index = len(*h)
	*h = append(*h, e)
}
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.index = -1
	*h = old[:n-1]
	return e
}
