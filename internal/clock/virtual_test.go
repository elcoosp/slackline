package clock

import (
	"testing"
	"time"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestVirtualNowAndAdvance(t *testing.T) {
	c := NewVirtual(epoch)
	if got := c.Now(); !got.Equal(epoch) {
		t.Fatalf("Now() = %v, want %v", got, epoch)
	}
	c.Advance(150 * time.Millisecond)
	if got := c.Now(); !got.Equal(epoch.Add(150 * time.Millisecond)) {
		t.Fatalf("Now() = %v, want +150ms", got)
	}
	c.Advance(-time.Second)
	if got := c.Now(); !got.Equal(epoch.Add(150 * time.Millisecond)) {
		t.Fatalf("negative Advance moved time backwards: %v", got)
	}
}

func TestVirtualAfterFiresAtDeadlineInOrder(t *testing.T) {
	c := NewVirtual(epoch)
	chA := c.After(100 * time.Millisecond)
	chB := c.After(50 * time.Millisecond)
	chC := c.After(50 * time.Millisecond)

	c.Advance(50 * time.Millisecond)
	if got := <-chB; !got.Equal(epoch.Add(50 * time.Millisecond)) {
		t.Fatalf("B fired at %v", got)
	}
	if got := <-chC; !got.Equal(epoch.Add(50 * time.Millisecond)) {
		t.Fatalf("C fired at %v", got)
	}
	select {
	case <-chA:
		t.Fatal("A fired early")
	default:
	}

	c.Advance(60 * time.Millisecond)
	if got := <-chA; !got.Equal(epoch.Add(100 * time.Millisecond)) {
		t.Fatalf("A fired at %v, want deadline", got)
	}
	if got := c.Now(); !got.Equal(epoch.Add(110 * time.Millisecond)) {
		t.Fatalf("Now() after step = %v, want +110ms", got)
	}
}

func TestVirtualSingleAdvanceFiresAllDue(t *testing.T) {
	c := NewVirtual(epoch)
	ch1 := c.After(time.Second)
	ch2 := c.After(2 * time.Second)
	c.Advance(10 * time.Second)
	for i, ch := range []<-chan time.Time{ch1, ch2} {
		select {
		case got := <-ch:
			want := epoch.Add(time.Duration(i+1) * time.Second)
			if !got.Equal(want) {
				t.Fatalf("timer %d fired at %v, want %v", i, got, want)
			}
		default:
			t.Fatalf("timer %d did not fire", i)
		}
	}
	if got := c.Now(); !got.Equal(epoch.Add(10 * time.Second)) {
		t.Fatalf("Now() = %v, want +10s", got)
	}
}

func TestVirtualTimerStopAndReset(t *testing.T) {
	c := NewVirtual(epoch)
	tm := c.NewTimer(time.Second)
	if !tm.Stop() {
		t.Fatal("Stop of active timer returned false")
	}
	c.Advance(5 * time.Second)
	select {
	case <-tm.C():
		t.Fatal("stopped timer fired")
	default:
	}
	tm.Reset(2 * time.Second)
	c.Advance(1999 * time.Millisecond)
	select {
	case <-tm.C():
		t.Fatal("reset timer fired early")
	default:
	}
	c.Advance(time.Millisecond)
	select {
	case got := <-tm.C():
		if !got.Equal(epoch.Add(7 * time.Second)) {
			t.Fatalf("reset timer fired at %v", got)
		}
	default:
		t.Fatal("reset timer did not fire")
	}
}

func TestVirtualSleepAdvances(t *testing.T) {
	c := NewVirtual(epoch)
	c.Sleep(250 * time.Millisecond)
	if got := c.Now(); !got.Equal(epoch.Add(250 * time.Millisecond)) {
		t.Fatalf("Now() = %v", got)
	}
}

func TestRealQueriesWallClock(t *testing.T) {
	r := NewReal()
	before := r.Now()
	r.Sleep(time.Millisecond)
	if !r.Now().After(before) {
		t.Fatal("real clock did not advance")
	}
}
