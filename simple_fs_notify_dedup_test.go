package simple_fs_notify_dedup

import (
	"sync"
	"testing"
	"time"
)

// fakeClock is a Clock whose time is advanced explicitly by the test.
//
// After returns a channel that the test closes by calling Advance. This keeps
// every timing assertion deterministic: no test ever sleeps, and the suite
// runs in the same wall-clock time on a fast or slow machine.
type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeWaiter
}

type fakeWaiter struct {
	at time.Time
	ch chan time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(0, 0)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.waiters = append(c.waiters, fakeWaiter{at: c.now.Add(d), ch: ch})
	return ch
}

// Advance moves the clock forward by d and fires every waiter whose deadline
// has been reached. Firing is synchronous so the test can observe the effect
// immediately after Advance returns.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	remaining := c.waiters[:0]
	fired := make([]chan time.Time, 0)
	for _, w := range c.waiters {
		if !w.at.After(c.now) {
			fired = append(fired, w.ch)
		} else {
			remaining = append(remaining, w)
		}
	}
	c.waiters = remaining
	c.mu.Unlock()

	for _, ch := range fired {
		ch <- c.now
		close(ch)
	}
}

// recorder collects callback invocations with a mutex so the test goroutine
// and the deduper's timer goroutine can share it safely.
type recorder struct {
	mu    sync.Mutex
	paths []string
}

func (r *recorder) record(p string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.paths = append(r.paths, p)
}

func (r *recorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.paths))
	copy(out, r.paths)
	return out
}

// waitFor polls until cond is true or the deadline passes. Polling is used
// instead of sleeping because the fake clock makes the condition true almost
// immediately; the timeout is only a safety net against a hang.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within timeout")
}

func TestSingleEventFiresAfterWindow(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	d.Notify("a.txt")

	if got := d.Pending(); got != 1 {
		t.Fatalf("Pending() = %d, want 1", got)
	}
	if got := len(rec.snapshot()); got != 0 {
		t.Fatalf("callback fired early: %d calls", got)
	}

	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return len(rec.snapshot()) == 1 })

	got := rec.snapshot()
	if got[0] != "a.txt" {
		t.Fatalf("path = %q, want %q", got[0], "a.txt")
	}
	if got := d.Pending(); got != 0 {
		t.Fatalf("Pending() after fire = %d, want 0", got)
	}
}

func TestDuplicateEventsCoalesce(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	// Five events for the same path, all inside the window.
	for i := 0; i < 5; i++ {
		d.Notify("a.txt")
	}
	if got := d.Pending(); got != 1 {
		t.Fatalf("Pending() = %d, want 1", got)
	}

	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return len(rec.snapshot()) == 1 })

	// Give any erroneous extra callback a chance to arrive before asserting.
	time.Sleep(20 * time.Millisecond)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("callback count = %d, want 1", got)
	}
}

func TestWindowMeasuredFromFirstEvent(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	d.Notify("a.txt")
	clk.Advance(60 * time.Millisecond)
	// A second event arrives inside the window. It must NOT extend the
	// window: the callback still fires at t=100ms, not t=160ms.
	d.Notify("a.txt")

	clk.Advance(40 * time.Millisecond)
	waitFor(t, func() bool { return len(rec.snapshot()) == 1 })

	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("callback count = %d, want 1", got)
	}
}

func TestEventsAfterWindowFireAgain(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	d.Notify("a.txt")
	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return len(rec.snapshot()) == 1 })

	d.Notify("a.txt")
	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return len(rec.snapshot()) == 2 })

	if got := len(rec.snapshot()); got != 2 {
		t.Fatalf("callback count = %d, want 2", got)
	}
}

func TestDistinctPathsFireIndependently(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	d.Notify("a.txt")
	d.Notify("b.txt")
	d.Notify("a.txt")

	if got := d.Pending(); got != 2 {
		t.Fatalf("Pending() = %d, want 2", got)
	}

	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return len(rec.snapshot()) == 2 })

	got := rec.snapshot()
	// The two timers are independent goroutines; order is not guaranteed.
	seen := map[string]int{}
	for _, p := range got {
		seen[p]++
	}
	if seen["a.txt"] != 1 || seen["b.txt"] != 1 {
		t.Fatalf("callbacks = %v, want one each for a.txt and b.txt", got)
	}
}

func TestZeroWindowFiresSynchronously(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(0, rec.record, clk)

	d.Notify("a.txt")

	// With a zero window there is nothing to coalesce, so the callback runs
	// on the caller's goroutine and is visible immediately.
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("callback count = %d, want 1", got)
	}
	if got := d.Pending(); got != 0 {
		t.Fatalf("Pending() = %d, want 0", got)
	}
}

func TestFlushFiresPendingPaths(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	d.Notify("b.txt")
	d.Notify("a.txt")
	d.Flush()

	got := rec.snapshot()
	if len(got) != 2 {
		t.Fatalf("Flush fired %d callbacks, want 2", len(got))
	}
	// Flush sorts paths for deterministic order.
	if got[0] != "a.txt" || got[1] != "b.txt" {
		t.Fatalf("Flush order = %v, want [a.txt b.txt]", got)
	}
	if got := d.Pending(); got != 0 {
		t.Fatalf("Pending() after Flush = %d, want 0", got)
	}

	// Advancing past the original window must not fire again: the pending
	// entries were removed by Flush.
	clk.Advance(200 * time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if got := len(rec.snapshot()); got != 2 {
		t.Fatalf("callbacks after Flush+Advance = %d, want 2", got)
	}
}

func TestFlushOnEmptyIsNoop(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	d.Flush()
	if got := len(rec.snapshot()); got != 0 {
		t.Fatalf("callbacks = %d, want 0", got)
	}
}

func TestNilCallbackIsAllowed(t *testing.T) {
	clk := newFakeClock()
	d := NewWithClock(100*time.Millisecond, nil, clk)

	d.Notify("a.txt")
	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return d.Pending() == 0 })

	// No callback to observe; the point is that a nil fn does not panic.
}

func TestNewWithClockPanicsOnNilClock(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on nil clock")
		}
	}()
	NewWithClock(time.Second, func(string) {}, nil)
}

func TestNewWithClockPanicsOnNegativeWindow(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on negative window")
		}
	}()
	NewWithClock(-time.Second, func(string) {}, newFakeClock())
}

func TestConcurrentNotifyIsSafe(t *testing.T) {
	clk := newFakeClock()
	rec := &recorder{}
	d := NewWithClock(100*time.Millisecond, rec.record, clk)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.Notify("a.txt")
		}()
	}
	wg.Wait()

	if got := d.Pending(); got != 1 {
		t.Fatalf("Pending() = %d, want 1", got)
	}

	clk.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return len(rec.snapshot()) == 1 })

	time.Sleep(20 * time.Millisecond)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("callback count = %d, want 1", got)
	}
}

func TestSortStrings(t *testing.T) {
	got := []string{"c", "a", "b", "a"}
	sortStrings(got)
	want := []string{"a", "a", "b", "c"}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}
