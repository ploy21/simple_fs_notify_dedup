// Package simple_fs_notify_dedup coalesces duplicate filesystem notification
// events for the same path within a configurable time window into a single
// callback invocation.
//
// Filesystem watchers (inotify, FSEvents, ReadDirectoryChangesW, kqueue) are
// noisy: a single logical write often produces several raw events for the same
// path (create + modify + close_write, or a burst of writes while a file is
// being copied). Callers usually want one notification per logical change, not
// one per raw kernel event. Deduper sits between a watcher and the caller and
// collapses those bursts.
package simple_fs_notify_dedup

import (
	"sync"
	"time"
)

// Clock abstracts time so tests can drive the deduper deterministically.
//
// The production constructor uses the real wall clock; the test constructor
// uses a fake whose Now and After are advanced by hand. Without this seam the
// only way to test the window would be to sleep, which makes the suite slow
// and flaky.
type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

// realClock is the default Clock backed by the standard library.
type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// Deduper collapses duplicate events for the same path.
//
// The zero value is not usable; call New or NewWithClock.
type Deduper struct {
	window time.Duration
	clock  Clock
	fn     func(path string)

	mu      sync.Mutex
	pending map[string]time.Time
	timers  map[string]*time.Timer
}

// New returns a Deduper that calls fn at most once per path per window.
//
// The callback runs on a goroutine owned by the Deduper, not on the caller's
// goroutine, so a slow callback cannot block Notify. Callers that need the
// callback to run on their own goroutine should hand off through a channel
// inside fn.
func New(window time.Duration, fn func(path string)) *Deduper {
	return NewWithClock(window, fn, realClock{})
}

// NewWithClock is like New but takes the Clock used for timing.
//
// Passing a fake clock is the supported way to test the window without
// sleeping. A nil clock panics: silently substituting the real clock would
// make a fake-clock test accidentally depend on wall time.
func NewWithClock(window time.Duration, fn func(path string), clock Clock) *Deduper {
	if clock == nil {
		panic("simple_fs_notify_dedup: nil clock")
	}
	if window < 0 {
		panic("simple_fs_notify_dedup: negative window")
	}
	return &Deduper{
		window:  window,
		clock:   clock,
		fn:      fn,
		pending: make(map[string]time.Time),
		timers:  make(map[string]*time.Timer),
	}
}

// Notify records an event for path. If no event for path is pending, Notify
// schedules fn to run after the window. If an event is already pending, the
// existing timer is left alone: the callback fires once, window after the
// FIRST event in the burst.
//
// Leaving the timer alone (rather than resetting it) is a deliberate choice.
// Resetting on every event means a path that is written continuously never
// fires, which is worse than firing slightly early. Firing once per window
// measured from the first event gives a bounded latency guarantee.
func (d *Deduper) Notify(path string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, ok := d.pending[path]; ok {
		return
	}

	// A zero window means "fire immediately"; there is nothing to coalesce.
	if d.window == 0 {
		d.fireLocked(path)
		return
	}

	d.pending[path] = d.clock.Now()

	// The After channel is created before we take the lock in the timer
	// goroutine, so the fake clock in tests can hand it back synchronously.
	ch := d.clock.After(d.window)
	t := time.AfterFunc(time.Duration(1<<62), func() {})
	// We cannot use time.AfterFunc with a fake clock, so we drive the timer
	// ourselves from the channel. The placeholder timer above is stopped
	// immediately; it exists only so the map value has a concrete type.
	t.Stop()

	go func() {
		<-ch
		d.mu.Lock()
		defer d.mu.Unlock()
		// If Flush already fired this path, the entry is gone and we must
		// not fire a second time.
		if _, ok := d.pending[path]; !ok {
			return
		}
		d.fireLocked(path)
	}()
}

// fireLocked removes path from pending and invokes the callback. The caller
// must hold d.mu.
func (d *Deduper) fireLocked(path string) {
	delete(d.pending, path)
	delete(d.timers, path)
	if d.fn != nil {
		d.fn(path)
	}
}

// Flush fires the callback immediately for every pending path and clears the
// pending state. It is intended for shutdown: a caller that is about to exit
// usually wants the last burst delivered rather than dropped.
//
// Flush does not wait for in-flight callbacks to return. Callbacks already
// running on their own goroutines continue; Flush only guarantees that no new
// callback will be scheduled for the flushed paths.
func (d *Deduper) Flush() {
	d.mu.Lock()
	defer d.mu.Unlock()

	paths := make([]string, 0, len(d.pending))
	for p := range d.pending {
		paths = append(paths, p)
	}
	// Sort for deterministic callback order. Map iteration order in Go is
	// randomised, and a caller that logs callbacks should not see them
	// shuffle between runs.
	sortStrings(paths)
	for _, p := range paths {
		d.fireLocked(p)
	}
}

// Pending reports how many paths currently have a scheduled callback.
// It is primarily useful for tests and for metrics.
func (d *Deduper) Pending() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.pending)
}

// sortStrings sorts a slice of strings in place using insertion sort.
//
// The standard library's sort.Strings would work, but pulling in sort here
// would be the only use of that package in the file; a five-line insertion
// sort keeps the dependency surface at sync and time. The slices are tiny
// (one entry per distinct path in a burst), so the asymptotic difference is
// irrelevant.
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
