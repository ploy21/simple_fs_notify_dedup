# simple_fs_notify_dedup

Coalesces duplicate filesystem notification events for the same path within a
configurable time window into a single callback.

```go
package main

import (
	"fmt"
	"time"

	dedup "simple_fs_notify_dedup"
)

func main() {
	d := dedup.New(200*time.Millisecond, func(path string) {
		fmt.Println("changed:", path)
	})

	// A watcher typically emits several raw events for one logical write.
	d.Notify("report.txt")
	d.Notify("report.txt")
	d.Notify("report.txt")

	// Wait long enough for the window to elapse in a real program.
	time.Sleep(300 * time.Millisecond)

	// On shutdown, deliver anything still pending instead of dropping it.
	d.Flush()
}
```

## Why this exists

Kernel filesystem watchers report raw events, not logical changes. Writing a
file once commonly produces a create, several modifies, and a close_write; a
copy of a large file produces a continuous stream of modifies. A caller that
reacts to every raw event will rebuild its index, re-run its linter, or
re-upload the file many times for one user action.

`Deduper` sits between the watcher and the caller. The first `Notify` for a
path schedules the callback; subsequent `Notify` calls for the same path inside
the window are absorbed. The window is measured from the **first** event in a
burst, not the last. That is a deliberate trade-off: resetting the timer on
every event would mean a path written continuously never fires at all, which is
worse than firing slightly early. Measuring from the first event bounds the
latency of a notification to the window length.

## API

- `type Clock interface { Now() time.Time; After(d time.Duration) <-chan time.Time }`
- `func New(window time.Duration, fn func(path string)) *Deduper`
- `func NewWithClock(window time.Duration, fn func(path string), clock Clock) *Deduper`
- `func (d *Deduper) Notify(path string)`
- `func (d *Deduper) Flush()`
- `func (d *Deduper) Pending() int`

The zero value of `Deduper` is not usable; construct one with `New` or
`NewWithClock`.

## The awkward edge

`Notify` does not block on the callback. The callback runs on a goroutine owned
by the `Deduper`, so a slow callback cannot stall the watcher that is feeding
events in. If your callback needs to run on a specific goroutine, or you need
backpressure when the callback cannot keep up, hand off through a channel
inside the callback rather than doing the work inline.

`Flush` fires every pending path immediately and clears the pending set. It
does not wait for callbacks already running on their own goroutines. It exists
for shutdown: without it, events that arrived just before exit would be
silently dropped.

A zero window is legal and means "no coalescing": `Notify` calls the callback
synchronously on the caller's goroutine. A negative window panics, as does a
nil `Clock` passed to `NewWithClock`.

## Testing time-dependent behaviour

`NewWithClock` exists so tests can supply a fake clock. The package's own tests
use one and never sleep on the window, which keeps them deterministic on a slow
machine. If you are testing code that uses `Deduper`, do the same: pass a fake
`Clock` and advance it by hand.
