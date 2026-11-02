// Package runlimit bounds cooperative work by both an absolute UTC deadline
// and the elapsed time remaining when the context is created.
package runlimit

import (
	"context"
	"sync"
	"time"
)

// WithDeadline observes wall time in addition to Go's elapsed-time timer. This
// matters after a wall-clock jump or suspension on platforms whose monotonic
// clock does not include sleep. Expiration is observed on the next Err call or
// within 100 ms of the process being scheduled again. It cannot execute while
// the process/host is suspended, or interrupt work that ignores cancellation.
func WithDeadline(parent context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	return withClock(parent, deadline, time.Now, 100*time.Millisecond)
}

type deadlineContext struct {
	context.Context
	parent      context.Context
	cancelCause context.CancelCauseFunc
	deadline    time.Time
	now         func() time.Time
	done        chan struct{}
	mu          sync.Mutex
	err         error
}

func (c *deadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }
func (c *deadlineContext) Done() <-chan struct{}       { return c.done }
func (c *deadlineContext) Err() error {
	if err := c.parent.Err(); err != nil {
		c.finish(err)
	}
	if !c.now().UTC().Before(c.deadline) {
		c.finish(context.DeadlineExceeded)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}
func (c *deadlineContext) finish(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = err
		cause := err
		if c.parent.Err() != nil && err == c.parent.Err() {
			cause = context.Cause(c.parent)
		}
		c.cancelCause(cause)
		close(c.done)
	}
}
func withClock(parent context.Context, deadline time.Time, now func() time.Time, poll time.Duration) (context.Context, context.CancelFunc) {
	deadline = deadline.UTC() // compare wall time, never a persisted monotonic value
	if d, ok := parent.Deadline(); ok && d.Before(deadline) {
		deadline = d.UTC()
	}
	// The native base holds cancellation causes and values, while the
	// distinct Done channel makes descendants inherit this context's Err
	// (DeadlineExceeded for the wall cutoff), not the base's Canceled status.
	base, cancelCause := context.WithCancelCause(context.WithoutCancel(parent))
	c := &deadlineContext{Context: base, parent: parent, cancelCause: cancelCause, deadline: deadline, now: now, done: make(chan struct{})}
	if err := parent.Err(); err != nil {
		c.finish(err)
	} else {
		_ = c.Err()
	}
	if c.err == nil {
		timer := time.NewTimer(deadline.Sub(now().UTC()))
		ticker := time.NewTicker(poll)
		go func() {
			defer timer.Stop()
			defer ticker.Stop()
			for {
				select {
				case <-c.done:
					return
				case <-parent.Done():
					c.finish(parent.Err())
					return
				case <-timer.C:
					c.finish(context.DeadlineExceeded)
					return
				case <-ticker.C:
					_ = c.Err()
				}
			}
		}()
	}
	return c, func() { c.finish(context.Canceled) }
}
