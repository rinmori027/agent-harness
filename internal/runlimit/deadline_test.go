package runlimit

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestWallJumpCancelsInflightDescendants(t *testing.T) {
	var wall atomic.Int64
	start := time.Now().UTC()
	wall.Store(start.UnixNano())
	now := func() time.Time { return time.Unix(0, wall.Load()) }
	parent := context.WithValue(context.Background(), "trace", "kept")
	ctx, cancel := withClock(parent, start.Add(time.Hour), now, time.Millisecond)
	defer cancel()
	child, stop := context.WithCancel(ctx)
	defer stop()
	wall.Store(start.Add(2 * time.Hour).UnixNano())
	select {
	case <-child.Done():
	case <-time.After(time.Second):
		t.Fatal("wall jump did not cancel in-flight child")
	}
	if !errors.Is(child.Err(), context.DeadlineExceeded) || !errors.Is(context.Cause(ctx), context.DeadlineExceeded) || ctx.Value("trace") != "kept" {
		t.Fatalf("lost deadline category or values: %v %v", child.Err(), context.Cause(ctx))
	}
}
func TestBackwardJumpCannotExtendElapsedLimit(t *testing.T) {
	var wall atomic.Int64
	start := time.Now().UTC()
	wall.Store(start.UnixNano())
	ctx, cancel := withClock(context.Background(), start.Add(35*time.Millisecond), func() time.Time { return time.Unix(0, wall.Load()) }, time.Millisecond)
	defer cancel()
	wall.Store(start.Add(-time.Hour).UnixNano())
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("backward jump extended elapsed deadline")
	}
	if ctx.Err() != context.DeadlineExceeded {
		t.Fatal(ctx.Err())
	}
}
func TestExpiredAdmissionAndParentCancellation(t *testing.T) {
	ctx, cancel := WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	select {
	case <-ctx.Done():
	default:
		t.Fatal("already expired deadline admitted")
	}
	if ctx.Err() != context.DeadlineExceeded {
		t.Fatal(ctx.Err())
	}
	p, stop := context.WithCancel(context.Background())
	child, done := WithDeadline(p, time.Now().Add(time.Hour))
	defer done()
	stop()
	select {
	case <-child.Done():
	case <-time.After(time.Second):
		t.Fatal("lost parent cancellation")
	}
	if child.Err() != context.Canceled {
		t.Fatal(child.Err())
	}
}

func TestParentCancellationIsVisibleBeforeObserverRuns(t *testing.T) {
	old := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(old)
	parent, stop := context.WithCancel(context.Background())
	ctx, cancel := WithDeadline(parent, time.Now().Add(time.Hour))
	defer cancel()
	stop()
	if ctx.Err() != context.Canceled {
		t.Fatal("admission missed parent cancellation", ctx.Err())
	}
	select {
	case <-ctx.Done():
	default:
		t.Fatal("Err did not close Done")
	}
}

func TestParentCancellationCauseSurvivesWallDeadlineWrapper(t *testing.T) {
	parent, cancel := context.WithCancelCause(context.Background())
	ctx, stop := WithDeadline(parent, time.Now().Add(time.Hour))
	defer stop()
	cause := errors.New("host writer failed")
	cancel(cause)
	if ctx.Err() != context.Canceled || context.Cause(ctx) != cause {
		t.Fatal("lost parent cause", ctx.Err(), context.Cause(ctx))
	}
}
