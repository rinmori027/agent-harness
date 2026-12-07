package gateway

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

var (
	// ErrQueueFull is returned when ShortQueue exceeds MaxDepth.
	ErrQueueFull = errors.New("gateway short queue full")
	// ErrQueueTimeout is returned when a waiter exceeds its bounded MaxQueueWait deadline.
	ErrQueueTimeout = errors.New("gateway short queue wait timeout")
)

// QueueConfig configures the bounded priority + aging short queue (GD7).
type QueueConfig struct {
	MaxDepth        int           // max concurrent waiting requests (default 256)
	AgingRatePerSec float64       // score points gained per second waited (default 100.0 => batch matches fresh interactive after 1s)
	MaxCooldownStep time.Duration // cap on turn-retry sleep so newly freed slots/aging are noticed promptly (default 20ms)
	DisablePriority bool          // GE6 control: strict FIFO regardless of priority
	DisableAging    bool          // GE6 control: strict priority without aging (causes batch starvation)
}

type queueWaiter struct {
	id         uint64
	priority   string
	baseWeight float64
	enqueuedAt time.Time
	turnCh     chan struct{}
	removed    bool
}

// ShortQueue coordinates bounded short-wait admission with priority (interactive > ci > batch)
// and waiting-time aging so high-priority traffic stays low-latency while low-priority traffic never starves (L1/L2).
type ShortQueue struct {
	cfg QueueConfig

	mu            sync.Mutex
	nextID        uint64
	active        bool
	waiters       []*queueWaiter
	cooldownUntil time.Time
	cooldownPrio  float64
	wakeTimer     *time.Timer
}

// NewShortQueue constructs a ShortQueue with GD7 defaults.
func NewShortQueue(cfg QueueConfig) *ShortQueue {
	if cfg.MaxDepth <= 0 {
		cfg.MaxDepth = 256
	}
	if cfg.AgingRatePerSec <= 0 && !cfg.DisableAging {
		cfg.AgingRatePerSec = 100.0
	}
	if cfg.MaxCooldownStep <= 0 {
		cfg.MaxCooldownStep = 20 * time.Millisecond
	}
	return &ShortQueue{cfg: cfg}
}

func priorityBaseWeight(prio string) float64 {
	switch prio {
	case gwverify.PriorityInteractive:
		return 100.0
	case gwverify.PriorityCI:
		return 50.0
	default:
		return 0.0
	}
}

// Len returns the current number of waiting requests in the queue.
func (q *ShortQueue) Len() int {
	q.mu.Lock()
	n := len(q.waiters)
	q.mu.Unlock()
	return n
}

// WaitTurn registers (or re-queues) a request for the next reservation attempt turn.
// The caller MUST invoke ReleaseTurn once its reservation probe finishes.
func (q *ShortQueue) WaitTurn(ctx context.Context, priority string, enqueuedAt, deadline time.Time) error {
	now := time.Now().UTC()
	if !deadline.After(now) {
		return ErrQueueTimeout
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	bw := priorityBaseWeight(priority)

	q.mu.Lock()
	// Fast path: uncontended queue and cooldown elapsed (or higher priority preempting cooldown).
	if !q.active && len(q.waiters) == 0 && (!now.Before(q.cooldownUntil) || (!q.cfg.DisablePriority && bw > q.cooldownPrio)) {
		q.active = true
		q.mu.Unlock()
		return nil
	}
	if len(q.waiters) >= q.cfg.MaxDepth {
		q.mu.Unlock()
		return ErrQueueFull
	}

	q.nextID++
	w := &queueWaiter{
		id:         q.nextID,
		priority:   priority,
		baseWeight: bw,
		enqueuedAt: enqueuedAt,
		turnCh:     make(chan struct{}, 1),
	}
	q.waiters = append(q.waiters, w)

	// If a higher-priority request arrives while a lower-priority cooldown is active, preempt cooldown immediately.
	if !q.active && !q.cfg.DisablePriority && bw > q.cooldownPrio && now.Before(q.cooldownUntil) {
		q.cooldownUntil = time.Time{}
	}
	q.scheduleOrDispatchLocked(now)
	q.mu.Unlock()

	rem := time.Until(deadline)
	if rem <= 0 {
		q.removeWaiter(w)
		return ErrQueueTimeout
	}
	timer := time.NewTimer(rem)
	defer timer.Stop()

	select {
	case <-w.turnCh:
		return nil
	case <-timer.C:
		if q.removeWaiter(w) {
			return ErrQueueTimeout
		}
		// Turn was granted right as timer fired; consume it cleanly.
		select {
		case <-w.turnCh:
			return nil
		default:
			return ErrQueueTimeout
		}
	case <-ctx.Done():
		if q.removeWaiter(w) {
			return ctx.Err()
		}
		// Turn was granted right as ctx canceled; release turn so queue does not stall.
		select {
		case <-w.turnCh:
			q.ReleaseTurn(false, 0, priority)
		default:
		}
		return ctx.Err()
	}
}

// ReleaseTurn completes the current reservation probe turn and dispatches the next waiter.
func (q *ShortQueue) ReleaseTurn(denied bool, retryAfter time.Duration, priority string) {
	now := time.Now().UTC()
	q.mu.Lock()
	q.active = false
	if denied {
		step := retryAfter
		if step < 3*time.Millisecond {
			step = 3 * time.Millisecond
		}
		if step > q.cfg.MaxCooldownStep {
			step = q.cfg.MaxCooldownStep
		}
		q.cooldownUntil = now.Add(step)
		q.cooldownPrio = priorityBaseWeight(priority)
	} else {
		q.cooldownUntil = time.Time{}
		q.cooldownPrio = -1
	}
	q.scheduleOrDispatchLocked(now)
	q.mu.Unlock()
}

// NotifyAvailable wakes the highest-priority waiter immediately when an in-flight
// request settles and frees concurrency or refunds token headroom.
func (q *ShortQueue) NotifyAvailable() {
	now := time.Now().UTC()
	q.mu.Lock()
	q.cooldownUntil = time.Time{}
	q.cooldownPrio = -1
	q.scheduleOrDispatchLocked(now)
	q.mu.Unlock()
}

func (q *ShortQueue) removeWaiter(target *queueWaiter) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if target.removed {
		return false
	}
	for i, w := range q.waiters {
		if w == target {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			target.removed = true
			return true
		}
	}
	return false
}

func (q *ShortQueue) effectiveScoreLocked(w *queueWaiter, now time.Time) float64 {
	if q.cfg.DisablePriority {
		// Strict FIFO: earlier enqueuedAt yields higher score.
		return -float64(w.enqueuedAt.UnixNano())
	}
	score := w.baseWeight
	if !q.cfg.DisableAging {
		waitedSec := now.Sub(w.enqueuedAt).Seconds()
		if waitedSec > 0 {
			score += waitedSec * q.cfg.AgingRatePerSec
		}
	}
	return score
}

func (q *ShortQueue) scheduleOrDispatchLocked(now time.Time) {
	if q.active || len(q.waiters) == 0 {
		return
	}
	if now.Before(q.cooldownUntil) {
		delay := q.cooldownUntil.Sub(now)
		if q.wakeTimer != nil {
			q.wakeTimer.Stop()
		}
		q.wakeTimer = time.AfterFunc(delay, func() {
			q.mu.Lock()
			q.scheduleOrDispatchLocked(time.Now().UTC())
			q.mu.Unlock()
		})
		return
	}

	bestIdx := 0
	bestScore := q.effectiveScoreLocked(q.waiters[0], now)
	for i := 1; i < len(q.waiters); i++ {
		sc := q.effectiveScoreLocked(q.waiters[i], now)
		if sc > bestScore || (sc == bestScore && q.waiters[i].enqueuedAt.Before(q.waiters[bestIdx].enqueuedAt)) {
			bestIdx = i
			bestScore = sc
		}
	}

	chosen := q.waiters[bestIdx]
	q.waiters = append(q.waiters[:bestIdx], q.waiters[bestIdx+1:]...)
	chosen.removed = true
	q.active = true
	chosen.turnCh <- struct{}{}
}
