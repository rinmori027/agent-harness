package gateway

import (
	"math"
	"sort"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// BackpressureConfig defines the three-tier backpressure thresholds (GD7 / Open Question #4).
type BackpressureConfig struct {
	Window            time.Duration // sliding telemetry window (default 10s)
	YellowWaitP95     time.Duration // default 25% of MaxQueueWait (e.g. 750ms for 3s queue)
	RedWaitP95        time.Duration // default 60% of MaxQueueWait (e.g. 1.8s for 3s queue)
	YellowRejectRate  float64       // default 0.05 (5% 429/503 rejection rate)
	RedRejectRate     float64       // default 0.20 (20% 429/503 rejection rate)
	YellowQueueDepth  int           // default 8 queued waiters
	RedQueueDepth     int           // default 24 queued waiters
	MinSamplesForRate int           // minimum samples before reject rate triggers (default 5)
	Disabled          bool          // GE6 control: always emit green
}

// BackpressureSnapshot is returned by GET /backpressure and used by Worker AdmissionOpen.
type BackpressureSnapshot struct {
	Level            string        `json:"level"`
	QueueDepth       int           `json:"queue_depth"`
	QueueWaitP95     time.Duration `json:"queue_wait_p95_ns"`
	QueueWaitP95MS   float64       `json:"queue_wait_p95_ms"`
	RejectRate       float64       `json:"reject_rate"`
	SampleCount      int           `json:"sample_count"`
	AllowInteractive bool          `json:"allow_interactive"`
	AllowCI          bool          `json:"allow_ci"`
	AllowBatch       bool          `json:"allow_batch"`
}

// AllowsPriority reports whether a task of priority ("interactive", "ci", "batch")
// is allowed to be claimed under this backpressure snapshot (GD7).
func (s BackpressureSnapshot) AllowsPriority(priority string) bool {
	switch priority {
	case gwverify.PriorityInteractive:
		return s.AllowInteractive
	case gwverify.PriorityCI:
		return s.AllowCI
	default:
		return s.AllowBatch
	}
}

type bpSample struct {
	ts       time.Time
	wait     time.Duration
	rejected bool
}

// BackpressureTracker computes green / yellow / red backpressure levels from
// sliding-window queue wait P95, rejection rate, live queue depth, and pool health.
type BackpressureTracker struct {
	mu      sync.Mutex
	cfg     BackpressureConfig
	samples []bpSample
}

// NewBackpressureTracker creates a BackpressureTracker calibrated to maxQueueWait.
func NewBackpressureTracker(cfg BackpressureConfig, maxQueueWait time.Duration) *BackpressureTracker {
	if maxQueueWait <= 0 {
		maxQueueWait = 3 * time.Second
	}
	if cfg.Window <= 0 {
		cfg.Window = 10 * time.Second
	}
	if cfg.YellowWaitP95 <= 0 {
		cfg.YellowWaitP95 = time.Duration(float64(maxQueueWait) * 0.25)
	}
	if cfg.RedWaitP95 <= 0 {
		cfg.RedWaitP95 = time.Duration(float64(maxQueueWait) * 0.60)
	}
	if cfg.YellowRejectRate <= 0 {
		cfg.YellowRejectRate = 0.05
	}
	if cfg.RedRejectRate <= 0 {
		cfg.RedRejectRate = 0.20
	}
	if cfg.YellowQueueDepth <= 0 {
		cfg.YellowQueueDepth = 8
	}
	if cfg.RedQueueDepth <= 0 {
		cfg.RedQueueDepth = 24
	}
	if cfg.MinSamplesForRate <= 0 {
		cfg.MinSamplesForRate = 5
	}
	return &BackpressureTracker{cfg: cfg}
}

// Observe records one completed/rejected gateway request outcome.
func (b *BackpressureTracker) Observe(now time.Time, queueWait time.Duration, rejected bool) {
	b.mu.Lock()
	b.pruneLocked(now)
	b.samples = append(b.samples, bpSample{ts: now, wait: queueWait, rejected: rejected})
	b.mu.Unlock()
}

// Snapshot computes the current three-tier backpressure level.
func (b *BackpressureTracker) Snapshot(now time.Time, queueDepth int, allGroupsUnavailable bool) BackpressureSnapshot {
	b.mu.Lock()
	b.pruneLocked(now)
	n := len(b.samples)
	waits := make([]time.Duration, n)
	rejected := 0
	for i, s := range b.samples {
		waits[i] = s.wait
		if s.rejected {
			rejected++
		}
	}
	cfg := b.cfg
	b.mu.Unlock()

	var p95 time.Duration
	if n > 0 {
		sort.Slice(waits, func(i, j int) bool { return waits[i] < waits[j] })
		idx := int(math.Ceil(0.95*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		p95 = waits[idx]
	}
	var rejRate float64
	if n > 0 {
		rejRate = float64(rejected) / float64(n)
	}

	level := gwverify.BackpressureGreen
	if !cfg.Disabled {
		isRed := allGroupsUnavailable ||
			(cfg.RedQueueDepth > 0 && queueDepth >= cfg.RedQueueDepth) ||
			(n > 0 && cfg.RedWaitP95 > 0 && p95 >= cfg.RedWaitP95) ||
			(n >= cfg.MinSamplesForRate && cfg.RedRejectRate > 0 && rejRate >= cfg.RedRejectRate)
		isYellow := !isRed && (
			(cfg.YellowQueueDepth > 0 && queueDepth >= cfg.YellowQueueDepth) ||
			(n > 0 && cfg.YellowWaitP95 > 0 && p95 >= cfg.YellowWaitP95) ||
			(n >= cfg.MinSamplesForRate && cfg.YellowRejectRate > 0 && rejRate >= cfg.YellowRejectRate))
		switch {
		case isRed:
			level = gwverify.BackpressureRed
		case isYellow:
			level = gwverify.BackpressureYellow
		}
	}

	return BackpressureSnapshot{
		Level:            level,
		QueueDepth:       queueDepth,
		QueueWaitP95:     p95,
		QueueWaitP95MS:   float64(p95) / float64(time.Millisecond),
		RejectRate:       rejRate,
		SampleCount:      n,
		AllowInteractive: level != gwverify.BackpressureRed,
		AllowCI:          level == gwverify.BackpressureGreen,
		AllowBatch:       level == gwverify.BackpressureGreen,
	}
}

func (b *BackpressureTracker) pruneLocked(now time.Time) {
	cutoff := now.Add(-b.cfg.Window)
	kept := b.samples[:0]
	for _, s := range b.samples {
		if !s.ts.Before(cutoff) {
			kept = append(kept, s)
		}
	}
	b.samples = kept
}
