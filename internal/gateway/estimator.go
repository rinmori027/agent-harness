package gateway

import (
	"encoding/json"
	"math"
	"sort"
	"sync"
	"unicode"
)

// EstimateInputTokens computes a conservative local input-token estimate
// calibrated against real DeepSeek API measurements in G-M0:
//   - Base conversation framing: 4 tokens + 4 tokens per message
//   - Weighted character model: ASCII alnum /3.8, ASCII punct /2.0, CJK *0.8, other *1.0
//   - Tool template overhead: +220 tokens when len(tools) > 0, plus weighted JSON for each tool
//
// G-M0 verified 0 underestimates across 9/9 probes (+1.2%..+17.7% on non-trivial coding prompts).
func EstimateInputTokens(messages []map[string]any, tools []map[string]any) int64 {
	var total int64 = 4
	for _, m := range messages {
		total += 4
		if c, ok := m["content"].(string); ok {
			total += estimateMixedText(c)
		} else if raw, err := json.Marshal(m); err == nil {
			total += estimateMixedText(string(raw))
		}
		if tcs, ok := m["tool_calls"]; ok && tcs != nil {
			if raw, err := json.Marshal(tcs); err == nil {
				total += estimateMixedText(string(raw))
			}
		}
	}
	if len(tools) > 0 {
		total += 220
		for _, t := range tools {
			if raw, err := json.Marshal(t); err == nil {
				total += estimateMixedText(string(raw))
			}
		}
	}
	if total < 1 {
		return 1
	}
	return total
}

func estimateMixedText(s string) int64 {
	var asciiAlphaNum, asciiPunct, cjk, other float64
	for _, r := range s {
		switch {
		case r < 128:
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == ' ' {
				asciiAlphaNum++
			} else {
				asciiPunct++
			}
		case unicode.Is(unicode.Han, r):
			cjk++
		default:
			other++
		}
	}
	return int64(math.Ceil(asciiAlphaNum/3.8 + asciiPunct/2.0 + cjk*0.8 + other*1.0))
}

// OTPMMode selects how the gateway pre-reserves output tokens before upstream response (GD4 / GE7).
type OTPMMode string

const (
	OTPMModeP75       OTPMMode = "p75"        // Historical P75 + safety margin (GD4 default)
	OTPMModeP90       OTPMMode = "p90"        // Historical P90 + safety margin (GE7 candidate)
	OTPMModeFixed     OTPMMode = "fixed"      // Static fixed estimate (E4 baseline)
	OTPMModeMaxTokens OTPMMode = "max_tokens" // Reserve full max_tokens (GE7 broken control)
)

// OTPMConfig configures output-token reservation estimation.
type OTPMConfig struct {
	Mode           OTPMMode
	SafetyMargin   float64 // multiplier applied to P75/P90 (default 1.10 = +10%)
	FixedEstimate  int64   // used in OTPMModeFixed and as cold-start fallback (default 256)
	WindowSize     int     // sliding ring size per (task_kind, model) (default 256)
	MinSamples     int     // minimum samples before percentile replaces cold-start (default 5)
}

type otpmKey struct {
	taskKind string
	model    string
}

type otpmRing struct {
	samples []int64
	next    int
	full    bool
}

// OTPMTracker maintains per-(task_kind, model) completion token history for GD4 pre-reservation.
type OTPMTracker struct {
	mu    sync.RWMutex
	cfg   OTPMConfig
	rings map[otpmKey]*otpmRing
}

// NewOTPMTracker creates an OTPMTracker with GE7-finalized GD4 defaults (P90 + 10% margin).
func NewOTPMTracker(cfg OTPMConfig) *OTPMTracker {
	if cfg.Mode == "" {
		cfg.Mode = OTPMModeP90
	}
	if cfg.SafetyMargin <= 0 {
		cfg.SafetyMargin = 1.10
	}
	if cfg.FixedEstimate <= 0 {
		cfg.FixedEstimate = 256
	}
	if cfg.WindowSize <= 0 {
		cfg.WindowSize = 256
	}
	if cfg.MinSamples <= 0 {
		cfg.MinSamples = 5
	}
	return &OTPMTracker{
		cfg:   cfg,
		rings: make(map[otpmKey]*otpmRing),
	}
}

// Estimate returns the pre-reservation output token count for a request.
func (t *OTPMTracker) Estimate(taskKind, model string, maxTokens int) int64 {
	t.mu.RLock()
	cfg := t.cfg
	ring := t.rings[otpmKey{taskKind: taskKind, model: model}]
	var snap []int64
	if ring != nil {
		if ring.full {
			snap = make([]int64, len(ring.samples))
			copy(snap, ring.samples)
		} else {
			snap = make([]int64, ring.next)
			copy(snap, ring.samples[:ring.next])
		}
	}
	t.mu.RUnlock()

	if maxTokens <= 0 {
		maxTokens = 4096
	}

	switch cfg.Mode {
	case OTPMModeMaxTokens:
		return int64(maxTokens)
	case OTPMModeFixed:
		est := cfg.FixedEstimate
		if int64(maxTokens) < est {
			return int64(maxTokens)
		}
		return est
	case OTPMModeP90, OTPMModeP75:
		if len(snap) < cfg.MinSamples {
			est := cfg.FixedEstimate
			if int64(maxTokens) < est {
				return int64(maxTokens)
			}
			return est
		}
		sort.Slice(snap, func(i, j int) bool { return snap[i] < snap[j] })
		q := 0.75
		if cfg.Mode == OTPMModeP90 {
			q = 0.90
		}
		idx := int(math.Ceil(q*float64(len(snap)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(snap) {
			idx = len(snap) - 1
		}
		est := int64(math.Ceil(float64(snap[idx])*cfg.SafetyMargin - 1e-9))
		if est < 1 {
			est = 1
		}
		if est > int64(maxTokens) {
			return int64(maxTokens)
		}
		return est
	default:
		return cfg.FixedEstimate
	}
}

// Observe records a real upstream completion_tokens sample for (taskKind, model).
func (t *OTPMTracker) Observe(taskKind, model string, actualOutputTokens int64) {
	if actualOutputTokens <= 0 {
		return
	}
	key := otpmKey{taskKind: taskKind, model: model}
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.rings[key]
	if r == nil {
		r = &otpmRing{samples: make([]int64, t.cfg.WindowSize)}
		t.rings[key] = r
	}
	r.samples[r.next] = actualOutputTokens
	r.next++
	if r.next >= len(r.samples) {
		r.next = 0
		r.full = true
	}
}
