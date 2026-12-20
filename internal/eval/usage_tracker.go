package eval

import (
	"context"
	"sync"

	"github.com/secacy/agent-harness/internal/agent"
)

// UsageSummary aggregates exact LLM token & prefix-cache hit statistics across
// all model calls made during an evaluation arm.
type UsageSummary struct {
	ModelCalls      int     `json:"model_calls"`
	InputTokens     int64   `json:"input_tokens"`
	OutputTokens    int64   `json:"output_tokens"`
	TotalTokens     int64   `json:"total_tokens"`
	CacheHitTokens  int64   `json:"cache_hit_tokens"`
	CacheMissTokens int64   `json:"cache_miss_tokens"`
	CacheHitRate    float64 `json:"cache_hit_rate"`
	PeakInputTokens int64   `json:"peak_input_tokens,omitempty"`
}

// UsageCollector is a thread-safe accumulator wrapping any agent.Model.
type UsageCollector struct {
	mu      sync.Mutex
	summary UsageSummary
}

func (c *UsageCollector) Wrap(inner agent.Model) agent.Model {
	return &trackingModel{collector: c, inner: inner}
}

func (c *UsageCollector) Snapshot() UsageSummary {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.summary
	if denom := s.CacheHitTokens + s.CacheMissTokens; denom > 0 {
		s.CacheHitRate = float64(s.CacheHitTokens) / float64(denom)
	} else if s.InputTokens > 0 && s.CacheHitTokens > 0 {
		s.CacheHitRate = float64(s.CacheHitTokens) / float64(s.InputTokens)
	}
	return s
}

type trackingModel struct {
	collector *UsageCollector
	inner     agent.Model
}

func (t *trackingModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	reply, err := t.inner.Complete(ctx, messages, tools)
	t.collector.mu.Lock()
	t.collector.summary.ModelCalls++
	if reply.Usage != nil {
		t.collector.summary.InputTokens += reply.Usage.InputTokens
		if reply.Usage.InputTokens > t.collector.summary.PeakInputTokens {
			t.collector.summary.PeakInputTokens = reply.Usage.InputTokens
		}
		t.collector.summary.OutputTokens += reply.Usage.OutputTokens
		t.collector.summary.TotalTokens += reply.Usage.TotalTokens
		if reply.Usage.CacheHitTokens != nil {
			t.collector.summary.CacheHitTokens += *reply.Usage.CacheHitTokens
		}
		if reply.Usage.CacheMissTokens != nil {
			t.collector.summary.CacheMissTokens += *reply.Usage.CacheMissTokens
		}
	}
	t.collector.mu.Unlock()
	return reply, err
}
