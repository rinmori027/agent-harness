package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/dist/store"
)

// BudgetModelConfig configures live MySQL two-level budget enforcement around
// every LLM model invocation inside a RepoNode execution.
type BudgetModelConfig struct {
	Store                *store.Store
	ChangeSetID          string
	RepoID               string
	Epoch                int64
	MaxCallCostMicros    int64 // pre-call reservation cap per model call
	DefaultSettleMicros  int64 // used when reply.Usage is nil (e.g. scripted tests)
	InputTokenMicros     int64 // cost per 1,000 input tokens in micros (default 1)
	OutputTokenMicros    int64 // cost per 1,000 output tokens in micros (default 2)
}

// BudgetedModel wraps an agent.Model with strict pre-call MySQL two-level
// budget reservation (I3), epoch fencing, post-call settlement, and conservative
// MarkBudgetUnknown on transport/provider failure.
type BudgetedModel struct {
	cfg   BudgetModelConfig
	inner agent.Model
	seq   atomic.Int64
}

var _ agent.Model = (*BudgetedModel)(nil)

func NewBudgetedModel(inner agent.Model, cfg BudgetModelConfig) *BudgetedModel {
	if cfg.MaxCallCostMicros <= 0 {
		cfg.MaxCallCostMicros = 100
	}
	if cfg.DefaultSettleMicros <= 0 {
		cfg.DefaultSettleMicros = 50
	}
	if cfg.InputTokenMicros <= 0 {
		cfg.InputTokenMicros = 1
	}
	if cfg.OutputTokenMicros <= 0 {
		cfg.OutputTokenMicros = 2
	}
	return &BudgetedModel{cfg: cfg, inner: inner}
}

func (b *BudgetedModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	if b.cfg.Store == nil {
		return b.inner.Complete(ctx, messages, tools)
	}
	callNo := b.seq.Add(1)
	resID := fmt.Sprintf("%s:%s:e%d:call-%d", b.cfg.ChangeSetID, b.cfg.RepoID, b.cfg.Epoch, callNo)

	if err := b.cfg.Store.ReserveTwoLevelBudget(
		ctx, resID, b.cfg.ChangeSetID, b.cfg.RepoID, b.cfg.Epoch, b.cfg.MaxCallCostMicros,
	); err != nil {
		if errors.Is(err, store.ErrBudgetExceeded) {
			return agent.Reply{}, fmt.Errorf("%w: %v", agent.ErrModelBudget, err)
		}
		if errors.Is(err, store.ErrOwnershipLost) {
			return agent.Reply{}, fmt.Errorf("%w: %v", ErrStaleEpoch, err)
		}
		return agent.Reply{}, err
	}

	reply, err := b.inner.Complete(ctx, messages, tools)
	if err != nil {
		// Actual spend on transport/provider failure is unknown -> conservatively lock reservation!
		_ = b.cfg.Store.MarkBudgetUnknown(context.WithoutCancel(ctx), resID)
		return reply, err
	}

	actual := b.computeActualMicros(reply.Usage)
	if settleErr := b.cfg.Store.SettleTwoLevelBudget(context.WithoutCancel(ctx), resID, actual); settleErr != nil {
		return reply, fmt.Errorf("settle two-level budget: %w", settleErr)
	}
	return reply, nil
}

func (b *BudgetedModel) computeActualMicros(u *agent.Usage) int64 {
	if u == nil {
		return min(b.cfg.DefaultSettleMicros, b.cfg.MaxCallCostMicros)
	}
	inCost := (u.InputTokens * b.cfg.InputTokenMicros) / 1000
	outCost := (u.OutputTokens * b.cfg.OutputTokenMicros) / 1000
	total := inCost + outCost
	if total <= 0 {
		total = 1
	}
	return total
}
