package eval

import (
	"context"
	"sync"

	"github.com/secacy/agent-harness/internal/agent"
)

// ScriptedStep produces one deterministic model reply given the current message history.
type ScriptedStep func(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error)

// ScriptedModel replays deterministic steps and falls back to FinishStop once exhausted.
type ScriptedModel struct {
	mu           sync.Mutex
	steps        []ScriptedStep
	idx          int
	fallbackText string
}

// NewScriptedModel creates a deterministic agent.Model from an ordered list of steps.
func NewScriptedModel(fallbackText string, steps ...ScriptedStep) *ScriptedModel {
	if fallbackText == "" {
		fallbackText = "done"
	}
	return &ScriptedModel{steps: steps, fallbackText: fallbackText}
}

func (m *ScriptedModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	if err := ctx.Err(); err != nil {
		return agent.Reply{}, err
	}
	m.mu.Lock()
	var step ScriptedStep
	if m.idx < len(m.steps) {
		step = m.steps[m.idx]
		m.idx++
	}
	m.mu.Unlock()
	if step != nil {
		return step(ctx, messages, tools)
	}
	return agent.Reply{Content: m.fallbackText, Finish: agent.FinishStop}, nil
}

// ImmediateFinishModelFactory returns a deterministic ModelFactory whose model
// immediately responds with FinishStop and makes zero edits. Used for
// deterministic benchmarks where verification (or failure detection without
// repair) is evaluated without calling a real LLM.
func ImmediateFinishModelFactory() func() (agent.Model, error) {
	return func() (agent.Model, error) {
		return NewScriptedModel("completed without edits"), nil
	}
}
