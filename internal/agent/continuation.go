package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/secacy/agent-harness/internal/trace"
)

// ContinuationPhase identifies the next action, not merely the last trace event.
type ContinuationPhase string

const (
	PhaseModelReady    ContinuationPhase = "model_ready"
	PhaseModelInFlight ContinuationPhase = "model_inflight"
	PhaseToolsReady    ContinuationPhase = "tools_ready"
	PhaseToolInFlight  ContinuationPhase = "tool_inflight"
	PhaseDone          ContinuationPhase = "done"
)

// InterruptedModel records a consumed attempt whose reply was not committed.
// Its usage entry remains nil; the durable budget ledger is authoritative for
// actual settlement and may already know the charge.
type InterruptedModel struct {
	ModelCall    int
	MessageCount int
}

// InterruptedTool records a consumed attempt without a committed result.
// Another attempt requires an explicit host decision about side effects.
type InterruptedTool struct {
	ModelCall int
	ToolCall  int
	CallID    string
}

// Continuation is an immutable-by-convention snapshot. A host must bind it to
// the workspace, latest budget ledger, source/configuration and resource owner
// before Resume. It contains no credentials and does not authorize paid work.
type Continuation struct {
	Version           int
	ModelName         string
	Tools             []ToolSpec
	Limits            Limits
	CompletionPolicy  CompletionPolicy
	Initial           []Message
	Result            Result
	Phase             ContinuationPhase
	Pending           []ToolCall
	NextTool          int
	InterruptedModels []InterruptedModel
	InterruptedTools  []InterruptedTool
	Failure           *Failure
}

func (l Loop) initialContinuation(initial []Message) Continuation {
	return Continuation{Version: 1, ModelName: l.ModelName, Tools: cloneTools(l.Tools), Limits: l.Limits,
		CompletionPolicy: l.CompletionPolicy, Initial: cloneMessages(initial),
		Result: Result{Messages: cloneMessages(initial)}, Phase: PhaseModelReady}
}

// Resume preserves cumulative limits and resumes only a committed safe boundary.
// In-flight actions must first be resolved by the host; this API never assumes
// that a lost response means that a provider or tool did not execute.
func (l Loop) Resume(ctx context.Context, state Continuation) (Result, error) {
	return l.runContinuation(ctx, cloneContinuation(state), true)
}

func cloneContinuation(c Continuation) Continuation {
	c.Tools = cloneTools(c.Tools)
	c.Initial = cloneMessages(c.Initial)
	c.Result.Messages = cloneMessages(c.Result.Messages)
	c.Result.Usage = append([]*Usage(nil), c.Result.Usage...)
	for i, u := range c.Result.Usage {
		c.Result.Usage[i] = cloneUsage(u)
	}
	if c.Result.FinalResponseAttempt != nil {
		attempt := *c.Result.FinalResponseAttempt
		c.Result.FinalResponseAttempt = &attempt
	}
	c.Pending = append([]ToolCall(nil), c.Pending...)
	c.InterruptedModels = append([]InterruptedModel(nil), c.InterruptedModels...)
	c.InterruptedTools = append([]InterruptedTool(nil), c.InterruptedTools...)
	if c.Failure != nil {
		f := *c.Failure
		f.Kinds = append([]string(nil), f.Kinds...)
		c.Failure = &f
	}
	return c
}

// ResolveModelInterruption consumes the lost attempt and retains its budget
// notice. It neither reads nor alters the budget ledger. A reissued request is a
// new attempt with a new budget reservation, even if the old call was settled.
func ResolveModelInterruption(c Continuation) (Continuation, error) {
	if err := ValidateContinuation(c); err != nil {
		return Continuation{}, err
	}
	if c.Phase != PhaseModelInFlight {
		return Continuation{}, fmt.Errorf("%w: no model interruption", ErrInvalidInput)
	}
	c = cloneContinuation(c)
	c.InterruptedModels = append(c.InterruptedModels, InterruptedModel{c.Result.ModelCalls, len(c.Result.Messages)})
	c.Result.Usage = append(c.Result.Usage, nil)
	c.Phase = PhaseModelReady
	return c, ValidateContinuation(c)
}

// ResolveModelFailure explicitly reopens only a returned, durably classified
// transport failure with no usable reply/usage. The host must authenticate the
// failed receipt, latest ledger, unchanged workspace, deadline and quiescent
// resources. This transformation does not authorize spending or change limits.
func ResolveModelFailure(c Continuation) (Continuation, error) {
	if err := ValidateContinuation(c); err != nil {
		return Continuation{}, err
	}
	if c.Phase != PhaseDone || c.Result.Reason != ExitFailed || c.Failure == nil ||
		!errors.Is(c.Failure, ErrModelTransport) || len(c.Failure.Kinds) != 1 ||
		c.Result.ModelCalls == 0 || len(c.Pending) != 0 ||
		c.Result.Usage[len(c.Result.Usage)-1] != nil ||
		c.Result.Messages[len(c.Result.Messages)-1].Role != RoleUser {
		return Continuation{}, fmt.Errorf("%w: no retryable returned model transport failure", ErrInvalidInput)
	}
	c = cloneContinuation(c)
	c.Result.Reason = ""
	c.Failure = nil
	c.Phase = PhaseModelInFlight
	c.Result.Usage = c.Result.Usage[:len(c.Result.Usage)-1]
	return ResolveModelInterruption(c)
}

// ResolveToolInterruption only transforms execution state. The caller must
// first prove replay safety (for example read-only execution, restored isolated
// workspace, or an external idempotency receipt). It does not grant that proof.
func ResolveToolInterruption(c Continuation) (Continuation, error) {
	if err := ValidateContinuation(c); err != nil {
		return Continuation{}, err
	}
	if c.Phase != PhaseToolInFlight {
		return Continuation{}, fmt.Errorf("%w: no tool interruption", ErrInvalidInput)
	}
	c = cloneContinuation(c)
	c.InterruptedTools = append(c.InterruptedTools, InterruptedTool{c.Result.ModelCalls, c.Result.ToolCalls, c.Pending[c.NextTool].ID})
	c.Phase = PhaseToolsReady
	return c, ValidateContinuation(c)
}

// ValidateContinuation checks the complete prefix, attempt accounting, cursor,
// tool pairing and policy notices. Host state and journal authenticity require
// separate validation; a self-consistent JSON file is not an authority.
func ValidateContinuation(c Continuation) error {
	bad := func(reason string) error { return fmt.Errorf("%w: continuation: %s", ErrInvalidInput, reason) }
	if c.Version != 1 || c.Limits.MaxModelCalls <= 0 || c.Limits.MaxToolCalls <= 0 || c.CompletionPolicy.Validate() != nil {
		return bad("version, limits or policy")
	}
	if _, err := validateTools(c.Tools); err != nil {
		return err
	}
	seen, err := validateHistory(c.Initial)
	if err != nil {
		return err
	}
	r := c.Result
	if len(r.Messages) < len(c.Initial) || !reflect.DeepEqual(r.Messages[:len(c.Initial)], c.Initial) || r.ModelCalls < 0 || r.ModelCalls > c.Limits.MaxModelCalls || r.ToolCalls < 0 || r.ToolCalls > c.Limits.MaxToolCalls {
		return bad("initial prefix or counts")
	}
	wantUsage := r.ModelCalls
	if c.Phase == PhaseModelInFlight {
		wantUsage--
	}
	if wantUsage < 0 || len(r.Usage) != wantUsage {
		return bad("usage does not cover model attempts")
	}
	if c.Phase != PhaseDone && (r.Reason != "" || c.Failure != nil) {
		return bad("nonterminal state has terminal fields")
	}
	models, tools, mi, ti := 0, 0, 0, 0
	i := len(c.Initial)
	var pending []ToolCall
	next := 0
	var finalAttempt *FinalResponseAttempt
	for i < len(r.Messages) {
		models++
		if models > r.ModelCalls || models > c.Limits.MaxModelCalls || !reflect.DeepEqual(r.Messages[i], completionBudgetMessage(c.CompletionPolicy, c.Limits.MaxModelCalls-models+1, c.Limits.MaxToolCalls-tools)) {
			return bad("model budget notice or cumulative accounting")
		}
		i++
		finalOnly := c.CompletionPolicy.finalOnly(c.Limits.MaxModelCalls-models+1, c.Limits.MaxToolCalls-tools)
		if finalOnly {
			finalAttempt = &FinalResponseAttempt{ModelCall: models, MessageCount: i}
		}
		if mi < len(c.InterruptedModels) && c.InterruptedModels[mi].ModelCall == models {
			if c.InterruptedModels[mi].MessageCount != i || models > len(r.Usage) || r.Usage[models-1] != nil {
				return bad("interrupted model provenance")
			}
			mi++
			continue
		}
		if i == len(r.Messages) {
			terminalFailure := c.Phase == PhaseDone && c.Failure != nil
			if c.Phase != PhaseModelInFlight && !terminalFailure || models != r.ModelCalls {
				return bad("unrecorded missing model reply")
			}
			break
		}
		message := r.Messages[i]
		if message.Role != RoleAssistant || message.ToolCallID != "" || message.IsError {
			return bad("invalid model reply")
		}
		i++
		if finalOnly && len(message.ToolCalls) > 0 {
			return bad("tools after final-only notice")
		}
		if err := validateCallIDs(message.ToolCalls, seen); err != nil {
			return bad(err.Error())
		}
		pending, next = append([]ToolCall(nil), message.ToolCalls...), 0
		for next < len(pending) {
			for ti < len(c.InterruptedTools) && c.InterruptedTools[ti].ModelCall == models && c.InterruptedTools[ti].CallID == pending[next].ID {
				tools++
				if c.InterruptedTools[ti].ToolCall != tools {
					return bad("interrupted tool attempt count")
				}
				ti++
			}
			if i == len(r.Messages) {
				break
			}
			m := r.Messages[i]
			if m.Role != RoleTool || m.ToolCallID != pending[next].ID || len(m.ToolCalls) != 0 {
				return bad("tool result pairing")
			}
			tools++
			next++
			i++
		}
		if next < len(pending) {
			break
		}
		pending, next = nil, 0
		if len(message.ToolCalls) == 0 && i != len(r.Messages) {
			return bad("request after final assistant response")
		}
	}
	if c.Phase == PhaseToolInFlight {
		tools++
	}
	if i != len(r.Messages) || models != r.ModelCalls || tools != r.ToolCalls || mi != len(c.InterruptedModels) || ti != len(c.InterruptedTools) || !reflect.DeepEqual(finalAttempt, r.FinalResponseAttempt) {
		return bad("history and consumed attempts disagree")
	}
	if !equalCalls(pending, c.Pending) || next != c.NextTool {
		return bad("pending tool cursor differs from history")
	}
	switch c.Phase {
	case PhaseModelReady:
		if len(pending) != 0 || c.NextTool != 0 {
			return bad("model ready with pending tools")
		}
		if models > 0 && r.Messages[len(r.Messages)-1].Role == RoleAssistant {
			return bad("model ready after final reply")
		}
	case PhaseModelInFlight:
		if models == 0 || len(pending) != 0 || r.Messages[len(r.Messages)-1].Role != RoleUser {
			return bad("invalid model in-flight state")
		}
	case PhaseToolsReady, PhaseToolInFlight:
		if len(pending) == 0 || next < 0 || next >= len(pending) {
			return bad("tool phase without pending tool")
		}
	case PhaseDone:
		if r.Reason == ExitCompleted {
			last := r.Messages[len(r.Messages)-1]
			if c.Failure != nil || models == 0 || last.Role != RoleAssistant || len(last.ToolCalls) != 0 || len(pending) != 0 {
				return bad("completed without final reply")
			}
		} else if r.Reason == ExitLimitReached {
			if c.Failure == nil && r.ModelCalls < c.Limits.MaxModelCalls && len(pending) <= c.Limits.MaxToolCalls-r.ToolCalls {
				return bad("limit result without exhausted limit")
			}
		} else if c.Failure == nil || r.Reason != ExitFailed && r.Reason != ExitCancelled && r.Reason != ExitDeadlineExceeded {
			return bad("terminal reason")
		}
	default:
		return bad("unknown phase")
	}
	return nil
}

func equalCalls(a, b []ToolCall) bool {
	return len(a) == len(b) && (len(a) == 0 || reflect.DeepEqual(a, b))
}

// Tool schemas may be pretty printed by a durable checkpoint. JSON object
// member order and insignificant whitespace do not change their meaning;
// advertised tool order and every other ToolSpec field remain significant.
func equalTools(a, b []ToolSpec) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Description != b[i].Description {
			return false
		}
		canonical := func(raw json.RawMessage) ([]byte, error) {
			if !json.Valid(raw) {
				return nil, fmt.Errorf("invalid tool schema JSON")
			}
			var value any
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.UseNumber()
			if err := decoder.Decode(&value); err != nil {
				return nil, err
			}
			return json.Marshal(value)
		}
		left, err := canonical(a[i].Parameters)
		if err != nil {
			return false
		}
		right, err := canonical(b[i].Parameters)
		if err != nil || !bytes.Equal(left, right) {
			return false
		}
	}
	return true
}

func (l Loop) publishContinuation(ctx context.Context, c *Continuation, phase ContinuationPhase) error {
	c.Phase = phase
	if err := ValidateContinuation(*c); err != nil {
		return err
	}
	if l.Checkpoint != nil {
		if err := l.Checkpoint(ctx, cloneContinuation(*c)); err != nil {
			return fmt.Errorf("checkpoint %s: %w", phase, err)
		}
	}
	return nil
}

func (l Loop) runContinuation(ctx context.Context, c Continuation, resumed bool) (result Result, err error) {
	if err := ValidateContinuation(c); err != nil {
		return c.Result, err
	}
	if c.ModelName != l.ModelName || !equalTools(c.Tools, l.Tools) || c.Limits != l.Limits || c.CompletionPolicy != l.CompletionPolicy {
		return c.Result, fmt.Errorf("%w: continuation configuration changed", ErrInvalidInput)
	}
	if c.Phase == PhaseModelInFlight || c.Phase == PhaseToolInFlight {
		return c.Result, fmt.Errorf("%w: in-flight continuation requires host resolution", ErrInvalidInput)
	}
	if c.Phase == PhaseDone {
		return c.Result, c.Failure.asError()
	}
	if l.Model == nil || l.Executor == nil {
		return c.Result, fmt.Errorf("%w: model and executor required", ErrInvalidInput)
	}
	input := LoopInput{Initial: c.Initial, Tools: c.Tools, Limits: c.Limits, CompletionPolicy: c.CompletionPolicy, ModelName: c.ModelName, Resumable: true}
	if resumed {
		state := cloneContinuation(c)
		input.Continuation = &state
	}
	ctx, span, traceErr := trace.Start(ctx, "agent", input)
	if traceErr != nil {
		return stopWithError(ctx, c.Result, traceErr)
	}
	defer func() {
		if closeErr := span.End(LoopOutput{Result: result, Failure: failure(err), ContextError: contextFailure(ctx)}, modelTraceError(err)); closeErr != nil {
			result, err = stopWithError(ctx, result, errors.Join(err, closeErr))
		}
	}()
	if err := l.checkContext(ctx, "initial"); err != nil {
		return stopWithError(ctx, c.Result, err)
	}
	if err := l.publishContinuation(ctx, &c, c.Phase); err != nil {
		return stopWithError(ctx, c.Result, err)
	}
	allowed, _ := validateTools(c.Tools)
	for {
		if c.Phase == PhaseModelReady {
			if err := l.checkContext(ctx, "before_step"); err != nil {
				return stopWithError(ctx, c.Result, err)
			}
			if c.Result.ModelCalls >= c.Limits.MaxModelCalls {
				c.Result.Reason = ExitLimitReached
				if err := l.publishContinuation(ctx, &c, PhaseDone); err != nil {
					return stopWithError(ctx, c.Result, err)
				}
				return c.Result, nil
			}
			remaining, toolRemaining := c.Limits.MaxModelCalls-c.Result.ModelCalls, c.Limits.MaxToolCalls-c.Result.ToolCalls
			c.Result.Messages = append(c.Result.Messages, completionBudgetMessage(c.CompletionPolicy, remaining, toolRemaining))
			c.Result.ModelCalls++
			tools := c.Tools
			finalOnly := c.CompletionPolicy.finalOnly(remaining, toolRemaining)
			if finalOnly {
				tools = nil
				c.Result.FinalResponseAttempt = &FinalResponseAttempt{ModelCall: c.Result.ModelCalls, MessageCount: len(c.Result.Messages)}
			}
			if err := l.publishContinuation(ctx, &c, PhaseModelInFlight); err != nil {
				return stopWithError(ctx, c.Result, err)
			}
			modelCtx, modelSpan, e := trace.Start(ctx, "llm_call", ModelInput{Messages: c.Result.Messages, Tools: tools, ModelName: l.ModelName})
			if e != nil {
				return stopWithError(ctx, c.Result, e)
			}
			reply, callErr := l.Model.Complete(modelCtx, c.Result.Messages, tools)
			callErr = errors.Join(callErr, modelSpan.End(ModelOutput{Reply: reply, Failure: failure(callErr), ContextError: contextFailure(ctx)}, modelTraceError(callErr)))
			c.Result.Usage = append(c.Result.Usage, cloneUsage(reply.Usage))
			if callErr != nil {
				// The call has returned and budget.Model has already attempted
				// settlement. Persist its terminal outcome, rather than presenting
				// an admission denial as a recoverable in-flight model request.
				result, err = stopWithError(ctx, c.Result, fmt.Errorf("model call %d: %w", c.Result.ModelCalls, callErr))
				c.Result, c.Failure = result, failure(err)
				if checkpointErr := l.publishContinuation(ctx, &c, PhaseDone); checkpointErr != nil {
					err = errors.Join(err, checkpointErr)
				}
				return result, err
			}
			message := Message{Role: RoleAssistant, Content: reply.Content, ToolCalls: append([]ToolCall(nil), reply.ToolCalls...)}
			c.Result.Messages = append(c.Result.Messages, message)
			// A usable final response still cannot complete after cancellation. Keep
			// the observed reply/usage in Result, as the non-checkpointed loop does.
			if err := l.checkContext(ctx, "after_model"); err != nil {
				return stopWithError(ctx, c.Result, err)
			}
			if finalOnly && len(message.ToolCalls) > 0 {
				return stopWithError(ctx, c.Result, fmt.Errorf("%w: tools disabled for final response", ErrProtocol))
			}
			switch reply.Finish {
			case FinishStop:
				if len(message.ToolCalls) != 0 {
					return stopWithError(ctx, c.Result, fmt.Errorf("%w: stop with tool calls", ErrProtocol))
				}
				c.Result.Reason = ExitCompleted
				if err := l.publishContinuation(ctx, &c, PhaseDone); err != nil {
					return stopWithError(ctx, c.Result, err)
				}
				return c.Result, nil
			case FinishLength:
				return stopWithError(ctx, c.Result, ErrOutputTruncated)
			case FinishToolCalls:
				if len(message.ToolCalls) == 0 {
					return stopWithError(ctx, c.Result, fmt.Errorf("%w: tool_calls without calls", ErrProtocol))
				}
			default:
				return stopWithError(ctx, c.Result, fmt.Errorf("%w: unsupported finish reason %q", ErrProtocol, reply.Finish))
			}
			seen, historyErr := validateHistory(c.Result.Messages[:len(c.Result.Messages)-1])
			if historyErr != nil {
				return stopWithError(ctx, c.Result, historyErr)
			}
			if err := validateCallIDs(message.ToolCalls, seen); err != nil {
				return stopWithError(ctx, c.Result, fmt.Errorf("%w: %v", ErrProtocol, err))
			}
			c.Pending, c.NextTool = append([]ToolCall(nil), message.ToolCalls...), 0
			if len(c.Pending) > c.Limits.MaxToolCalls-c.Result.ToolCalls {
				c.Result.Reason = ExitLimitReached
				if err := l.publishContinuation(ctx, &c, PhaseDone); err != nil {
					return stopWithError(ctx, c.Result, err)
				}
				return c.Result, nil
			}
			if err := l.publishContinuation(ctx, &c, PhaseToolsReady); err != nil {
				return stopWithError(ctx, c.Result, err)
			}
			if err := l.checkContext(ctx, "after_model"); err != nil {
				return stopWithError(ctx, c.Result, err)
			}
		}
		if c.NextTool >= len(c.Pending) {
			return stopWithError(ctx, c.Result, fmt.Errorf("%w: missing pending tool", ErrInvalidInput))
		}
		if len(c.Pending)-c.NextTool > c.Limits.MaxToolCalls-c.Result.ToolCalls {
			c.Result.Reason = ExitLimitReached
			if err := l.publishContinuation(ctx, &c, PhaseDone); err != nil {
				return stopWithError(ctx, c.Result, err)
			}
			return c.Result, nil
		}
		call := c.Pending[c.NextTool]
		if err := l.checkContext(ctx, "before_tool"); err != nil {
			return stopWithError(ctx, c.Result, err)
		}
		c.Result.ToolCalls++
		if err := l.publishContinuation(ctx, &c, PhaseToolInFlight); err != nil {
			return stopWithError(ctx, c.Result, err)
		}
		toolCtx, toolSpan, e := trace.Start(ctx, "tool_call", ToolInput{Call: call, Executed: allowed[call.Name]})
		if e != nil {
			return stopWithError(ctx, c.Result, e)
		}
		var output ToolResult
		var execErr error
		if !allowed[call.Name] {
			output = ToolResult{Content: fmt.Sprintf("unknown tool %q; use an advertised tool", call.Name), IsError: true}
			if l.replayUnknown != nil {
				execErr = l.replayUnknown(call, output)
			}
		} else {
			output, execErr = l.Executor.Execute(toolCtx, call)
		}
		execErr = errors.Join(execErr, toolSpan.End(ToolOutput{Result: output, Failure: failure(execErr), ContextError: contextFailure(ctx)}, trace.Categorize(execErr, "tool")))
		if execErr != nil {
			output.IsError = true
			if output.Content != "" {
				output.Content += "\n"
			}
			output.Content += "tool execution failed: " + execErr.Error()
		}
		c.Result.Messages = append(c.Result.Messages, Message{Role: RoleTool, Content: output.Content, ToolCallID: call.ID, IsError: output.IsError})
		c.NextTool++
		nextPhase := PhaseToolsReady
		if c.NextTool == len(c.Pending) {
			c.Pending, c.NextTool, nextPhase = nil, 0, PhaseModelReady
		}
		if execErr != nil {
			result, err = stopWithError(ctx, c.Result, fmt.Errorf("tool %s (%s): %w", call.Name, call.ID, toolTraceError(execErr)))
			c.Result, c.Failure = result, failure(err)
			if checkpointErr := l.publishContinuation(ctx, &c, PhaseDone); checkpointErr != nil {
				err = errors.Join(err, checkpointErr)
			}
			return result, err
		}
		if err := l.publishContinuation(ctx, &c, nextPhase); err != nil {
			return stopWithError(ctx, c.Result, err)
		}
		if err := l.checkContext(ctx, "after_tool"); err != nil {
			return stopWithError(ctx, c.Result, err)
		}
	}
}
