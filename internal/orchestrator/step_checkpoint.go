package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/dist/store"
)

// TurnStepPayload is stored in session_events.payload_json for each durably
// committed [Assistant(tool_calls) + ToolResult_1..k] turn so a takeover worker
// can reconstruct exact conversation history + workspace snapshot after SIGKILL.
type TurnStepPayload struct {
	Assistant   agent.Message   `json:"assistant"`
	ToolResults []agent.Message `json:"tool_results"`
}

// StepCheckpointer bridges agent.Loop's Model & ToolExecutor with object-before-log
// CAS workspace snapshotting and epoch-fenced MySQL session_events commits.
type StepCheckpointer struct {
	store           *store.Store
	casStore        *cas.LocalFSStore
	csID            string
	repoID          string
	epoch           int64
	workDir         string
	onProgress      func()
	onStepCommitted func(repoID string, epoch int64, seq int, snapSHA string)

	mu              sync.Mutex
	nextSeq         int
	prevHash        string
	pendingAssist   *agent.Message
	pendingCallIDs  map[string]bool
	collectedTools  []agent.Message
}

func NewStepCheckpointer(
	st *store.Store,
	casStore *cas.LocalFSStore,
	csID, repoID string,
	epoch int64,
	workDir string,
	lastSeq int,
	lastEventHash string,
	onProgress func(),
	onStepCommitted func(repoID string, epoch int64, seq int, snapSHA string),
) *StepCheckpointer {
	return &StepCheckpointer{
		store:           st,
		casStore:        casStore,
		csID:            csID,
		repoID:          repoID,
		epoch:           epoch,
		workDir:         workDir,
		nextSeq:         lastSeq + 1,
		prevHash:        lastEventHash,
		onProgress:      onProgress,
		onStepCommitted: onStepCommitted,
	}
}

func (sc *StepCheckpointer) WrapModel(inner agent.Model) agent.Model {
	return &stepModelWrapper{sc: sc, inner: inner}
}

func (sc *StepCheckpointer) WrapExecutor(inner agent.ToolExecutor) agent.ToolExecutor {
	return &stepExecutorWrapper{sc: sc, inner: inner}
}

type stepModelWrapper struct {
	sc    *StepCheckpointer
	inner agent.Model
}

func (w *stepModelWrapper) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	if w.sc.onProgress != nil {
		w.sc.onProgress()
	}
	reply, err := w.inner.Complete(ctx, messages, tools)
	if err != nil {
		return reply, err
	}
	if w.sc.onProgress != nil {
		w.sc.onProgress()
	}
	if len(reply.ToolCalls) > 0 {
		w.sc.mu.Lock()
		assist := agent.Message{
			Role:      agent.RoleAssistant,
			Content:   reply.Content,
			ToolCalls: append([]agent.ToolCall(nil), reply.ToolCalls...),
		}
		w.sc.pendingAssist = &assist
		w.sc.pendingCallIDs = make(map[string]bool, len(reply.ToolCalls))
		for _, tc := range reply.ToolCalls {
			w.sc.pendingCallIDs[tc.ID] = true
		}
		w.sc.collectedTools = nil
		w.sc.mu.Unlock()
	}
	return reply, nil
}

type stepExecutorWrapper struct {
	sc    *StepCheckpointer
	inner agent.ToolExecutor
}

func (w *stepExecutorWrapper) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if w.sc.onProgress != nil {
		w.sc.onProgress()
	}
	res, err := w.inner.Execute(ctx, call)
	if err != nil {
		return res, err
	}
	if w.sc.onProgress != nil {
		w.sc.onProgress()
	}

	// Collect tool result and commit a durable turn checkpoint once the entire
	// assistant tool-call batch finishes (guarantees zero orphaned tool calls!).
	w.sc.mu.Lock()
	if w.sc.pendingAssist == nil {
		w.sc.mu.Unlock()
		return res, nil
	}
	w.sc.collectedTools = append(w.sc.collectedTools, agent.Message{
		Role:       agent.RoleTool,
		Content:    res.Content,
		ToolCallID: call.ID,
		IsError:    res.IsError,
	})
	delete(w.sc.pendingCallIDs, call.ID)
	if len(w.sc.pendingCallIDs) > 0 {
		w.sc.mu.Unlock()
		return res, nil
	}
	payload := TurnStepPayload{
		Assistant:   *w.sc.pendingAssist,
		ToolResults: append([]agent.Message(nil), w.sc.collectedTools...),
	}
	seq := w.sc.nextSeq
	prevHash := w.sc.prevHash
	w.sc.pendingAssist = nil
	w.sc.collectedTools = nil
	w.sc.mu.Unlock()

	if w.sc.store == nil {
		return res, nil
	}

	// 1. Object BEFORE log: persist workspace snapshot into shared local CAS first!
	snapSHA, snapErr := w.sc.casStore.PutWorkspace(ctx, w.sc.workDir)
	if snapErr != nil {
		return res, fmt.Errorf("checkpoint CAS PutWorkspace(seq=%d): %w", seq, snapErr)
	}
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return res, err
	}

	// 2. Commit epoch-fenced, hash-chained SessionEvent into MySQL!
	committed, commitErr := w.sc.store.AppendSessionEvent(ctx, store.SessionEventRow{
		ChangeSetID:  w.sc.csID,
		RepoID:       w.sc.repoID,
		Seq:          seq,
		Epoch:        w.sc.epoch,
		Kind:         "turn_step",
		SnapshotHash: snapSHA,
		PayloadJSON:  string(rawPayload),
		PrevHash:     prevHash,
	})
	if commitErr != nil {
		if errors.Is(commitErr, store.ErrOwnershipLost) {
			return res, fmt.Errorf("%w: session event seq=%d rejected", ErrStaleEpoch, seq)
		}
		return res, fmt.Errorf("append session event seq=%d: %w", seq, commitErr)
	}

	w.sc.mu.Lock()
	w.sc.nextSeq = committed.Seq + 1
	w.sc.prevHash = committed.EventHash
	w.sc.mu.Unlock()

	if w.sc.onStepCommitted != nil {
		w.sc.onStepCommitted(w.sc.repoID, w.sc.epoch, committed.Seq, committed.SnapshotHash)
	}
	return res, nil
}

// ReconstructMessagesFromSessionEvents replays committed MySQL session_events
// into valid [Assistant, Tool...] message turns and returns the latest committed
// seq, event hash, and workspace CAS snapshot hash for step-level crash resume.
func ReconstructMessagesFromSessionEvents(events []store.SessionEventRow) (turns []agent.Message, lastSeq int, lastHash string, lastSnapSHA string, err error) {
	for _, ev := range events {
		lastSeq = ev.Seq
		lastHash = ev.EventHash
		if ev.SnapshotHash != "" {
			lastSnapSHA = ev.SnapshotHash
		}
		if ev.Kind != "turn_step" {
			continue
		}
		var payload TurnStepPayload
		if uErr := json.Unmarshal([]byte(ev.PayloadJSON), &payload); uErr != nil {
			return nil, 0, "", "", fmt.Errorf("decode session event seq=%d: %w", ev.Seq, uErr)
		}
		turns = append(turns, payload.Assistant)
		turns = append(turns, payload.ToolResults...)
	}
	return turns, lastSeq, lastHash, lastSnapSHA, nil
}
