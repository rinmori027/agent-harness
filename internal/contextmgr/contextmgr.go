// Package contextmgr manages per-repo Agent session context:
//   - Append-only hash-chained SessionEvent log with deterministic projection
//   - Large tool output offloading (>4 KiB) to cas.BlobStore with structured
//     diagnostic summary + read_artifact(sha, offset, limit, grep) handle
//   - Safe-turn-boundary watermark compaction (never splitting tool_call and
//     tool_result pairs, preserving stable prefix between compactions)
package contextmgr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/gate"
)

const (
	ToolReadArtifact             = "read_artifact"
	DefaultOffloadThresholdBytes = 4 * 1024
	DefaultHeadBytes             = 1024
	DefaultTailBytes             = 1024
	DefaultMaxWindowTokens       = 32000
	DefaultWatermarkRatio        = 0.70
	DefaultKeepRecentTurns       = 2
	DefaultReadArtifactLimit     = 4096
	MaxReadArtifactLimit         = 16384
)

// Summarizer optionally produces a structured model-generated checkpoint
// summary over older compacted turns. When nil or on error, Manager falls back
// cleanly to deterministic rule-based summarization.
type Summarizer func(ctx context.Context, compacted []agent.Message, modifiedFiles, artifactSHAs []string) (string, error)

// Config controls CAS offloading and safe-boundary checkpoint compaction.
type Config struct {
	Blobs                 cas.BlobStore
	OffloadThresholdBytes int
	HeadBytes             int
	TailBytes             int
	MaxWindowTokens       int
	WatermarkRatio        float64
	KeepRecentTurns       int
	Summarizer            Summarizer
}

// EventKind categorizes entries in the append-only session event stream.
type EventKind string

const (
	KindSystem     EventKind = "system"
	KindUser       EventKind = "user"
	KindAssistant  EventKind = "assistant"
	KindToolResult EventKind = "tool_result"
	KindCompaction EventKind = "compaction"
)

// CompactionCheckpoint captures a deterministic summary of older turns so
// historical events remain append-only while projected model context resets cleanly.
type CompactionCheckpoint struct {
	CompactedThroughIndex int      `json:"compacted_through_index"`
	Summary               string   `json:"summary"`
	ModifiedFiles         []string `json:"modified_files,omitempty"`
	ArtifactSHAs          []string `json:"artifact_shas,omitempty"`
}

// SessionEvent is one immutable hash-chained record in a repo's event log.
type SessionEvent struct {
	Seq          int                   `json:"seq"`
	Kind         EventKind             `json:"kind"`
	Message      agent.Message         `json:"message"`
	ArtifactSHAs []string              `json:"artifact_shas,omitempty"`
	Checkpoint   *CompactionCheckpoint `json:"checkpoint,omitempty"`
	PrevHash     string                `json:"prev_hash"`
	EventHash    string                `json:"event_hash"`
}

// Stats reports offloading and compaction activity for ablation measurement (E5).
type Stats struct {
	OffloadedOutputs int
	OffloadedBytes   int64
	RetainedBytes    int64
	Compactions      int
	ArtifactReads    int
}

// Manager owns one repository session's offloading and compaction state.
type Manager struct {
	cfg Config

	mu               sync.Mutex
	events           []SessionEvent
	activeCheckpoint *CompactionCheckpoint
	artifactSet      map[string]bool
	modifiedFiles    map[string]bool
	stats            Stats
}

// New creates a Manager with sensible defaults.
func New(cfg Config) *Manager {
	if cfg.OffloadThresholdBytes <= 0 {
		cfg.OffloadThresholdBytes = DefaultOffloadThresholdBytes
	}
	if cfg.HeadBytes <= 0 {
		cfg.HeadBytes = DefaultHeadBytes
	}
	if cfg.TailBytes <= 0 {
		cfg.TailBytes = DefaultTailBytes
	}
	if cfg.MaxWindowTokens <= 0 {
		cfg.MaxWindowTokens = DefaultMaxWindowTokens
	}
	if cfg.WatermarkRatio <= 0 || cfg.WatermarkRatio >= 1 {
		cfg.WatermarkRatio = DefaultWatermarkRatio
	}
	if cfg.KeepRecentTurns <= 0 {
		cfg.KeepRecentTurns = DefaultKeepRecentTurns
	}
	return &Manager{
		cfg:           cfg,
		artifactSet:   make(map[string]bool),
		modifiedFiles: make(map[string]bool),
	}
}

// Restore reconstructs a Manager from a persisted SessionEvent slice, verifying
// the full SHA-256 hash chain so crash recovery produces byte-identical context.
func Restore(cfg Config, events []SessionEvent) (*Manager, error) {
	m := New(cfg)
	prevHash := ""
	for i, ev := range events {
		if ev.Seq != i+1 {
			return nil, fmt.Errorf("session event seq gap at index %d: got %d want %d", i, ev.Seq, i+1)
		}
		if ev.PrevHash != prevHash {
			return nil, fmt.Errorf("session event %d prev_hash mismatch", ev.Seq)
		}
		wantHash := computeEventHash(ev)
		if ev.EventHash != wantHash {
			return nil, fmt.Errorf("session event %d hash mismatch", ev.Seq)
		}
		prevHash = ev.EventHash
		for _, sha := range ev.ArtifactSHAs {
			m.artifactSet[sha] = true
		}
		if ev.Checkpoint != nil {
			cp := *ev.Checkpoint
			m.activeCheckpoint = &cp
			for _, f := range cp.ModifiedFiles {
				m.modifiedFiles[f] = true
			}
		}
		m.events = append(m.events, ev)
	}
	return m, nil
}

// AppendEvent appends an immutable hash-chained event to the session log.
func (m *Manager) AppendEvent(kind EventKind, msg agent.Message, artifactSHAs []string, cp *CompactionCheckpoint) SessionEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	prevHash := ""
	if len(m.events) > 0 {
		prevHash = m.events[len(m.events)-1].EventHash
	}
	ev := SessionEvent{
		Seq:          len(m.events) + 1,
		Kind:         kind,
		Message:      cloneMsg(msg),
		ArtifactSHAs: slices.Clone(artifactSHAs),
		PrevHash:     prevHash,
	}
	if cp != nil {
		cpCopy := *cp
		cpCopy.ModifiedFiles = slices.Clone(cp.ModifiedFiles)
		cpCopy.ArtifactSHAs = slices.Clone(cp.ArtifactSHAs)
		ev.Checkpoint = &cpCopy
		m.activeCheckpoint = &cpCopy
	}
	for _, sha := range artifactSHAs {
		m.artifactSet[sha] = true
	}
	ev.EventHash = computeEventHash(ev)
	m.events = append(m.events, ev)
	return ev
}

// Events returns a copy of the append-only event stream.
func (m *Manager) Events() []SessionEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]SessionEvent, len(m.events))
	copy(out, m.events)
	return out
}

// LiveArtifacts returns all CAS blob SHAs referenced by this session (for CAS GC).
func (m *Manager) LiveArtifacts() map[string]bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]bool, len(m.artifactSet))
	for k, v := range m.artifactSet {
		out[k] = v
	}
	return out
}

// Stats returns accumulated offloading/compaction counters.
func (m *Manager) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stats
}

// RecordModifiedFile tracks files touched by the Agent so CompactionCheckpoints
// retain accurate edit memory.
func (m *Manager) RecordModifiedFile(relPath string) {
	relPath = strings.TrimSpace(relPath)
	if relPath == "" {
		return
	}
	m.mu.Lock()
	m.modifiedFiles[relPath] = true
	m.mu.Unlock()
}

// BuildSystemPrefix constructs a deterministic, cache-friendly system prompt
// prefix combining base instructions, upstream migration contract, and exact
// downstream affected call sites.
func BuildSystemPrefix(basePrompt, repoID, migrationContract string, callSites []string) string {
	var b strings.Builder
	b.WriteString(strings.TrimSpace(basePrompt))
	if repoID != "" {
		fmt.Fprintf(&b, "\n\nTarget repository: %s", repoID)
	}
	if strings.TrimSpace(migrationContract) != "" {
		b.WriteString("\n\nUpstream Migration Contract:\n")
		b.WriteString(strings.TrimSpace(migrationContract))
	}
	if len(callSites) > 0 {
		sorted := slices.Clone(callSites)
		slices.Sort(sorted)
		b.WriteString("\n\nKnown Affected Call Sites:\n")
		for _, cs := range sorted {
			fmt.Fprintf(&b, "- %s\n", cs)
		}
	}
	return b.String()
}

// OffloadToolOutput checks rawOutput against OffloadThresholdBytes. When larger
// (and Blobs is configured), the full output is stored in CAS and replaced with
// extracted structured diagnostics + head/tail preview + a read_artifact handle.
func (m *Manager) OffloadToolOutput(ctx context.Context, toolName, rawOutput string) (string, string, bool, error) {
	if m.cfg.Blobs == nil || len(rawOutput) <= m.cfg.OffloadThresholdBytes {
		return rawOutput, "", false, nil
	}
	sha, err := m.cfg.Blobs.PutBlob(ctx, []byte(rawOutput))
	if err != nil {
		return "", "", false, fmt.Errorf("offload %s output to CAS: %w", toolName, err)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "[Tool %s output offloaded to CAS: %d bytes, artifact_sha=%s]\n", toolName, len(rawOutput), sha)

	// Include extracted Go diagnostics when present so the Agent often needs 0 extra reads.
	diags := gate.ParseGoDiagnostics("go_check", []byte(rawOutput), nil, "")
	if len(diags) > 0 {
		b.WriteString(gate.FormatFeedback(diags, 8))
		b.WriteByte('\n')
	}

	headLen := min(m.cfg.HeadBytes, len(rawOutput))
	tailLen := min(m.cfg.TailBytes, len(rawOutput)-headLen)
	b.WriteString("--- HEAD ---\n")
	b.WriteString(rawOutput[:headLen])
	if !strings.HasSuffix(rawOutput[:headLen], "\n") {
		b.WriteByte('\n')
	}
	if tailLen > 0 {
		fmt.Fprintf(&b, "... (%d bytes omitted; call %s(sha=%q, offset=..., limit=..., grep=...) to inspect) ...\n",
			len(rawOutput)-headLen-tailLen, ToolReadArtifact, sha)
		b.WriteString("--- TAIL ---\n")
		b.WriteString(rawOutput[len(rawOutput)-tailLen:])
	}

	compact := b.String()
	m.mu.Lock()
	m.artifactSet[sha] = true
	m.stats.OffloadedOutputs++
	m.stats.OffloadedBytes += int64(len(rawOutput))
	m.stats.RetainedBytes += int64(len(compact))
	m.mu.Unlock()
	return compact, sha, true, nil
}

// ReadArtifact serves on-demand slices or literal grep matches from a CAS blob.
func (m *Manager) ReadArtifact(ctx context.Context, sha string, offset, limit int, grep string) (string, error) {
	if m.cfg.Blobs == nil {
		return "", errors.New("CAS blob store not configured")
	}
	if offset < 0 {
		return "", errors.New("offset must be non-negative")
	}
	if limit <= 0 {
		limit = DefaultReadArtifactLimit
	}
	if limit > MaxReadArtifactLimit {
		limit = MaxReadArtifactLimit
	}
	raw, err := m.cfg.Blobs.GetBlob(ctx, strings.TrimSpace(sha))
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	m.stats.ArtifactReads++
	m.mu.Unlock()

	content := string(raw)
	if grep != "" {
		var matched []string
		for idx, line := range strings.Split(content, "\n") {
			if strings.Contains(line, grep) {
				matched = append(matched, fmt.Sprintf("%d: %s", idx+1, line))
			}
		}
		joined := strings.Join(matched, "\n")
		if offset >= len(joined) {
			return fmt.Sprintf("[artifact %s grep=%q matches=%d offset=%d (EOF)]", sha[:12], grep, len(matched), offset), nil
		}
		end := min(len(joined), offset+limit)
		return fmt.Sprintf("[artifact %s grep=%q matches=%d bytes=%d..%d/%d]\n%s",
			sha[:12], grep, len(matched), offset, end, len(joined), joined[offset:end]), nil
	}

	if offset >= len(content) {
		return fmt.Sprintf("[artifact %s total_bytes=%d offset=%d (EOF)]", sha[:12], len(content), offset), nil
	}
	end := min(len(content), offset+limit)
	return fmt.Sprintf("[artifact %s bytes=%d..%d/%d]\n%s",
		sha[:12], offset, end, len(content), content[offset:end]), nil
}

// EstimateTokens computes a deterministic token estimate (~4 bytes/token + per-message framing).
func EstimateTokens(messages []agent.Message) int {
	total := 0
	for _, msg := range messages {
		total += 12 + (len(msg.Content)+3)/4
		for _, tc := range msg.ToolCalls {
			total += 16 + (len(tc.Name)+len(tc.Arguments)+3)/4
		}
	}
	return total
}

// ActiveCheckpoint returns a copy of the latest compaction checkpoint so the
// workflow journal can persist it atomically with NodeCheckpointed.
func (m *Manager) ActiveCheckpoint() *CompactionCheckpoint {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.activeCheckpoint == nil {
		return nil
	}
	cp := *m.activeCheckpoint
	cp.ModifiedFiles = slices.Clone(cp.ModifiedFiles)
	cp.ArtifactSHAs = slices.Clone(cp.ArtifactSHAs)
	return &cp
}

// RestoreCheckpoint restores a previously persisted CompactionCheckpoint from
// the workflow journal so post-crash model projection is byte-identical.
func (m *Manager) RestoreCheckpoint(cp *CompactionCheckpoint) {
	if cp == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cpCopy := *cp
	cpCopy.ModifiedFiles = slices.Clone(cp.ModifiedFiles)
	cpCopy.ArtifactSHAs = slices.Clone(cp.ArtifactSHAs)
	m.activeCheckpoint = &cpCopy
	for _, f := range cpCopy.ModifiedFiles {
		m.modifiedFiles[f] = true
	}
	for _, sha := range cpCopy.ArtifactSHAs {
		m.artifactSet[sha] = true
	}
}

// ProjectForModel projects the full message history into the bounded context
// window sent to the LLM. Between compactions, the projected prefix is strictly
// unchanged (maximizing KV Prefix-Cache hits). When projected tokens reach
// MaxWindowTokens * WatermarkRatio, a new CompactionCheckpoint is created at a
// safe turn boundary that never splits assistant tool_calls from tool results.
func (m *Manager) ProjectForModel(fullHistory []agent.Message) ([]agent.Message, bool) {
	return m.ProjectForModelContext(context.Background(), fullHistory)
}

// ProjectForModelContext behaves like ProjectForModel while forwarding ctx to
// Config.Summarizer when model-assisted compaction is enabled.
func (m *Manager) ProjectForModelContext(ctx context.Context, fullHistory []agent.Message) ([]agent.Message, bool) {
	m.mu.Lock()
	cp := m.activeCheckpoint
	m.mu.Unlock()

	projected := applyCheckpoint(fullHistory, cp)
	threshold := int(float64(m.cfg.MaxWindowTokens) * m.cfg.WatermarkRatio)
	if EstimateTokens(projected) < threshold {
		return projected, false
	}

	// Locate safe turn units after the fixed system prefix.
	prefixEnd := 0
	for prefixEnd < len(fullHistory) && fullHistory[prefixEnd].Role == agent.RoleSystem {
		prefixEnd++
	}
	turns := groupSafeTurns(fullHistory, prefixEnd)
	if len(turns) <= m.cfg.KeepRecentTurns {
		return projected, false
	}

	cutoffTurnIdx := len(turns) - m.cfg.KeepRecentTurns - 1
	compactEnd := turns[cutoffTurnIdx].end // inclusive index in fullHistory

	// Never regress an existing checkpoint.
	if cp != nil && compactEnd <= cp.CompactedThroughIndex {
		return projected, false
	}

	newCP := m.buildCheckpoint(ctx, fullHistory, prefixEnd, compactEnd)
	m.AppendEvent(KindCompaction, checkpointMessage(newCP), newCP.ArtifactSHAs, &newCP)
	m.mu.Lock()
	m.stats.Compactions++
	m.mu.Unlock()

	return applyCheckpoint(fullHistory, &newCP), true
}

// ProjectEvents reconstructs the exact model message sequence from persisted
// SessionEvents (verifying byte-identical crash recovery).
func (m *Manager) ProjectEvents() []agent.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	var full []agent.Message
	var latestCP *CompactionCheckpoint
	for _, ev := range m.events {
		if ev.Kind == KindCompaction && ev.Checkpoint != nil {
			cp := *ev.Checkpoint
			latestCP = &cp
			continue
		}
		full = append(full, cloneMsg(ev.Message))
	}
	return applyCheckpoint(full, latestCP)
}

type turnSpan struct {
	start int // inclusive
	end   int // inclusive
}

// groupSafeTurns partitions fullHistory[start:] into atomic turns that NEVER
// split an assistant tool-call message from its subsequent RoleTool responses.
func groupSafeTurns(msgs []agent.Message, start int) []turnSpan {
	var turns []turnSpan
	i := start
	for i < len(msgs) {
		msg := msgs[i]
		if msg.Role == agent.RoleAssistant && len(msg.ToolCalls) > 0 {
			j := i + 1
			for j < len(msgs) && msgs[j].Role == agent.RoleTool {
				j++
			}
			turns = append(turns, turnSpan{start: i, end: j - 1})
			i = j
			continue
		}
		turns = append(turns, turnSpan{start: i, end: i})
		i++
	}
	return turns
}

func (m *Manager) buildCheckpoint(ctx context.Context, fullHistory []agent.Message, prefixEnd, compactEnd int) CompactionCheckpoint {
	m.mu.Lock()
	files := make([]string, 0, len(m.modifiedFiles))
	for f := range m.modifiedFiles {
		files = append(files, f)
	}
	artifacts := make([]string, 0, len(m.artifactSet))
	for sha := range m.artifactSet {
		artifacts = append(artifacts, sha)
	}
	m.mu.Unlock()
	slices.Sort(files)
	slices.Sort(artifacts)

	if m.cfg.Summarizer != nil && prefixEnd <= compactEnd && compactEnd < len(fullHistory) {
		if modelSummary, err := m.cfg.Summarizer(ctx, fullHistory[prefixEnd:compactEnd+1], files, artifacts); err == nil && strings.TrimSpace(modelSummary) != "" {
			return CompactionCheckpoint{
				CompactedThroughIndex: compactEnd,
				Summary:               fmt.Sprintf("Compaction Checkpoint (messages %d..%d):\n%s", prefixEnd, compactEnd, strings.TrimSpace(modelSummary)),
				ModifiedFiles:         files,
				ArtifactSHAs:          artifacts,
			}
		}
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Compaction Checkpoint (summarizing messages %d..%d):\n", prefixEnd, compactEnd)
	if len(files) > 0 {
		fmt.Fprintf(&b, "- Modified files: %s\n", strings.Join(files, ", "))
	}
	if len(artifacts) > 0 {
		short := make([]string, 0, len(artifacts))
		for _, sha := range artifacts {
			if len(sha) >= 12 {
				short = append(short, sha)
			}
		}
		fmt.Fprintf(&b, "- Available CAS artifacts (use %s): %s\n", ToolReadArtifact, strings.Join(short, ", "))
	}

	// Capture high-signal milestones from compacted messages (assistant decisions & errors).
	var highlights []string
	for i := prefixEnd; i <= compactEnd && i < len(fullHistory); i++ {
		msg := fullHistory[i]
		switch msg.Role {
		case agent.RoleAssistant:
			if len(msg.ToolCalls) > 0 {
				names := make([]string, 0, len(msg.ToolCalls))
				for _, tc := range msg.ToolCalls {
					names = append(names, tc.Name)
				}
				highlights = append(highlights, fmt.Sprintf("assistant called [%s]", strings.Join(names, ", ")))
			} else if s := strings.TrimSpace(msg.Content); s != "" {
				highlights = append(highlights, "assistant: "+truncateLine(s, 140))
			}
		case agent.RoleTool:
			if msg.IsError {
				highlights = append(highlights, "tool_error: "+truncateLine(msg.Content, 160))
			}
		case agent.RoleUser:
			if i == prefixEnd {
				highlights = append(highlights, "task: "+truncateLine(msg.Content, 180))
			}
		}
	}
	if len(highlights) > 12 {
		highlights = append(highlights[:4], highlights[len(highlights)-8:]...)
	}
	if len(highlights) > 0 {
		b.WriteString("- History highlights:\n")
		for _, h := range highlights {
			fmt.Fprintf(&b, "  * %s\n", h)
		}
	}

	return CompactionCheckpoint{
		CompactedThroughIndex: compactEnd,
		Summary:               b.String(),
		ModifiedFiles:         files,
		ArtifactSHAs:          artifacts,
	}
}

func applyCheckpoint(fullHistory []agent.Message, cp *CompactionCheckpoint) []agent.Message {
	if cp == nil {
		out := make([]agent.Message, len(fullHistory))
		for i := range fullHistory {
			out[i] = cloneMsg(fullHistory[i])
		}
		return out
	}
	prefixEnd := 0
	for prefixEnd < len(fullHistory) && fullHistory[prefixEnd].Role == agent.RoleSystem {
		prefixEnd++
	}
	var out []agent.Message
	for i := 0; i < prefixEnd; i++ {
		out = append(out, cloneMsg(fullHistory[i]))
	}
	out = append(out, checkpointMessage(*cp))
	nextIdx := cp.CompactedThroughIndex + 1
	if nextIdx < prefixEnd {
		nextIdx = prefixEnd
	}
	for i := nextIdx; i < len(fullHistory); i++ {
		out = append(out, cloneMsg(fullHistory[i]))
	}
	return out
}

func checkpointMessage(cp CompactionCheckpoint) agent.Message {
	return agent.Message{
		Role:    agent.RoleUser,
		Content: cp.Summary,
	}
}

// ReadArtifactToolSpec returns the agent.ToolSpec for on-demand CAS artifact reads.
func ReadArtifactToolSpec() agent.ToolSpec {
	params, _ := json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"sha":    map[string]any{"type": "string", "description": "64-char SHA-256 CAS artifact hash"},
			"offset": map[string]any{"type": "integer", "minimum": 0},
			"limit":  map[string]any{"type": "integer", "minimum": 1, "maximum": MaxReadArtifactLimit},
			"grep":   map[string]any{"type": "string", "description": "Optional literal substring filter"},
		},
		"required":             []string{"sha"},
		"additionalProperties": false,
	})
	return agent.ToolSpec{
		Name:        ToolReadArtifact,
		Description: "Read a slice or grep matches from a CAS-offloaded large tool output artifact.",
		Parameters:  params,
	}
}

// ManagedExecutor wraps an agent.ToolExecutor to add read_artifact support,
// automatic >4 KiB CAS offloading, and modified-file tracking.
type ManagedExecutor struct {
	Manager *Manager
	Inner   agent.ToolExecutor
}

var _ agent.ToolExecutor = (*ManagedExecutor)(nil)

func (e *ManagedExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if call.Name == ToolReadArtifact {
		var args struct {
			SHA    string `json:"sha"`
			Offset int    `json:"offset"`
			Limit  int    `json:"limit"`
			Grep   string `json:"grep"`
		}
		if err := json.Unmarshal([]byte(call.Arguments), &args); err != nil || strings.TrimSpace(args.SHA) == "" {
			return agent.ToolResult{Content: "invalid read_artifact arguments: sha is required", IsError: true}, nil
		}
		out, err := e.Manager.ReadArtifact(ctx, args.SHA, args.Offset, args.Limit, args.Grep)
		if err != nil {
			return agent.ToolResult{Content: err.Error(), IsError: true}, nil
		}
		return agent.ToolResult{Content: out}, nil
	}

	if call.Name == "replace_text" {
		var args struct {
			Path string `json:"path"`
		}
		if json.Unmarshal([]byte(call.Arguments), &args) == nil && args.Path != "" {
			e.Manager.RecordModifiedFile(args.Path)
		}
	}

	res, err := e.Inner.Execute(ctx, call)
	if err != nil {
		return res, err
	}
	compact, _, offloaded, offErr := e.Manager.OffloadToolOutput(ctx, call.Name, res.Content)
	if offErr != nil {
		return res, offErr
	}
	if offloaded {
		res.Content = compact
	}
	return res, nil
}

// ManagedModel wraps an agent.Model to project history through Manager (applying
// safe-boundary watermark compaction without mutating agent.Loop's raw history).
type ManagedModel struct {
	Manager *Manager
	Inner   agent.Model
}

var _ agent.Model = (*ManagedModel)(nil)

func (m *ManagedModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	projected, _ := m.Manager.ProjectForModelContext(ctx, messages)
	return m.Inner.Complete(ctx, projected, tools)
}

func computeEventHash(ev SessionEvent) string {
	copyEv := ev
	copyEv.EventHash = ""
	raw, _ := json.Marshal(copyEv)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func cloneMsg(m agent.Message) agent.Message {
	c := m
	c.ToolCalls = slices.Clone(m.ToolCalls)
	return c
}

func truncateLine(s string, maxLen int) string {
	s = strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
