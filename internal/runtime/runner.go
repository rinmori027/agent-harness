package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/contextmgr"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/workflow"
)

const (
	toolReportUpstreamGap = "report_upstream_gap"
	toolReportSpecGap     = "report_spec_gap"
)

// NodeOutcome is the terminal result produced by NodeRunner for one attempt.
type NodeOutcome struct {
	EvidenceKind, BehaviorEvidenceRef string
	Status                            workflow.NodeStatus
	ArtifactID                        string
	EvidenceRef                       string
	Reason                            string
	GapKind                           string // "upstream_gap" | "spec_gap"
	Feedback                          string
	APIDigest                         string // exported-API digest of ArtifactID (speculation only)
	// EvidenceCovered / EvidenceMissing report the graded-mode coverage check
	// of a behavior impact (tests executed / did not execute what changed).
	EvidenceCovered   bool
	EvidenceMissing   bool
	FixedExamples     []string
	RiskTier          string
	EvidenceBundleRef string
	RepairPassRate    float64
	JudgePassRate     float64
	FreshSampleGap    float64 // RepairPassRate - JudgePassRate
	LLMCalls          int
	ToolCalls         int
	Rounds            int
	ContextStats      contextmgr.Stats
}

// nodeRunRequest carries the pinned inputs for one node attempt.
type nodeRunRequest struct {
	RepoID             string
	Attempt            int
	ReverifyOnly       bool
	BaselineDir        string
	InitialArtID       string // current active artifact (for reverify or incremental edit)
	ResumeWorkspaceCAS string // preserved workspace from prior blocked/failed attempt
	BaselinePassed     []gate.TestKey
	PinnedUpstreams    map[string]string // full transitive depID -> CAS snapshot digest
	PendingImpact      *workflow.ImpactSummary
	ResumeCP           *workflow.CheckpointRef
	LastGate           *workflow.GateSummary
	ReviewFeedback     string
	ProtectedPaths     []string
	FrozenTests        map[string]string
	FrozenFeedback     gate.FrozenFeedbackMode
	MigrationGuides    map[string]string // upstreamRepoID -> human guide
	ModelFactory       func(repoID string, attempt int) (agent.Model, error)
	CompactionModel    agent.Model // optional; used for model-assisted compaction summaries
	// Speculative marks an attempt pinned to at least one upstream's published
	// interface / provisional artifact (compile-level gates only).
	Speculative bool
	SpecBasis   map[string]workflow.SpecPin
	// SpecMisses are upstreams whose final API differs from the interface this
	// node was speculatively built on (used to explain a failed confirmation).
	SpecMisses map[string]workflow.SpecPin
	// InterfaceFor lists agent-managed downstreams OUTSIDE the unit that may
	// start speculatively once this unit publishes its interface.
	InterfaceFor []string
}

func (c *Coordinator) buildMigrationContext(ctx context.Context, repoID, currentWorkDir string, upDirs map[string]string, guides map[string]string) (string, []string) {
	var b strings.Builder
	var allSites []string

	// Build temporary DAGs for live (and baseline-fallback) reference analysis.
	var baseSpecs, liveSpecs []graph.RepoSpec
	for _, id := range c.dag.TopoOrder {
		mr := c.repos[id]
		mode := graph.ModeAgentManaged
		if mr.Source.Kind == workflow.KindExternal {
			mode = graph.ModeExternal
		}
		baseSpecs = append(baseSpecs, graph.RepoSpec{ID: id, Dir: mr.BaselineDir, Mode: mode})
		liveDir := mr.BaselineDir
		if id == repoID {
			liveDir = currentWorkDir
		} else if d, ok := upDirs[id]; ok {
			liveDir = d
		}
		liveSpecs = append(liveSpecs, graph.RepoSpec{ID: id, Dir: liveDir, Mode: mode})
	}

	// Build a hybrid DAG with currentWorkDir + baseline upstreams as fallback when
	// currentWorkDir doesn't compile yet against breaking new upstreams.
	var hybridSpecs []graph.RepoSpec
	for _, sp := range baseSpecs {
		if sp.ID == repoID {
			sp.Dir = currentWorkDir
		}
		hybridSpecs = append(hybridSpecs, sp)
	}

	var refs *graph.RepoReferences
	if liveDAG, err := graph.BuildDAG(liveSpecs); err == nil {
		refs, _ = graph.AnalyzeReferences(ctx, liveDAG, repoID, true)
	}
	if refs == nil {
		if hybridDAG, err := graph.BuildDAG(hybridSpecs); err == nil {
			refs, _ = graph.AnalyzeReferences(ctx, hybridDAG, repoID, true)
		}
	}

	for _, upID := range sortedMapKeys(upDirs) {
		upNewDir := upDirs[upID]
		mr, ok := c.repos[upID]
		if !ok {
			continue
		}
		if g := strings.TrimSpace(guides[upID]); g != "" {
			fmt.Fprintf(&b, "### Upstream %s Migration Guide\n%s\n\n", upID, g)
		}
		oldSpec := graph.RepoSpec{ID: upID, Dir: mr.BaselineDir}
		newSpec := graph.RepoSpec{ID: upID, Dir: upNewDir}
		oldAPI, err1 := graph.ExtractModuleAPI(ctx, oldSpec, baseSpecs)
		newAPI, err2 := graph.ExtractModuleAPI(ctx, newSpec, liveSpecs)
		if err1 != nil || err2 != nil {
			continue
		}
		diff := graph.DiffModuleAPI(oldAPI, newAPI)
		if !diff.HasAnyChanges() {
			continue
		}
		fmt.Fprintf(&b, "### Upstream %s API & Constant Diff\n%s\n\n", upID, diff.FormatMigrationContract())

		if refs != nil {
			breaking := diff.BreakingKeys()
			for _, cs := range refs.CallSites {
				if cs.UpstreamRepo == upID && breaking[cs.SymbolKey] {
					allSites = append(allSites, fmt.Sprintf("%s:%d (%s)", cs.File, cs.Line, cs.SymbolKey))
				}
			}
		}
	}
	slices.Sort(allSites)
	allSites = slices.Compact(allSites)
	return strings.TrimSpace(b.String()), allSites
}

type gapAwareExecutor struct {
	inner agent.ToolExecutor
	onGap func(kind, reason string)
}

func (g *gapAwareExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if call.Name == toolReportUpstreamGap {
		var args struct {
			UpstreamRepo string `json:"upstream_repo"`
			Reason       string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(call.Arguments), &args); err != nil || strings.TrimSpace(args.Reason) == "" {
			return agent.ToolResult{Content: "upstream_repo and reason are required", IsError: true}, nil
		}
		msg := strings.TrimSpace(args.Reason)
		if args.UpstreamRepo != "" {
			msg = fmt.Sprintf("[%s] %s", args.UpstreamRepo, msg)
		}
		if g.onGap != nil {
			g.onGap("upstream_gap", msg)
		}
		return agent.ToolResult{Content: "Upstream gap recorded; stopping node for human resolution."}, nil
	}
	if call.Name == toolReportSpecGap {
		var args struct {
			ClauseID string `json:"clause_id"`
			Reason   string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(call.Arguments), &args); err != nil || strings.TrimSpace(args.Reason) == "" {
			return agent.ToolResult{Content: "reason is required for report_spec_gap", IsError: true}, nil
		}
		msg := strings.TrimSpace(args.Reason)
		if strings.TrimSpace(args.ClauseID) != "" {
			msg = fmt.Sprintf("[spec_gap:%s] %s", strings.TrimSpace(args.ClauseID), msg)
		}
		if g.onGap != nil {
			g.onGap("spec_gap", msg)
		}
		return agent.ToolResult{Content: "ChangeSpec gap recorded; stopping node for specification author / human revision."}, nil
	}
	return g.inner.Execute(ctx, call)
}

func reportSpecGapSpec() agent.ToolSpec {
	params, _ := json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"clause_id": map[string]any{"type": "string"},
			"reason":    map[string]any{"type": "string"},
		},
		"required":             []string{"reason"},
		"additionalProperties": false,
	})
	return agent.ToolSpec{
		Name:        toolReportSpecGap,
		Description: "Report an ambiguity, contradiction, or unsatisfiable requirement in the frozen ChangeSpec so the spec author or human reviewer can revise it.",
		Parameters:  params,
	}
}

func reportUpstreamGapSpec() agent.ToolSpec {
	params, _ := json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"upstream_repo": map[string]any{"type": "string"},
			"reason":        map[string]any{"type": "string"},
		},
		"required":             []string{"reason"},
		"additionalProperties": false,
	})
	return agent.ToolSpec{
		Name:        toolReportUpstreamGap,
		Description: "Report an upstream API/contract gap that prevents adapting this repository without upstream changes.",
		Parameters:  params,
	}
}

// retryingTransportModel retries ONLY transient agent.ErrModelTransport errors
// (never protocol/budget/cancellation errors) with bounded exponential backoff.
// Because it wraps the budget-bound model, every retry attempt is strictly
// accounted against the budget ledger.
type retryingTransportModel struct {
	inner      agent.Model
	maxRetries int
}

func (r *retryingTransportModel) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	var lastErr error
	for attempt := 0; attempt <= r.maxRetries; attempt++ {
		reply, err := r.inner.Complete(ctx, messages, tools)
		if err == nil {
			return reply, nil
		}
		lastErr = err
		if !errors.Is(err, agent.ErrModelTransport) || errors.Is(err, agent.ErrModelBudget) || errors.Is(err, agent.ErrModelRecoveryBlocked) || ctx.Err() != nil {
			return reply, err
		}
		if attempt < r.maxRetries {
			backoff := time.Duration(500*(1<<attempt)) * time.Millisecond
			select {
			case <-ctx.Done():
				return reply, ctx.Err()
			case <-time.After(backoff):
			}
		}
	}
	return agent.Reply{}, lastErr
}

func makeModelSummarizer(m agent.Model) contextmgr.Summarizer {
	return func(ctx context.Context, compacted []agent.Message, modifiedFiles, artifactSHAs []string) (string, error) {
		var b strings.Builder
		b.WriteString("Summarize the completed work concisely for future turns. Include: (1) files modified and why, (2) resolved vs remaining compiler/test errors, (3) relevant CAS artifact hashes.\n")
		if len(modifiedFiles) > 0 {
			fmt.Fprintf(&b, "Modified files: %s\n", strings.Join(modifiedFiles, ", "))
		}
		if len(artifactSHAs) > 0 {
			fmt.Fprintf(&b, "CAS artifacts: %s\n", strings.Join(artifactSHAs, ", "))
		}
		b.WriteString("\nTranscript excerpt:\n")
		for _, msg := range compacted {
			txt := strings.TrimSpace(msg.Content)
			if len(txt) > 300 {
				txt = txt[:300] + "..."
			}
			fmt.Fprintf(&b, "[%s] %s\n", msg.Role, txt)
		}
		reply, err := m.Complete(ctx, []agent.Message{
			{Role: agent.RoleSystem, Content: "You produce concise, factual engineering checkpoints."},
			{Role: agent.RoleUser, Content: b.String()},
		}, nil)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(reply.Content), nil
	}
}

func firstEvidenceRef(m map[string]string) string {
	for _, k := range sortedMapKeys(m) {
		if m[k] != "" {
			return m[k]
		}
	}
	return ""
}

func mapToSlice(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, k := range sortedMapKeys(m) {
		out = append(out, m[k])
	}
	return out
}

func cloneMessages(in []agent.Message) []agent.Message {
	out := make([]agent.Message, len(in))
	for i, m := range in {
		m.ToolCalls = slices.Clone(m.ToolCalls)
		out[i] = m
	}
	return out
}

// sanitizeHistoryForNextRound ensures every assistant ToolCall in history has
// its matching RoleTool result so a new agent.Loop.Run round never fails
// validateHistory after a prior round stopped at ExitLimitReached mid-batch.
func sanitizeHistoryForNextRound(in []agent.Message) []agent.Message {
	msgs := cloneMessages(in)
	// Walk backward and drop any incomplete trailing assistant+partial-tool turn.
	for len(msgs) > 0 {
		// Find the last assistant message with tool calls.
		lastAssist := -1
		for i := len(msgs) - 1; i >= 0; i-- {
			if msgs[i].Role == agent.RoleAssistant {
				lastAssist = i
				break
			}
			if msgs[i].Role != agent.RoleTool {
				break
			}
		}
		if lastAssist < 0 || len(msgs[lastAssist].ToolCalls) == 0 {
			break
		}
		answered := make(map[string]bool)
		for j := lastAssist + 1; j < len(msgs); j++ {
			if msgs[j].Role == agent.RoleTool {
				answered[msgs[j].ToolCallID] = true
			}
		}
		allAnswered := true
		for _, tc := range msgs[lastAssist].ToolCalls {
			if !answered[tc.ID] {
				allAnswered = false
				break
			}
		}
		if allAnswered {
			break
		}
		msgs = msgs[:lastAssist]
	}
	return msgs
}

func copyDirTree(src, dst string) error {
	resolved, err := resolveRealDir(src)
	if err != nil {
		return err
	}
	return filepath.WalkDir(resolved, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return os.MkdirAll(dst, 0o755)
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		mode := info.Mode().Perm()
		if mode == 0 {
			mode = 0o644
		}
		return os.WriteFile(target, data, mode)
	})
}
