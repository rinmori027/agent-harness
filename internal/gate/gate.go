// Package gate implements the pluggable verification pipeline for multi-repo
// Go changes: patch purity & protected-path checks, merged go test -vet=all -json
// with fail-closed baseline pass-set verification, isolated hidden frozen tests
// with redacted feedback, generic black-box cross-service contract verification,
// and GOWORK=off release verification.
package gate

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/execution"
)

// Status represents a single gate verdict.
type Status string

const (
	StatusPass Status = "pass"
	StatusFail Status = "fail"
)

// FrozenFeedbackMode controls how hidden frozen-test failures are surfaced
// in the feedback string returned to the Agent.
type FrozenFeedbackMode string

const (
	// FrozenFeedbackNames (default) reports only the failing frozen test
	// function name without file paths or assertion details.
	FrozenFeedbackNames FrozenFeedbackMode = "names_only"
	// FrozenFeedbackNone reports only that hidden acceptance failed.
	FrozenFeedbackNone FrozenFeedbackMode = "none"
	// FrozenFeedbackFull emits full diagnostics (debugging/operator use only).
	FrozenFeedbackFull FrozenFeedbackMode = "full"
)

// Gate is one independent verification step in the acceptance pipeline.
type Gate interface {
	Name() string
	Run(ctx context.Context, in Input) (Outcome, error)
}

// EvalPhase distinguishes in-loop repair feedback runs from final judgment runs.
type EvalPhase string

const (
	PhaseDefault EvalPhase = ""
	PhaseRepair  EvalPhase = "repair"
	PhaseJudge   EvalPhase = "judge"
)

// Input configures a gate pipeline run for a single repository candidate.
type Input struct {
	Backend               execution.Executor
	Blobs                 cas.BlobStore // optional; when non-nil raw logs are persisted as CAS blobs
	TargetRepoID          string
	BaselineDir           string
	CandidateDir          string
	BaselineUpstreamDirs  map[string]string
	UpstreamDirs          map[string]string
	ProtectedPaths        []string
	FrozenTests           map[string]string // destRelPath -> hostSourceFile
	FrozenFeedback        FrozenFeedbackMode
	BaselinePassed        []TestKey // pre-captured baseline passing test keys
	DisableGoWork         bool      // GOWORK=off release verification mode
	ReadOnlyGoModCacheDir string
	GoCacheSeedDir        string // trusted read-only baseline GOCACHE seed
	PersistentGoCacheDir  string
	PersistentGoCacheRO   bool
	MaxOutputBytes        int
	// Verification mainline extensions (all opt-in; empty preserves legacy defaults).
	Phase        EvalPhase
	LeakLiterals []string
	ChangedTests []string
}

// Outcome is the structured result returned by one Gate.
type Outcome struct {
	FrozenNames   []string     `json:"-"`
	Gate          string       `json:"gate"`
	Status        Status       `json:"status"`
	Detail        string       `json:"detail"`
	Diagnostics   []Diagnostic `json:"diagnostics,omitempty"`
	FeedbackDiags []Diagnostic `json:"feedback_diags,omitempty"`
	EvidenceRef   string       `json:"evidence_ref,omitempty"`
}

// PipelineReport aggregates outcomes across all executed gates.
type PipelineReport struct {
	// Disclosed holds exactly the diagnostics included in Feedback after
	// redaction and truncation. The unredacted set is evidence only.
	Disclosed      []Diagnostic      `json:"-"`
	Passed         bool              `json:"passed"`
	Outcomes       []Outcome         `json:"outcomes"`
	Diagnostics    []Diagnostic      `json:"diagnostics,omitempty"`
	Feedback       string            `json:"feedback,omitempty"`
	EvidenceRefs   map[string]string `json:"evidence_refs,omitempty"`
	FailedGates    []string          `json:"failed_gates,omitempty"`
	BaselinePassed []TestKey         `json:"baseline_passed,omitempty"`
}

// PipelineGateOptions controls opt-in verification gates for a phase.
type PipelineGateOptions struct {
	IncludeFrozen            bool
	JudgeOnlyFrozen          bool
	Phase                    EvalPhase
	EnableTestEditGate       bool
	CheckMutationSensitivity bool
	EnableLeakScanGate       bool
}

// GatesForOptions constructs the gate slice for the requested phase and options.
func GatesForOptions(opts PipelineGateOptions) []Gate {
	gates := []Gate{
		PurityGate{},
		GoTestGate{},
	}
	if opts.EnableTestEditGate {
		gates = append(gates, TestEditGate{CheckMutationSensitivity: opts.CheckMutationSensitivity})
	}
	if opts.EnableLeakScanGate {
		gates = append(gates, LeakScanGate{})
	}
	if opts.IncludeFrozen {
		if !opts.JudgeOnlyFrozen || opts.Phase == PhaseJudge {
			gates = append(gates, FrozenTestGate{})
		}
	}
	return gates
}

// DefaultGates returns the standard verification pipeline for a candidate node.
func DefaultGates(includeFrozen bool) []Gate {
	gates := []Gate{
		PurityGate{},
		GoTestGate{},
	}
	if includeFrozen {
		gates = append(gates, FrozenTestGate{})
	}
	return gates
}

// RunPipeline executes the provided gates in order against in.
// If in.BaselinePassed is empty and a BaselineDir is provided, it captures the
// baseline pass-set once (fail-closed: baseline capture failure aborts the run).
func RunPipeline(ctx context.Context, in Input, gates []Gate) (PipelineReport, error) {
	if in.Backend == nil {
		return PipelineReport{}, errors.New("execution backend is required")
	}
	if strings.TrimSpace(in.TargetRepoID) == "" || strings.TrimSpace(in.BaselineDir) == "" || strings.TrimSpace(in.CandidateDir) == "" {
		return PipelineReport{}, errors.New("TargetRepoID, BaselineDir, and CandidateDir are required")
	}
	if in.PersistentGoCacheDir != "" && !in.PersistentGoCacheRO {
		return PipelineReport{}, ErrWritableCacheInAcceptance
	}
	if len(gates) == 0 {
		gates = DefaultGates(len(in.FrozenTests) > 0)
	}

	// Capture baseline passing test set if caller did not supply a persisted one.
	if in.BaselinePassed == nil {
		baseUp := in.BaselineUpstreamDirs
		if len(baseUp) == 0 {
			baseUp = in.UpstreamDirs
		}
		baseOpts := OverlayOptions{
			AcceptanceMode:        true,
			GoCacheSeedDir:        in.GoCacheSeedDir,
			PersistentGoCacheDir:  in.PersistentGoCacheDir,
			PersistentGoCacheRO:   in.PersistentGoCacheRO,
			ReadOnlyGoModCacheDir: in.ReadOnlyGoModCacheDir,
			MaxOutputBytes:        in.MaxOutputBytes,
		}
		passed, err := CaptureBaselinePassedTests(ctx, in.Backend, OverlaySpec{
			TargetRepoID: in.TargetRepoID,
			TargetDir:    in.BaselineDir,
			UpstreamDirs: baseUp,
		}, baseOpts)
		if err != nil {
			return PipelineReport{}, fmt.Errorf("capture baseline passing tests: %w", err)
		}
		in.BaselinePassed = passed
	}

	rep := PipelineReport{
		Passed:         true,
		Outcomes:       make([]Outcome, 0, len(gates)),
		EvidenceRefs:   make(map[string]string, len(gates)),
		BaselinePassed: in.BaselinePassed,
	}
	var allFeedbackDiags []Diagnostic
	for _, g := range gates {
		out, err := g.Run(ctx, in)
		if err != nil {
			return PipelineReport{}, fmt.Errorf("gate %s: %w", g.Name(), err)
		}
		rep.Outcomes = append(rep.Outcomes, out)
		if out.EvidenceRef != "" {
			rep.EvidenceRefs[out.Gate] = out.EvidenceRef
		}
		rep.Diagnostics = append(rep.Diagnostics, out.Diagnostics...)
		if len(out.FeedbackDiags) > 0 {
			allFeedbackDiags = append(allFeedbackDiags, out.FeedbackDiags...)
		} else if out.Status != StatusPass {
			allFeedbackDiags = append(allFeedbackDiags, out.Diagnostics...)
		}
		if out.Status != StatusPass {
			rep.Passed = false
			rep.FailedGates = append(rep.FailedGates, out.Gate)
		}
	}
	if !rep.Passed {
		const limit = 20
		rep.Disclosed = allFeedbackDiags[:min(limit, len(allFeedbackDiags))]
		rep.Feedback = FormatFeedback(allFeedbackDiags, limit)
	}
	return rep, nil
}

func storeEvidence(ctx context.Context, blobs cas.BlobStore, payload []byte) (string, error) {
	if blobs == nil || len(payload) == 0 {
		return "", nil
	}
	return blobs.PutBlob(ctx, payload)
}

func combineOutput(stdout, stderr []byte) []byte {
	combined := append([]byte(nil), stdout...)
	if len(stderr) > 0 {
		if len(combined) > 0 && combined[len(combined)-1] != '\n' {
			combined = append(combined, '\n')
		}
		combined = append(combined, stderr...)
	}
	return combined
}
