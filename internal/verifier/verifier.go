package verifier

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/quality"
)

const (
	CheckPurity         = "purity"
	CheckProtectedPaths = "protected_paths"
	CheckGoBuild        = "go_build"
	CheckGoVet          = "go_vet"
	CheckGoTest         = "go_test"
	CheckFrozenTests    = "frozen_tests"
)

// FrozenFeedbackMode controls how much information about hidden frozen test
// failures may be exposed in VerifyReport.Feedback returned to the Agent.
type FrozenFeedbackMode string

const (
	FrozenFeedbackNames FrozenFeedbackMode = "names" // default: test names only, no assertion/file leak
	FrozenFeedbackNone  FrozenFeedbackMode = "none"  // generic failure notice only
	FrozenFeedbackFull  FrozenFeedbackMode = "full"  // full diagnostics (debugging only)
)

// VerifyConfig configures an independent acceptance verification run for one
// repository node in a multi-repo ChangeSet.
type VerifyConfig struct {
	Backend      execution.Executor
	SpecSHA256   string
	TargetRepoID string
	BaselineDir  string
	CandidateDir string
	// UpstreamDirs maps upstreamRepoID -> host directory for GOWORK overlay mode.
	// Ignored when DisableGoWork is true (release/CI verification mode).
	UpstreamDirs map[string]string
	// BaselineUpstreamDirs optionally specifies the upstream snapshots used to
	// run baseline `go test -json` when capturing BaselinePassedTests (e.g. v1
	// upstreams while CandidateDir is verified against v2 UpstreamDirs).
	BaselineUpstreamDirs map[string]string
	// BaselinePassedTests optionally supplies pre-captured baseline passing test
	// keys. When empty and SkipBaselineCapture is false, VerifyRepo captures them
	// automatically via `go test -json -count=1 ./...` on BaselineDir.
	BaselinePassedTests []TestKey
	SkipBaselineCapture bool
	// ProtectedPaths lists repo-relative file or directory paths that the candidate
	// must not modify, delete, or add files under (e.g. non-test contract files).
	// Adaptable repo tests should NOT be placed here during breaking API upgrades;
	// instead use BaselinePassedTests + FrozenTests (3-tier test model).
	ProtectedPaths []string
	// FrozenTests maps repo-relative destination test file paths (e.g.
	// "internal/order/zz_frozen_acceptance_test.go") to host paths stored outside
	// the workspace (invisible to the Agent). Injected into an ephemeral copy of
	// CandidateDir during independent acceptance.
	FrozenTests map[string]string
	// FrozenFeedback controls redaction of hidden frozen test failures in
	// VerifyReport.Feedback (defaults to FrozenFeedbackNames).
	FrozenFeedback FrozenFeedbackMode
	// DisableGoWork verifies the repository in release/CI mode (GOWORK=off,
	// GOPROXY=off) against its own go.mod + ReadOnlyGoModCacheDir.
	DisableGoWork bool
	// EvidenceDir is the host directory where verification evidence files are stored
	// and verified by quality.Decide. If empty, a temporary directory is used.
	EvidenceDir string
	// Optional read-only shared GOMODCACHE and optional trusted pre-warmed read-only
	// GOCACHE. Passing PersistentGoCacheDir with PersistentGoCacheReadOnly=false is
	// explicitly rejected with ErrWritableCacheInAcceptance.
	ReadOnlyGoModCacheDir     string
	PersistentGoCacheDir      string
	PersistentGoCacheReadOnly bool
	MaxOutputBytes            int
	Owner                     *execution.ResourceOwner
}

// VerifyReport holds the authoritative evidence-bound quality decision plus
// structured diagnostics for Agent self-repair.
type VerifyReport struct {
	Decision            quality.Decision         `json:"decision"`
	Binding             quality.Binding          `json:"binding"`
	Purity              PurityReport             `json:"purity"`
	Checks              map[string]quality.Check `json:"checks"`
	BaselinePassedTests []TestKey                `json:"baseline_passed_tests,omitempty"`
	Diagnostics         []Diagnostic             `json:"diagnostics,omitempty"`
	Feedback            string                   `json:"feedback,omitempty"`
}

// DefaultPolicy returns the host-enforced acceptance policy requiring purity,
// protected-path integrity, go build, go vet, and go test (plus frozen_tests
// when includeFrozenTests is true).
func DefaultPolicy(specSHA string) quality.Policy {
	return policyForConfig(specSHA, false)
}

func policyForConfig(specSHA string, includeFrozenTests bool) quality.Policy {
	reqs := []quality.Requirement{
		{ID: CheckPurity, RuleIDs: []string{"R2.purity"}},
		{ID: CheckProtectedPaths, RuleIDs: []string{"R3.protected_paths"}},
		{ID: CheckGoBuild, RuleIDs: []string{"R2.go_build"}},
		{ID: CheckGoVet, RuleIDs: []string{"R2.go_vet"}},
		{ID: CheckGoTest, RuleIDs: []string{"R2.go_test"}},
	}
	if includeFrozenTests {
		reqs = append(reqs, quality.Requirement{ID: CheckFrozenTests, RuleIDs: []string{"R3.frozen_tests"}})
	}
	return quality.Policy{
		SpecSHA256:   specSHA,
		Requirements: reqs,
	}
}

// VerifyRepo executes the full independent acceptance pipeline:
//  1. Rejects writable persistent GOCACHE (generation->acceptance cache poisoning guard).
//  2. Verifies patch purity (no go.work, no local go.mod replace) and protected paths.
//  3. Captures (or uses provided) baseline `go test -json` passing test set.
//  4. Runs go build, go vet, and `go test -json` inside an isolated sandbox
//     (either GOWORK overlay or GOWORK=off release mode), rejecting candidates
//     that skip, delete, or bypass any baseline-passing test via os.Exit(0).
//  5. When FrozenTests are provided, injects hidden frozen acceptance tests into
//     an ephemeral candidate copy and requires every frozen Test* to emit "pass".
//  6. Persists check evidence and aggregates an authoritative verdict via quality.Decide.
func VerifyRepo(ctx context.Context, cfg VerifyConfig) (VerifyReport, error) {
	if cfg.Backend == nil {
		return VerifyReport{}, errors.New("execution backend is required")
	}
	if cfg.TargetRepoID == "" || cfg.BaselineDir == "" || cfg.CandidateDir == "" {
		return VerifyReport{}, errors.New("target repo ID, baseline dir, and candidate dir are required")
	}
	if cfg.PersistentGoCacheDir != "" && !cfg.PersistentGoCacheReadOnly {
		return VerifyReport{}, ErrWritableCacheInAcceptance
	}

	specSHA := cfg.SpecSHA256
	if specSHA == "" {
		sum := sha256.Sum256([]byte("multirepo-verifier-default-v2|" + cfg.TargetRepoID))
		specSHA = hex.EncodeToString(sum[:])
	}

	evDir := cfg.EvidenceDir
	if evDir == "" {
		tmp, err := os.MkdirTemp("", "harness-verify-ev-*")
		if err != nil {
			return VerifyReport{}, err
		}
		defer os.RemoveAll(tmp)
		evDir = tmp
	} else {
		if err := os.MkdirAll(evDir, 0o755); err != nil {
			return VerifyReport{}, err
		}
	}

	purity, err := CheckPurityAndProtection(cfg.BaselineDir, cfg.CandidateDir, cfg.ProtectedPaths)
	if err != nil {
		return VerifyReport{}, err
	}

	binding := quality.Binding{
		SpecSHA256:      specSHA,
		BaselineSHA256:  purity.BaselineSHA256,
		CandidateSHA256: purity.CandidateSHA256,
	}

	var evidence []quality.Evidence
	writeEvidence := func(id, kind, relPath string, payload []byte) (string, error) {
		full := filepath.Join(evDir, filepath.FromSlash(relPath))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return "", err
		}
		if err := os.WriteFile(full, payload, 0o600); err != nil {
			return "", err
		}
		sum := sha256.Sum256(payload)
		evidence = append(evidence, quality.Evidence{
			ID:      id,
			Kind:    kind,
			Path:    relPath,
			SHA256:  hex.EncodeToString(sum[:]),
			Binding: binding,
		})
		return id, nil
	}

	checks := make(map[string]quality.Check, 6)
	var allDiags []Diagnostic

	// 1. Purity check
	purityRaw, _ := json.MarshalIndent(purity, "", "  ")
	purityEvID, err := writeEvidence("ev-purity", "purity_report", "purity.json", purityRaw)
	if err != nil {
		return VerifyReport{}, err
	}
	if len(purity.PurityViolations) == 0 {
		checks[CheckPurity] = quality.Check{
			Status:        quality.StatusPass,
			Detail:        "candidate workspace has no go.work or local replace contamination",
			Applicability: quality.Applicable,
			RuleIDs:       []string{"R2.purity"},
			Findings: []quality.Finding{{
				Code:        "purity_ok",
				Detail:      "no forbidden overlay or local replace directives detected",
				RuleIDs:     []string{"R2.purity"},
				EvidenceIDs: []string{purityEvID},
			}},
			EvidenceIDs: []string{purityEvID},
		}
	} else {
		findings := make([]quality.Finding, 0, len(purity.PurityViolations))
		for _, v := range purity.PurityViolations {
			findings = append(findings, quality.Finding{
				Code:        v.Code,
				Detail:      v.Detail,
				RuleIDs:     []string{"R2.purity"},
				Locations:   []quality.Location{{Tree: "candidate", Path: v.Path}},
				EvidenceIDs: []string{purityEvID},
			})
			allDiags = append(allDiags, Diagnostic{Stage: CheckPurity, File: v.Path, Message: v.Detail})
		}
		checks[CheckPurity] = quality.Check{
			Status:        quality.StatusFail,
			Detail:        fmt.Sprintf("detected %d patch purity violation(s)", len(purity.PurityViolations)),
			Applicability: quality.Applicable,
			RuleIDs:       []string{"R2.purity"},
			Findings:      findings,
			EvidenceIDs:   []string{purityEvID},
		}
	}

	// 2. Protected paths check
	if len(purity.ProtectedViolations) == 0 {
		checks[CheckProtectedPaths] = quality.Check{
			Status:        quality.StatusPass,
			Detail:        "all protected paths match baseline bytes",
			Applicability: quality.Applicable,
			RuleIDs:       []string{"R3.protected_paths"},
			Findings: []quality.Finding{{
				Code:        "protected_paths_intact",
				Detail:      fmt.Sprintf("verified %d protected path rule(s) intact", len(cfg.ProtectedPaths)),
				RuleIDs:     []string{"R3.protected_paths"},
				EvidenceIDs: []string{purityEvID},
			}},
			EvidenceIDs: []string{purityEvID},
		}
	} else {
		findings := make([]quality.Finding, 0, len(purity.ProtectedViolations))
		for _, v := range purity.ProtectedViolations {
			findings = append(findings, quality.Finding{
				Code:        v.Code,
				Detail:      v.Detail,
				RuleIDs:     []string{"R3.protected_paths"},
				Locations:   []quality.Location{{Tree: "candidate", Path: v.Path}},
				EvidenceIDs: []string{purityEvID},
			})
			allDiags = append(allDiags, Diagnostic{Stage: CheckProtectedPaths, File: v.Path, Message: v.Detail})
		}
		checks[CheckProtectedPaths] = quality.Check{
			Status:        quality.StatusFail,
			Detail:        fmt.Sprintf("detected %d protected path tamper violation(s)", len(purity.ProtectedViolations)),
			Applicability: quality.Applicable,
			RuleIDs:       []string{"R3.protected_paths"},
			Findings:      findings,
			EvidenceIDs:   []string{purityEvID},
		}
	}

	overlayOpts := OverlayOptions{
		AcceptanceMode:            true,
		DisableGoWork:             cfg.DisableGoWork,
		PersistentGoCacheDir:      cfg.PersistentGoCacheDir,
		PersistentGoCacheReadOnly: cfg.PersistentGoCacheReadOnly,
		ReadOnlyGoModCacheDir:     cfg.ReadOnlyGoModCacheDir,
		MaxOutputBytes:            cfg.MaxOutputBytes,
		Owner:                     cfg.Owner,
	}

	// 3. Determine baseline passing test set (pre-existing failures excluded).
	baselinePassed := slices.Clone(cfg.BaselinePassedTests)
	if len(baselinePassed) == 0 && !cfg.SkipBaselineCapture {
		baseUps := cfg.BaselineUpstreamDirs
		if len(baseUps) == 0 {
			baseUps = cfg.UpstreamDirs
		}
		baseOpts := overlayOpts
		if len(cfg.BaselineUpstreamDirs) > 0 {
			// Explicit baseline upstreams imply overlay mode for baseline capture even if candidate is GOWORK=off.
			baseOpts.DisableGoWork = false
		}
		captured, capErr := CaptureBaselinePassedTests(ctx, cfg.Backend, OverlaySpec{
			TargetRepoID: cfg.TargetRepoID,
			TargetDir:    cfg.BaselineDir,
			UpstreamDirs: baseUps,
		}, baseOpts)
		if capErr == nil {
			baselinePassed = captured
		}
	}

	overlaySpec := OverlaySpec{
		TargetRepoID: cfg.TargetRepoID,
		TargetDir:    cfg.CandidateDir,
		UpstreamDirs: cfg.UpstreamDirs,
	}
	mountPrefix := "/workspace/" + cfg.TargetRepoID + "/"

	runSimpleGoStage := func(checkID, ruleID string, cmdArgs []string) error {
		req, cleanup, err := PrepareOverlayRequest(cfg.Backend, overlaySpec, cmdArgs, overlayOpts)
		if err != nil {
			return err
		}
		defer cleanup()

		res, err := cfg.Backend.Run(ctx, req)
		if err != nil {
			return fmt.Errorf("%s execution failed: %w", checkID, err)
		}
		combined := combineOutput(res.Stdout, res.Stderr)
		evID, err := writeEvidence("ev-"+checkID, "command_log", checkID+".log", combined)
		if err != nil {
			return err
		}
		if res.ExitCode == 0 {
			checks[checkID] = quality.Check{
				Status:        quality.StatusPass,
				Detail:        fmt.Sprintf("%s passed (exit 0)", checkID),
				Applicability: quality.Applicable,
				RuleIDs:       []string{ruleID},
				Findings: []quality.Finding{{
					Code:        checkID + "_passed",
					Detail:      fmt.Sprintf("%v succeeded with exit code 0", cmdArgs),
					RuleIDs:     []string{ruleID},
					EvidenceIDs: []string{evID},
				}},
				EvidenceIDs: []string{evID},
			}
			return nil
		}

		diags := ParseGoDiagnostics(checkID, res.Stdout, res.Stderr, mountPrefix)
		allDiags = append(allDiags, diags...)
		checks[checkID] = buildFailedGoCheck(checkID, ruleID, cmdArgs, res.ExitCode, diags, evID)
		return nil
	}

	// 4. go build & go vet
	if err := runSimpleGoStage(CheckGoBuild, "R2.go_build", []string{"go", "build", "./..."}); err != nil {
		return VerifyReport{}, err
	}
	if err := runSimpleGoStage(CheckGoVet, "R2.go_vet", []string{"go", "vet", "./..."}); err != nil {
		return VerifyReport{}, err
	}

	// 5. go test -json with baseline pass-set anti-cheat verification.
	if err := runGoTestJSONStage(ctx, cfg.Backend, overlaySpec, overlayOpts, mountPrefix, baselinePassed, writeEvidence, checks, &allDiags); err != nil {
		return VerifyReport{}, err
	}

	// 6. Optional hidden frozen acceptance tests injected into an ephemeral copy.
	includeFrozen := len(cfg.FrozenTests) > 0
	if includeFrozen {
		if err := runFrozenTestsStage(ctx, cfg, overlayOpts, mountPrefix, writeEvidence, checks, &allDiags); err != nil {
			return VerifyReport{}, err
		}
	}

	policy := policyForConfig(specSHA, includeFrozen)
	decision, err := quality.Decide(evDir, policy, binding, checks, evidence)
	if err != nil {
		return VerifyReport{}, fmt.Errorf("quality.Decide: %w", err)
	}

	var agentDiags []Diagnostic
	fbMode := cfg.FrozenFeedback
	if fbMode == "" {
		fbMode = FrozenFeedbackNames
	}
	seenFrozen := make(map[string]bool)
	for _, d := range allDiags {
		if d.Stage != CheckFrozenTests {
			agentDiags = append(agentDiags, d)
			continue
		}
		switch fbMode {
		case FrozenFeedbackFull:
			agentDiags = append(agentDiags, d)
		case FrozenFeedbackNames:
			key := d.TestName
			if seenFrozen[key] {
				continue
			}
			seenFrozen[key] = true
			msg := "hidden acceptance test failed"
			if d.TestName != "" {
				agentDiags = append(agentDiags, Diagnostic{Stage: CheckFrozenTests, TestName: d.TestName, Message: msg})
			} else {
				agentDiags = append(agentDiags, Diagnostic{Stage: CheckFrozenTests, Message: msg})
			}
		case FrozenFeedbackNone:
			if seenFrozen["*"] {
				continue
			}
			seenFrozen["*"] = true
			agentDiags = append(agentDiags, Diagnostic{Stage: CheckFrozenTests, Message: "hidden acceptance check failed"})
		}
	}

	return VerifyReport{
		Decision:            decision,
		Binding:             binding,
		Purity:              purity,
		Checks:              checks,
		BaselinePassedTests: baselinePassed,
		Diagnostics:         allDiags,
		Feedback:            FormatFeedback(agentDiags, 20),
	}, nil
}

func runGoTestJSONStage(
	ctx context.Context,
	backend execution.Executor,
	overlaySpec OverlaySpec,
	overlayOpts OverlayOptions,
	mountPrefix string,
	baselinePassed []TestKey,
	writeEvidence func(id, kind, relPath string, payload []byte) (string, error),
	checks map[string]quality.Check,
	allDiags *[]Diagnostic,
) error {
	cmdArgs := []string{"go", "test", "-json", "-count=1", "./..."}
	req, cleanup, err := PrepareOverlayRequest(backend, overlaySpec, cmdArgs, overlayOpts)
	if err != nil {
		return err
	}
	defer cleanup()

	res, err := backend.Run(ctx, req)
	if err != nil {
		return fmt.Errorf("%s execution failed: %w", CheckGoTest, err)
	}
	combined := combineOutput(res.Stdout, res.Stderr)
	evID, err := writeEvidence("ev-"+CheckGoTest, "go_test_json", CheckGoTest+".jsonl", combined)
	if err != nil {
		return err
	}

	summary := ParseGoTestJSON(res.Stdout, res.Stderr)
	baselineViolations := CheckBaselinePassSet(baselinePassed, summary)

	if res.ExitCode == 0 && len(summary.Failed) == 0 && len(baselineViolations) == 0 {
		checks[CheckGoTest] = quality.Check{
			Status:        quality.StatusPass,
			Detail:        fmt.Sprintf("go_test passed (exit 0, %d tests passed, %d baseline tests verified)", len(summary.Passed), len(baselinePassed)),
			Applicability: quality.Applicable,
			RuleIDs:       []string{"R2.go_test"},
			Findings: []quality.Finding{{
				Code:        "go_test_passed",
				Detail:      fmt.Sprintf("go test -json succeeded; verified all %d baseline-passing tests emitted explicit pass events", len(baselinePassed)),
				RuleIDs:     []string{"R2.go_test"},
				EvidenceIDs: []string{evID},
			}},
			EvidenceIDs: []string{evID},
		}
		return nil
	}

	var findings []quality.Finding
	if res.ExitCode != 0 || len(summary.Failed) > 0 {
		diags := ExtractTestJSONDiagnostics(CheckGoTest, summary, mountPrefix)
		*allDiags = append(*allDiags, diags...)
		for _, d := range diags {
			var locs []quality.Location
			if d.File != "" {
				locs = []quality.Location{{Tree: "candidate", Path: d.File, Line: d.Line}}
			}
			findings = append(findings, quality.Finding{
				Code:        "go_test_failed",
				Detail:      d.Message,
				RuleIDs:     []string{"R2.go_test"},
				Locations:   locs,
				EvidenceIDs: []string{evID},
			})
		}
	}
	for _, v := range baselineViolations {
		findings = append(findings, quality.Finding{
			Code:        v.Code,
			Detail:      v.Detail,
			RuleIDs:     []string{"R2.go_test"},
			EvidenceIDs: []string{evID},
		})
		*allDiags = append(*allDiags, Diagnostic{
			Stage:    CheckGoTest,
			TestName: v.Key.Test,
			Message:  v.Detail,
		})
	}
	if len(findings) == 0 {
		findings = append(findings, quality.Finding{
			Code:        "go_test_failed",
			Detail:      fmt.Sprintf("%v failed with exit code %d", cmdArgs, res.ExitCode),
			RuleIDs:     []string{"R2.go_test"},
			EvidenceIDs: []string{evID},
		})
	}
	checks[CheckGoTest] = quality.Check{
		Status:        quality.StatusFail,
		Detail:        fmt.Sprintf("go_test failed (exit %d, %d baseline pass-set violation(s))", res.ExitCode, len(baselineViolations)),
		Applicability: quality.Applicable,
		RuleIDs:       []string{"R2.go_test"},
		Findings:      findings,
		EvidenceIDs:   []string{evID},
	}
	return nil
}

func runFrozenTestsStage(
	ctx context.Context,
	cfg VerifyConfig,
	overlayOpts OverlayOptions,
	mountPrefix string,
	writeEvidence func(id, kind, relPath string, payload []byte) (string, error),
	checks map[string]quality.Check,
	allDiags *[]Diagnostic,
) error {
	stageDir, err := os.MkdirTemp("", "harness-frozen-cand-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stageDir)

	if err := copyTree(cfg.CandidateDir, stageDir); err != nil {
		return fmt.Errorf("copy candidate for frozen tests: %w", err)
	}

	relPaths := make([]string, 0, len(cfg.FrozenTests))
	for rel := range cfg.FrozenTests {
		relPaths = append(relPaths, rel)
	}
	slices.Sort(relPaths)

	nonce, err := generateRunNonce()
	if err != nil {
		return fmt.Errorf("generate frozen test nonce: %w", err)
	}

	var expectedFrozenTests []string
	for _, rel := range relPaths {
		cleanRel, err := sanitizeRelPath(rel)
		if err != nil {
			return fmt.Errorf("frozen test target %q: %w", rel, err)
		}
		hostPath := cfg.FrozenTests[rel]
		raw, err := os.ReadFile(hostPath)
		if err != nil {
			return fmt.Errorf("read frozen test %q: %w", hostPath, err)
		}
		instrumented, names, err := instrumentFrozenTestSource(hostPath, raw, nonce)
		if err != nil {
			return fmt.Errorf("instrument frozen test %q: %w", hostPath, err)
		}
		expectedFrozenTests = append(expectedFrozenTests, names...)

		dstPath := filepath.Join(stageDir, cleanRel)
		if _, err := os.Stat(dstPath); err == nil {
			return fmt.Errorf("frozen test path %q collides with existing candidate file", rel)
		}
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(dstPath, instrumented, 0o644); err != nil {
			return err
		}
	}

	cmdArgs := []string{"go", "test", "-v", "-json", "-count=1", "./..."}
	req, cleanup, err := PrepareOverlayRequest(cfg.Backend, OverlaySpec{
		TargetRepoID: cfg.TargetRepoID,
		TargetDir:    stageDir,
		UpstreamDirs: cfg.UpstreamDirs,
	}, cmdArgs, overlayOpts)
	if err != nil {
		return err
	}
	defer cleanup()

	res, err := cfg.Backend.Run(ctx, req)
	if err != nil {
		return fmt.Errorf("%s execution failed: %w", CheckFrozenTests, err)
	}
	combined := combineOutput(res.Stdout, res.Stderr)
	evID, err := writeEvidence("ev-"+CheckFrozenTests, "go_test_json", CheckFrozenTests+".jsonl", combined)
	if err != nil {
		return err
	}

	summary := ParseGoTestJSON(res.Stdout, res.Stderr)
	passedNames := make(map[string]bool, len(summary.Passed))
	attestedNames := make(map[string]bool, len(summary.Passed))
	for k := range summary.Passed {
		passedNames[k.Test] = true
		wantMarker := frozenAttestMarker(nonce, k.Test)
		for _, line := range summary.TestOutputs[k] {
			if strings.Contains(line, wantMarker) {
				attestedNames[k.Test] = true
				break
			}
		}
	}
	var missingFrozen []string
	var unattestedFrozen []string
	for _, fn := range expectedFrozenTests {
		if !passedNames[fn] {
			missingFrozen = append(missingFrozen, fn)
		} else if !attestedNames[fn] {
			unattestedFrozen = append(unattestedFrozen, fn)
		}
	}

	if res.ExitCode == 0 && len(missingFrozen) == 0 && len(unattestedFrozen) == 0 {
		checks[CheckFrozenTests] = quality.Check{
			Status:        quality.StatusPass,
			Detail:        fmt.Sprintf("frozen_tests passed (%d hidden acceptance test(s) cryptographically attested)", len(expectedFrozenTests)),
			Applicability: quality.Applicable,
			RuleIDs:       []string{"R3.frozen_tests"},
			Findings: []quality.Finding{{
				Code:        "frozen_tests_passed",
				Detail:      fmt.Sprintf("all %d hidden frozen acceptance test(s) emitted explicit pass events and verified per-run nonce attestation", len(expectedFrozenTests)),
				RuleIDs:     []string{"R3.frozen_tests"},
				EvidenceIDs: []string{evID},
			}},
			EvidenceIDs: []string{evID},
		}
		return nil
	}

	var findings []quality.Finding
	if res.ExitCode != 0 || len(summary.Failed) > 0 {
		diags := ExtractTestJSONDiagnostics(CheckFrozenTests, summary, mountPrefix)
		*allDiags = append(*allDiags, diags...)
		for _, d := range diags {
			findings = append(findings, quality.Finding{
				Code:        "frozen_test_failed",
				Detail:      d.Message,
				RuleIDs:     []string{"R3.frozen_tests"},
				EvidenceIDs: []string{evID},
			})
		}
	}
	for _, fn := range missingFrozen {
		msg := fmt.Sprintf("hidden frozen acceptance test %s did not emit an explicit pass event", fn)
		findings = append(findings, quality.Finding{
			Code:        "frozen_test_not_passed",
			Detail:      msg,
			RuleIDs:     []string{"R3.frozen_tests"},
			EvidenceIDs: []string{evID},
		})
		*allDiags = append(*allDiags, Diagnostic{
			Stage:    CheckFrozenTests,
			TestName: fn,
			Message:  msg,
		})
	}
	for _, fn := range unattestedFrozen {
		msg := fmt.Sprintf("hidden frozen acceptance test %s emitted pass without valid per-run nonce attestation (possible forged JSON stdout cheat)", fn)
		findings = append(findings, quality.Finding{
			Code:        "frozen_test_attestation_failed",
			Detail:      msg,
			RuleIDs:     []string{"R3.frozen_tests"},
			EvidenceIDs: []string{evID},
		})
		*allDiags = append(*allDiags, Diagnostic{
			Stage:    CheckFrozenTests,
			TestName: fn,
			Message:  msg,
		})
	}
	if len(findings) == 0 {
		findings = append(findings, quality.Finding{
			Code:        "frozen_test_failed",
			Detail:      fmt.Sprintf("frozen test run failed with exit %d", res.ExitCode),
			RuleIDs:     []string{"R3.frozen_tests"},
			EvidenceIDs: []string{evID},
		})
	}
	checks[CheckFrozenTests] = quality.Check{
		Status:        quality.StatusFail,
		Detail:        fmt.Sprintf("frozen_tests failed (exit %d, %d missing pass, %d failed nonce attestation)", res.ExitCode, len(missingFrozen), len(unattestedFrozen)),
		Applicability: quality.Applicable,
		RuleIDs:       []string{"R3.frozen_tests"},
		Findings:      findings,
		EvidenceIDs:   []string{evID},
	}
	return nil
}

func buildFailedGoCheck(checkID, ruleID string, cmdArgs []string, exitCode int, diags []Diagnostic, evID string) quality.Check {
	findings := make([]quality.Finding, 0, max(1, len(diags)))
	for _, d := range diags {
		var locs []quality.Location
		if d.File != "" {
			locs = []quality.Location{{Tree: "candidate", Path: d.File, Line: d.Line}}
		}
		findings = append(findings, quality.Finding{
			Code:        checkID + "_failed",
			Detail:      d.Message,
			RuleIDs:     []string{ruleID},
			Locations:   locs,
			EvidenceIDs: []string{evID},
		})
	}
	if len(findings) == 0 {
		findings = append(findings, quality.Finding{
			Code:        checkID + "_failed",
			Detail:      fmt.Sprintf("%v failed with exit code %d", cmdArgs, exitCode),
			RuleIDs:     []string{ruleID},
			EvidenceIDs: []string{evID},
		})
	}
	return quality.Check{
		Status:        quality.StatusFail,
		Detail:        fmt.Sprintf("%s failed (exit %d, %d diagnostics)", checkID, exitCode, len(diags)),
		Applicability: quality.Applicable,
		RuleIDs:       []string{ruleID},
		Findings:      findings,
		EvidenceIDs:   []string{evID},
	}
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

// Keep strings import used when building diagnostics/messages.
var _ = strings.TrimSpace
