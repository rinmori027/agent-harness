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

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/quality"
)

const (
	CheckPurity         = "purity"
	CheckProtectedPaths = "protected_paths"
	CheckGoBuild        = "go_build"
	CheckGoVet          = "go_vet"
	CheckGoTest         = "go_test"
)

// VerifyConfig configures an independent acceptance verification run for one
// repository node in a multi-repo ChangeSet.
type VerifyConfig struct {
	Backend      execution.Executor
	SpecSHA256   string
	TargetRepoID string
	BaselineDir  string
	CandidateDir string
	UpstreamDirs map[string]string
	// ProtectedPaths lists repo-relative file or directory paths that the candidate
	// must not modify, delete, or add files under (e.g. frozen contract tests).
	ProtectedPaths []string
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
	Decision    quality.Decision         `json:"decision"`
	Binding     quality.Binding          `json:"binding"`
	Purity      PurityReport             `json:"purity"`
	Checks      map[string]quality.Check `json:"checks"`
	Diagnostics []Diagnostic             `json:"diagnostics,omitempty"`
	Feedback    string                   `json:"feedback,omitempty"`
}

// DefaultPolicy returns the host-enforced acceptance policy requiring purity,
// protected-path integrity, go build, go vet, and go test.
func DefaultPolicy(specSHA string) quality.Policy {
	return quality.Policy{
		SpecSHA256: specSHA,
		Requirements: []quality.Requirement{
			{ID: CheckPurity, RuleIDs: []string{"R2.purity"}},
			{ID: CheckProtectedPaths, RuleIDs: []string{"R3.protected_paths"}},
			{ID: CheckGoBuild, RuleIDs: []string{"R2.go_build"}},
			{ID: CheckGoVet, RuleIDs: []string{"R2.go_vet"}},
			{ID: CheckGoTest, RuleIDs: []string{"R2.go_test"}},
		},
	}
}

// VerifyRepo executes the full independent acceptance pipeline:
//  1. Rejects writable persistent GOCACHE (generation->acceptance cache poisoning guard).
//  2. Verifies patch purity (no go.work, no local go.mod replace) and protected paths.
//  3. Runs go build, go vet, and go test inside an isolated overlay sandbox mounting
//     upstream snapshots read-only via host-generated GOWORK.
//  4. Persists check evidence and aggregates an authoritative verdict via quality.Decide.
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
		sum := sha256.Sum256([]byte("multirepo-verifier-default-v1|" + cfg.TargetRepoID))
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

	checks := make(map[string]quality.Check, 5)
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

	// 3–5. Sandboxed cross-repo Go build, vet, and test checks.
	overlaySpec := OverlaySpec{
		TargetRepoID: cfg.TargetRepoID,
		TargetDir:    cfg.CandidateDir,
		UpstreamDirs: cfg.UpstreamDirs,
	}
	overlayOpts := OverlayOptions{
		AcceptanceMode:            true,
		PersistentGoCacheDir:      cfg.PersistentGoCacheDir,
		PersistentGoCacheReadOnly: cfg.PersistentGoCacheReadOnly,
		ReadOnlyGoModCacheDir:     cfg.ReadOnlyGoModCacheDir,
		MaxOutputBytes:            cfg.MaxOutputBytes,
		Owner:                     cfg.Owner,
	}
	mountPrefix := "/workspace/" + cfg.TargetRepoID + "/"

	runGoStage := func(checkID, ruleID string, cmdArgs []string) error {
		req, cleanup, err := PrepareOverlayRequest(cfg.Backend, overlaySpec, cmdArgs, overlayOpts)
		if err != nil {
			return err
		}
		defer cleanup()

		res, err := cfg.Backend.Run(ctx, req)
		if err != nil {
			return fmt.Errorf("%s execution failed: %w", checkID, err)
		}
		combined := append([]byte(nil), res.Stdout...)
		if len(res.Stderr) > 0 {
			if len(combined) > 0 && combined[len(combined)-1] != '\n' {
				combined = append(combined, '\n')
			}
			combined = append(combined, res.Stderr...)
		}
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
				Detail:      fmt.Sprintf("%v failed with exit code %d", cmdArgs, res.ExitCode),
				RuleIDs:     []string{ruleID},
				EvidenceIDs: []string{evID},
			})
		}
		checks[checkID] = quality.Check{
			Status:        quality.StatusFail,
			Detail:        fmt.Sprintf("%s failed (exit %d, %d diagnostics)", checkID, res.ExitCode, len(diags)),
			Applicability: quality.Applicable,
			RuleIDs:       []string{ruleID},
			Findings:      findings,
			EvidenceIDs:   []string{evID},
		}
		return nil
	}

	if err := runGoStage(CheckGoBuild, "R2.go_build", []string{"go", "build", "./..."}); err != nil {
		return VerifyReport{}, err
	}
	if err := runGoStage(CheckGoVet, "R2.go_vet", []string{"go", "vet", "./..."}); err != nil {
		return VerifyReport{}, err
	}
	if err := runGoStage(CheckGoTest, "R2.go_test", []string{"go", "test", "-count=1", "./..."}); err != nil {
		return VerifyReport{}, err
	}

	policy := DefaultPolicy(specSHA)
	decision, err := quality.Decide(evDir, policy, binding, checks, evidence)
	if err != nil {
		return VerifyReport{}, fmt.Errorf("quality.Decide: %w", err)
	}

	return VerifyReport{
		Decision:    decision,
		Binding:     binding,
		Purity:      purity,
		Checks:      checks,
		Diagnostics: allDiags,
		Feedback:    FormatFeedback(allDiags, 20),
	}, nil
}
