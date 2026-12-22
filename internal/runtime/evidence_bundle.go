package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/gate"
)

// ClauseEvidence summarizes how one ChangeSpec clause was verified and its result.
type ClauseEvidence struct {
	ClauseID       string                     `json:"clause_id"`
	Kind           changespec.ClauseKind      `json:"kind"`
	Boundary       string                     `json:"boundary"`
	Summary        string                     `json:"summary"`
	CheckMethod    string                     `json:"check_method"`
	Passed         bool                       `json:"passed"`
	SamplesPassed  int                        `json:"samples_passed"`
	SamplesRun     int                        `json:"samples_run"`
	Seed           int64                      `json:"seed,omitempty"`
	Counterexample *changespec.Counterexample `json:"counterexample,omitempty"`
	Detail         string                     `json:"detail,omitempty"`
}

// EvidenceBundle is the structured human-review artifact stored in CAS and
// displayed by `harness review --show-evidence` (Section 3.4).
type EvidenceBundle struct {
	GeneratedAt        time.Time                  `json:"generated_at"`
	ChangeSetID        string                     `json:"changeset_id"`
	RepoID             string                     `json:"repo_id"`
	Attempt            int                        `json:"attempt"`
	ArtifactID         string                     `json:"artifact_id"`
	RiskTier           RiskTier                   `json:"risk_tier"`
	Decision           TriageDecision             `json:"decision"`
	RiskReasons        []string                   `json:"risk_reasons,omitempty"`
	Signals            RiskSignals                `json:"signals"`
	Clauses            []ClauseEvidence           `json:"clauses,omitempty"`
	UncoveredFunctions []string                   `json:"uncovered_functions,omitempty"`
	TestEditReport     *gate.TestEditReport       `json:"test_edit_report,omitempty"`
	LeakScanReport     *gate.LeakScanReport       `json:"leak_scan_report,omitempty"`
	BreakerResult      *BreakerResult             `json:"breaker_result,omitempty"`
	GateEvidenceRefs   map[string]string          `json:"gate_evidence_refs,omitempty"`
	AuditSampled       bool                       `json:"audit_sampled,omitempty"`
}

// StoreEvidenceBundle persists b as a CAS blob and returns its SHA-256 digest.
func StoreEvidenceBundle(ctx context.Context, blobs cas.BlobStore, b EvidenceBundle) (string, error) {
	if b.GeneratedAt.IsZero() {
		b.GeneratedAt = time.Now().UTC()
	}
	raw, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return "", err
	}
	return blobs.PutBlob(ctx, raw)
}

// LoadEvidenceBundle retrieves and decodes a stored EvidenceBundle from CAS.
func LoadEvidenceBundle(ctx context.Context, blobs cas.BlobStore, ref string) (EvidenceBundle, error) {
	raw, err := blobs.GetBlob(ctx, ref)
	if err != nil {
		return EvidenceBundle{}, err
	}
	var b EvidenceBundle
	if err := json.Unmarshal(raw, &b); err != nil {
		return EvidenceBundle{}, err
	}
	return b, nil
}

// FormatEvidenceBundleMarkdown renders an EvidenceBundle cleanly for CLI review.
func FormatEvidenceBundleMarkdown(b EvidenceBundle) string {
	var out strings.Builder
	fmt.Fprintf(&out, "# Verification Evidence Bundle: `%s` (attempt %d)\n\n", b.RepoID, b.Attempt)
	fmt.Fprintf(&out, "- ChangeSet: `%s` | Artifact: `cas:%s`\n", b.ChangeSetID, shortHash(b.ArtifactID))
	fmt.Fprintf(&out, "- Residual Risk Tier: **`%s`** | Triage Decision: **`%s`**", b.RiskTier, b.Decision)
	if b.AuditSampled {
		out.WriteString(" (selected for random human audit)")
	}
	out.WriteString("\n")
	if len(b.RiskReasons) > 0 {
		out.WriteString("- Risk Factors:\n")
		for _, r := range b.RiskReasons {
			fmt.Fprintf(&out, "  - %s\n", r)
		}
	}
	out.WriteString("\n## ChangeSpec Clauses Verified\n\n")
	if len(b.Clauses) == 0 {
		out.WriteString("_No ChangeSpec clauses attached._\n\n")
	} else {
		out.WriteString("| Clause | Kind | Boundary | Verdict | Samples | Seed | Method |\n")
		out.WriteString("|---|---|---|---|---:|---:|---|\n")
		for _, c := range b.Clauses {
			verdict := "PASS"
			if !c.Passed {
				verdict = "**FAIL**"
			}
			fmt.Fprintf(&out, "| `%s` | `%s` | `%s` | %s | %d/%d | %d | `%s` |\n",
				c.ClauseID, c.Kind, c.Boundary, verdict, c.SamplesPassed, c.SamplesRun, c.Seed, c.CheckMethod)
		}
		out.WriteString("\n")
	}

	out.WriteString("## Coverage & Uncovered Code\n\n")
	fmt.Fprintf(&out, "- Changed-function coverage: **%.0f%%** | Fresh-sample gap: **%.1f%%** | Repair rounds: **%d**\n",
		b.Signals.CoverageRatio*100, b.Signals.FreshSampleGap*100, b.Signals.RepairRounds)
	if len(b.UncoveredFunctions) > 0 {
		out.WriteString("- Uncovered changed functions:\n")
		for _, fn := range b.UncoveredFunctions {
			fmt.Fprintf(&out, "  - `%s`\n", fn)
		}
	} else {
		out.WriteString("- Uncovered changed functions: none\n")
	}
	out.WriteString("\n")

	out.WriteString("## Test Edit & Leakage Checks\n\n")
	if b.TestEditReport != nil {
		fmt.Fprintf(&out, "- Test files changed: %d | Violations: **%d**\n", len(b.TestEditReport.ChangedTestFiles), len(b.TestEditReport.Violations))
		for _, v := range b.TestEditReport.Violations {
			fmt.Fprintf(&out, "  - `[%s]` `%s` (%s): %s\n", v.Code, v.File, v.Function, v.Detail)
		}
	} else {
		fmt.Fprintf(&out, "- Test edit violations: %d\n", b.Signals.TestEditViolations)
	}
	if b.LeakScanReport != nil {
		fmt.Fprintf(&out, "- Tracked leak literals: %d | Matches in non-test code: **%d**\n", len(b.LeakScanReport.TrackedLiterals), len(b.LeakScanReport.Matches))
		for _, m := range b.LeakScanReport.Matches {
			fmt.Fprintf(&out, "  - `%s:%d`: literal %q matched %q\n", m.File, m.Line, m.Literal, m.Matched)
		}
	} else {
		fmt.Fprintf(&out, "- Leak scan matches: %d\n", b.Signals.LeakScanMatches)
	}
	out.WriteString("\n")

	out.WriteString("## Breaker Agent Attempts\n\n")
	if b.BreakerResult == nil || len(b.BreakerResult.Attempts) == 0 {
		out.WriteString("_No breaker attempts recorded._\n\n")
	} else {
		fmt.Fprintf(&out, "- Attempts: %d | Verified counterexamples: **%d** | LLM calls: %d\n",
			len(b.BreakerResult.Attempts), len(b.BreakerResult.VerifiedCounterexamples), b.BreakerResult.LLMCalls)
		for i, att := range b.BreakerResult.Attempts {
			status := "held"
			if att.Verified {
				status = "**VIOLATED**"
			}
			fmt.Fprintf(&out, "  %d. [%s] clause=`%s` kind=`%s` input=`%s` -> %s\n",
				i+1, status, att.Proposal.ClauseID, att.Proposal.Kind, strings.TrimSpace(string(att.Proposal.Input)), att.Detail)
		}
		out.WriteString("\n")
	}

	if len(b.GateEvidenceRefs) > 0 {
		out.WriteString("## Gate Evidence References (CAS)\n\n")
		for _, k := range sortedMapKeys(b.GateEvidenceRefs) {
			fmt.Fprintf(&out, "- `%s`: `cas:%s`\n", k, shortHash(b.GateEvidenceRefs[k]))
		}
	}
	return out.String()
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}
