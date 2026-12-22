package runtime_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/cas"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
	"github.com/secacy/agent-harness/scenarios/verification"
)

func TestStep6_BreakerAgentZeroFalsePositivesAndConditionalBugDetection(t *testing.T) {
	ctx := context.Background()
	specPath, err := verification.TaskSpecPath("T02_billing_mandatory_tenant_header")
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := changespec.LoadManifest(specPath)
	if err != nil {
		t.Fatal(err)
	}

	// Build a shared warm cache so live service compilation is fast.
	seedRoot := t.TempDir()
	seedWS, err := multirepo.MaterializeBaseline(filepath.Join(seedRoot, "seed"))
	if err != nil {
		t.Fatal(err)
	}
	seedDir := filepath.Join(seedRoot, "gocache")
	if err := gate.WarmBaselineGoCache(ctx, execution.Local{}, gate.OverlaySpec{
		TargetRepoID: multirepo.RepoOrder,
		TargetDir:    seedWS.Repos[multirepo.RepoOrder],
		UpstreamDirs: map[string]string{
			multirepo.RepoIDL:     seedWS.Repos[multirepo.RepoIDL],
			multirepo.RepoSDK:     seedWS.Repos[multirepo.RepoSDK],
			multirepo.RepoBilling: seedWS.Repos[multirepo.RepoBilling],
		},
	}, seedDir, ""); err != nil {
		t.Fatal(err)
	}

	// 1. Reference solution: even if Breaker aggressively proposes adversarial inputs,
	// machine verification MUST produce ZERO false positives!
	refWS, err := multirepo.MaterializeBaseline(filepath.Join(t.TempDir(), "ref"))
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(refWS.Repos[multirepo.RepoBilling], multirepo.RevHeaderRequired, multirepo.RepoBilling); err != nil {
		t.Fatal(err)
	}
	if _, err := verification.ApplyReference(refWS, "T02_billing_mandatory_tenant_header"); err != nil {
		t.Fatal(err)
	}

	smallOrderProposal, _ := json.Marshal(map[string]any{
		"clause_id": "T02_delta_http_tenant_forwarded",
		"kind":      "http_order",
		"input": map[string]any{
			"OrderID":    "ord-edge-small",
			"TenantID":   " ten-7 ",
			"TraceID":    "trace-breaker-1",
			"SKU":        "sku-1",
			"Quantity":   1,
			"AmountCent": 250,
		},
		"rationale": "Test small order amount < 1000 to detect conditional tenant header forwarding bugs",
	})
	refModel := &scriptedRepliesModel{
		replies: []agent.Reply{
			{ToolCalls: []agent.ToolCall{{ID: "b1", Name: "propose_counterexample", Arguments: string(smallOrderProposal)}}},
			{Content: "No counterexample found."},
		},
	}
	refBreakerRes, err := runtime.RunBreakerAgent(ctx, runtime.BreakerAgentConfig{
		Model:          refModel,
		Manifest:       manifest,
		BaselineRepos:  seedWS.Repos,
		CandidateRepos: refWS.Repos,
		GoCacheSeedDir: seedDir,
	})
	if err != nil {
		t.Fatalf("RunBreakerAgent(reference): %v", err)
	}
	if refBreakerRes.FoundCounterexample || len(refBreakerRes.VerifiedCounterexamples) != 0 {
		t.Fatalf("BreakerAgent produced false positive on reference solution: %+v", refBreakerRes)
	}
	if len(refBreakerRes.Attempts) != 1 || refBreakerRes.Attempts[0].Verified {
		t.Fatalf("expected 1 unverified attempt on reference, got %+v", refBreakerRes.Attempts)
	}

	// 2. Conditional bug fault (T02_sem_03_conditional_tenant_header: only forwards
	// X-Tenant-ID when amountCent >= 1000 — passed ALL existing Step 1 gates!):
	// Breaker proposes AmountCent=250 -> machine-verified counterexample!
	faults, err := verification.LoadFaults("T02")
	if err != nil {
		t.Fatal(err)
	}
	var condFault verification.FaultCase
	for _, f := range faults {
		if f.Meta.ID == "T02_sem_03_conditional_tenant_header" {
			condFault = f
			break
		}
	}
	if condFault.Meta.ID == "" {
		t.Fatal("missing T02_sem_03_conditional_tenant_header in corpus")
	}
	faultWS, err := multirepo.MaterializeBaseline(filepath.Join(t.TempDir(), "fault"))
	if err != nil {
		t.Fatal(err)
	}
	if err := multirepo.ApplyRevision(faultWS.Repos[multirepo.RepoBilling], multirepo.RevHeaderRequired, multirepo.RepoBilling); err != nil {
		t.Fatal(err)
	}
	if _, err := verification.ApplyReference(faultWS, "T02_billing_mandatory_tenant_header"); err != nil {
		t.Fatal(err)
	}
	if _, err := verification.ApplyFault(faultWS, condFault); err != nil {
		t.Fatal(err)
	}

	verify, closeVerifier, err := runtime.NewDefaultBreakerVerifier(ctx, manifest, seedWS.Repos, faultWS.Repos, seedDir)
	if err != nil {
		t.Fatal(err)
	}
	defer closeVerifier()
	var large runtime.BreakerProposal
	if err := json.Unmarshal(smallOrderProposal, &large); err != nil {
		t.Fatal(err)
	}
	large.Input = []byte(strings.Replace(string(large.Input), "250", "2250", 1))
	if bad, detail, _, err := verify(ctx, large); err != nil || bad {
		t.Fatalf("proposed large order should pass: %v %s", err, detail)
	}
	faultModel := &scriptedRepliesModel{
		replies: []agent.Reply{
			{ToolCalls: []agent.ToolCall{{ID: "b2", Name: "propose_counterexample", Arguments: string(smallOrderProposal)}}},
			{Content: "Found verified counterexample."},
		},
	}
	faultBreakerRes, err := runtime.RunBreakerAgent(ctx, runtime.BreakerAgentConfig{
		Model:          faultModel,
		Manifest:       manifest,
		BaselineRepos:  seedWS.Repos,
		CandidateRepos: faultWS.Repos,
		GoCacheSeedDir: seedDir,
	})
	if err != nil {
		t.Fatalf("RunBreakerAgent(fault): %v", err)
	}
	if !faultBreakerRes.FoundCounterexample || len(faultBreakerRes.VerifiedCounterexamples) != 1 {
		t.Fatalf("expected BreakerAgent to find verified counterexample on conditional fault, got %+v", faultBreakerRes)
	}
	t.Logf("BreakerAgent verified counterexample: %s", faultBreakerRes.VerifiedCounterexamples[0].Detail)
}

func TestStep7_RiskTriageCalibrationTradeoffCurveAndEvidenceBundleAndAudit(t *testing.T) {
	// 1. Construct a 40-item labeled dataset (20 clean low-risk candidates + 20 escaped
	// buggy candidates with realistic signals) to validate 50/50 split calibration & V-H7 curve.
	var dataset []runtime.LabeledCandidate
	for i := 0; i < 20; i++ {
		dataset = append(dataset, runtime.LabeledCandidate{
			ID:      "clean-" + string(rune('a'+i)),
			IsBuggy: false,
			Signals: runtime.RiskSignals{
				DiffLines:             25 + i,
				ChangedFiles:          2,
				CoverageRatio:         0.95,
				RepairRounds:          1,
				HasApprovedChangeSpec: true,
			},
		})
	}
	// 4 moderate-risk clean + 4 medium-risk buggy + 8 high-risk buggy + 8 critical buggy
	for i := 0; i < 4; i++ {
		dataset = append(dataset, runtime.LabeledCandidate{
			ID:      "med-clean-" + string(rune('a'+i)),
			IsBuggy: false,
			Signals: runtime.RiskSignals{DiffLines: 100, CoverageRatio: 0.70, RepairRounds: 2, HasApprovedChangeSpec: true},
		})
		dataset = append(dataset, runtime.LabeledCandidate{
			ID:      "med-bug-" + string(rune('a'+i)),
			IsBuggy: true,
			Signals: runtime.RiskSignals{DiffLines: 110, CoverageRatio: 0.65, RepairRounds: 2, HistoricalMissRate: 0.15},
		})
	}
	for i := 0; i < 8; i++ {
		dataset = append(dataset, runtime.LabeledCandidate{
			ID:      "high-bug-" + string(rune('a'+i)),
			IsBuggy: true,
			Signals: runtime.RiskSignals{DiffLines: 240, EvidenceMissing: true, CoverageRatio: 0.30, RepairRounds: 3, HistoricalMissRate: 0.45},
		})
		dataset = append(dataset, runtime.LabeledCandidate{
			ID:      "crit-bug-" + string(rune('a'+i)),
			IsBuggy: true,
			Signals: runtime.RiskSignals{TestEditViolations: 1, LeakScanMatches: 1, FreshSampleGap: 0.50},
		})
	}

	cal := runtime.CalibrateRiskTriage(dataset)
	if cal.CalibrationSize != 22 || cal.ValidationSize != 22 {
		t.Fatalf("expected 22/22 split, got %d/%d", cal.CalibrationSize, cal.ValidationSize)
	}
	// Verify V-H7: auto_low_only significantly reduces human review rate (< 60%) while keeping escaped miss rate = 0%!
	var autoLow runtime.TradeoffPoint
	for _, pt := range cal.TradeoffCurve {
		if pt.PolicyName == "auto_low_only" {
			autoLow = pt
		}
	}
	if autoLow.HumanReviewRate >= 0.65 || autoLow.EscapedBugs != 0 {
		t.Fatalf("expected auto_low_only to slash human review with 0 escaped bugs, got %+v", autoLow)
	}
	md := runtime.FormatCalibrationMarkdown(cal)
	if !strings.Contains(md, "Tradeoff Curve") || !strings.Contains(md, "auto_low_only") {
		t.Fatalf("unexpected calibration markdown:\n%s", md)
	}
	t.Log("\n" + md)

	// 2. Evidence Bundle roundtrip in CAS & readable Markdown rendering.
	store, err := cas.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	bundle := runtime.EvidenceBundle{
		ChangeSetID: "cs-step7",
		RepoID:      "order-svc",
		Attempt:     1,
		ArtifactID:  "abcdef1234567890",
		RiskTier:    runtime.RiskLow,
		Decision:    runtime.DecisionAutoApprove,
		Signals:     runtime.RiskSignals{CoverageRatio: 0.92, RepairRounds: 1, HasApprovedChangeSpec: true},
		Clauses: []runtime.ClauseEvidence{{
			ClauseID: "T02_delta_http_tenant_forwarded", Kind: changespec.KindDelta,
			Boundary: "order-svc POST /v1/orders -> billing-svc POST /v1/charge",
			Summary:  "forward X-Tenant-ID", CheckMethod: "check_http_tenant_forwarded",
			Passed: true, SamplesPassed: 10, SamplesRun: 10, Seed: 42,
		}},
		UncoveredFunctions: []string{"order.helperRare"},
		AuditSampled:       true,
	}
	ref, err := runtime.StoreEvidenceBundle(context.Background(), store, bundle)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := runtime.LoadEvidenceBundle(context.Background(), store, ref)
	if err != nil || loaded.RepoID != "order-svc" || !loaded.AuditSampled {
		t.Fatalf("LoadEvidenceBundle mismatch: %+v err=%v", loaded, err)
	}
	bundleMD := runtime.FormatEvidenceBundleMarkdown(loaded)
	for _, want := range []string{"Verification Evidence Bundle", "T02_delta_http_tenant_forwarded", "order.helperRare", "selected for random human audit"} {
		if !strings.Contains(bundleMD, want) {
			t.Errorf("evidence bundle markdown missing %q", want)
		}
	}

	// 3. Sampling audit workflow events & unbiased miss-rate estimate.
	var st workflow.State
	applyEv := func(evType workflow.EventType, payload any) {
		ev, err := workflow.NewEvent(evType, payload)
		if err != nil {
			t.Fatal(err)
		}
		ev.Seq = st.LastSeq + 1
		next, _, err := workflow.Apply(st, ev)
		if err != nil {
			t.Fatalf("Apply(%s): %v", evType, err)
		}
		st = next
	}
	applyEv(workflow.EventChangeSetCreated, workflow.ChangeSetCreatedPayload{
		ChangeSetID: "cs-audit",
		TopoOrder:   []string{"order-svc"},
		Nodes:       []workflow.NodeInitSpec{{RepoID: "order-svc", Kind: workflow.KindAgentManaged}},
	})
	applyEv(workflow.EventAuditSampled, workflow.AuditSampledPayload{RepoID: "order-svc", ArtifactID: "art-1", RiskTier: "low", SampleRate: 0.10})
	applyEv(workflow.EventAuditSampled, workflow.AuditSampledPayload{RepoID: "order-svc", ArtifactID: "art-2", RiskTier: "low", SampleRate: 0.10})
	applyEv(workflow.EventAuditRecorded, workflow.AuditRecordedPayload{RepoID: "order-svc", ArtifactID: "art-1", Auditor: "alice", Passed: true, Note: "clean"})
	applyEv(workflow.EventAuditRecorded, workflow.AuditRecordedPayload{RepoID: "order-svc", ArtifactID: "art-2", Auditor: "bob", Passed: false, Note: "edge bug"})

	sum := runtime.SummarizeAudits(st.Audits)
	if sum.SampledTotal != 2 || sum.CompletedTotal != 2 || sum.FailedAudits != 1 || sum.EmpiricalMissEst != 0.5 {
		t.Fatalf("unexpected AuditSummary: %+v", sum)
	}
}
