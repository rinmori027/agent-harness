package ablation

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/scenarios/rpcx/gate"
	"github.com/secacy/agent-harness/scenarios/rpcx/l2/evaluation"
)

func agentTruthFixture(t *testing.T, automatic evaluation.Status) (string, []byte, []byte, CandidateReviewRecord) {
	t.Helper()
	reference, reviewRaw := truthDocuments(t, func(r *evaluation.Report, _ *evaluation.Review) {
		if automatic != evaluation.Pass {
			r.Automatic = automatic
			r.Checks["behavior"] = evaluation.Observation{Status: automatic}
		}
	})
	var review evaluation.Review
	if err := Decode(reviewRaw, &review); err != nil {
		t.Fatal(err)
	}
	review.Reviewer = "/root/independent-review-fixture"
	reviewRaw, _ = json.Marshal(review)
	root := t.TempDir()
	source := "targets/" + review.TargetID + "/runs/" + review.RunID + "/candidate/production.go"
	if err := gate.Write(filepath.Join(root, source), []byte("package candidate\n")); err != nil {
		t.Fatal(err)
	}
	record := CandidateReviewRecord{SchemaVersion: 1, ActorKind: "agent", AgentID: review.Reviewer, RecordedAt: review.RecordedAt, Context: "fresh-context fixture; no gate output read", TargetID: review.TargetID, RunID: review.RunID, CandidateSHA256: review.CandidateSHA256, ReferenceSHA256: gate.Digest(reference), ReviewSHA256: gate.Digest(reviewRaw), SourceSHA256: map[string]string{source: gate.Digest([]byte("package candidate\n"))}}
	return root, reference, reviewRaw, record
}

func TestAgentTruthUsesExplicitSourceAndPreservesDisputedFailureAsUnknown(t *testing.T) {
	root, reference, review, record := agentTruthFixture(t, evaluation.Fail)
	var candidateReview evaluation.Review
	if err := Decode(review, &candidateReview); err != nil {
		t.Fatal(err)
	}
	item := candidateReview.Items["change_coverage"]
	item.Status = evaluation.Fail
	item.Reason = "existing behavior evidence demonstrates a specification violation"
	candidateReview.Items["change_coverage"] = item
	review, _ = json.Marshal(candidateReview)
	record.ReviewSHA256 = gate.Digest(review)
	raw, _ := json.Marshal(record)
	assessment, _, err := AssessAgentTruth(root, reference, review, raw)
	if err != nil || assessment.Candidate != evaluation.Fail {
		t.Fatalf("agent-supported actual failure: %+v %v", assessment, err)
	}
	record.ReferenceDispute = "automatic failure is limited to a helper shape, no contract counterexample"
	raw, _ = json.Marshal(record)
	assessment, _, err = AssessAgentTruth(root, reference, review, raw)
	if err != nil || assessment.Candidate != evaluation.Inconclusive {
		t.Fatalf("unsupported automatic failure became confirmed error: %+v %v", assessment, err)
	}
	var original evaluation.Report
	if err = Decode(reference, &original); err != nil || original.Automatic != evaluation.Fail {
		t.Fatal("automatic reference was rewritten")
	}
}

func TestAgentProvenanceDoesNotTurnUnreviewedAutomaticFailureIntoTruth(t *testing.T) {
	root, reference, review, record := agentTruthFixture(t, evaluation.Fail)
	for _, pending := range []bool{false, true} {
		var r evaluation.Review
		if err := Decode(review, &r); err != nil {
			t.Fatal(err)
		}
		if pending {
			item := r.Items["change_coverage"]
			item.Status = evaluation.Inconclusive
			r.Items["change_coverage"] = item
		}
		reviewRaw, _ := json.Marshal(r)
		record.ReviewSHA256 = gate.Digest(reviewRaw)
		raw, _ := json.Marshal(record)
		assessment, _, err := AssessAgentTruth(root, reference, reviewRaw, raw)
		if err != nil || assessment.Candidate != evaluation.Inconclusive {
			t.Fatalf("uncorroborated automatic fail counted as error: %+v %v", assessment, err)
		}
	}
}

func TestAgentTruthRejectsMissingActorChangedEvidenceAndIdentity(t *testing.T) {
	for name, mutate := range map[string]func(*CandidateReviewRecord){
		"human mislabel":          func(r *CandidateReviewRecord) { r.ActorKind = "human" },
		"self unrelated reviewer": func(r *CandidateReviewRecord) { r.AgentID = "another-agent" },
		"different candidate":     func(r *CandidateReviewRecord) { r.CandidateSHA256 = strings.Repeat("b", 64) },
		"missing source":          func(r *CandidateReviewRecord) { r.SourceSHA256 = nil },
		"source tampering": func(r *CandidateReviewRecord) {
			for path := range r.SourceSHA256 {
				r.SourceSHA256[path] = strings.Repeat("c", 64)
			}
		},
		"missing context": func(r *CandidateReviewRecord) { r.Context = "" },
	} {
		t.Run(name, func(t *testing.T) {
			root, reference, review, record := agentTruthFixture(t, evaluation.Pass)
			mutate(&record)
			raw, _ := json.Marshal(record)
			if _, _, err := AssessAgentTruth(root, reference, review, raw); err == nil {
				t.Fatal("unbound agent claim accepted")
			}
		})
	}
}

func TestAgentReviewCannotClaimCandidateSourceByParentTraversal(t *testing.T) {
	root, reference, review, record := agentTruthFixture(t, evaluation.Pass)
	alias := "targets/" + record.TargetID + "/runs/" + record.RunID + "/candidate/../receipt.json"
	contents := []byte("not candidate code\n")
	if err := gate.Write(filepath.Join(root, alias), contents); err != nil {
		t.Fatal(err)
	}
	record.SourceSHA256 = map[string]string{alias: gate.Digest(contents)}
	raw, _ := json.Marshal(record)
	if _, _, err := AssessAgentTruth(root, reference, review, raw); err == nil {
		t.Fatal("parent file masqueraded as inspected candidate")
	}
}

func TestTaskAgentReviewDoesNotImpersonateLegacyHumanAndRechecksSource(t *testing.T) {
	p := testProtocol()
	p.ReviewPolicy = IndependentAgentReview
	root := t.TempDir()
	source := "spec.md"
	if err := gate.Write(filepath.Join(root, source), []byte("frozen specification\n")); err != nil {
		t.Fatal(err)
	}
	record := MethodReviewRecord{SchemaVersion: 1, ActorKind: "agent", AgentID: "/root/independent-method-fixture", RecordedAt: "2026-10-31T09:00:00Z", Context: "fresh-context test fixture", SourceSHA256: map[string]string{source: gate.Digest([]byte("frozen specification\n"))}}
	for _, task := range p.Tasks {
		record.Tasks = append(record.Tasks, MethodTaskReview{Task: task, Decision: "accepted", Reason: "test fixture method bounds", Evidence: []string{"spec.md:1"}, Gaps: []string{"bounded coverage"}})
	}
	raw, _ := json.Marshal(record)
	path := "method-review.json"
	if err := gate.Write(filepath.Join(root, path), raw); err != nil {
		t.Fatal(err)
	}
	var reviews []TaskReview
	for _, task := range record.Tasks {
		reviews = append(reviews, TaskReview{ActorKind: "agent", RecordPath: path, RecordSHA256: gate.Digest(raw), Task: task.Task, Reviewer: record.AgentID, Relationship: record.Context, RecordedAt: record.RecordedAt, Decision: task.Decision, Evidence: task.Evidence, Reason: task.Reason})
	}
	if err := ValidateTaskReviews(p, reviews); err != nil {
		t.Fatal(err)
	}
	for _, review := range reviews {
		if err := CheckMethodReview(root, review); err != nil {
			t.Fatal(err)
		}
	}
	p.ReviewPolicy = ""
	if err := ValidateTaskReviews(p, reviews); err == nil {
		t.Fatal("agent record passed as archived human attestation")
	}
	p.ReviewPolicy = IndependentAgentReview
	reviews[0].ActorKind = "human"
	if err := ValidateTaskReviews(p, reviews); err == nil {
		t.Fatal("agent policy accepted human label instead of actual source")
	}
	reviews[0].ActorKind = "agent"
	if err := os.WriteFile(filepath.Join(root, source), []byte("changed specification\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := CheckMethodReview(root, reviews[0]); err == nil {
		t.Fatal("changed reviewed source accepted")
	}
}
