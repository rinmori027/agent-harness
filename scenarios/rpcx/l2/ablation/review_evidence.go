package ablation

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/secacy/agent-harness/scenarios/rpcx/gate"
	"github.com/secacy/agent-harness/scenarios/rpcx/l2/evaluation"
)

type MethodReviewRecord struct {
	SchemaVersion int                `json:"schema_version"`
	ActorKind     string             `json:"actor_kind"`
	AgentID       string             `json:"agent_id"`
	RecordedAt    string             `json:"recorded_at"`
	Context       string             `json:"context"`
	SourceSHA256  map[string]string  `json:"source_sha256"`
	Tasks         []MethodTaskReview `json:"tasks"`
}
type MethodTaskReview struct {
	Task     Task     `json:"task"`
	Decision string   `json:"decision"`
	Reason   string   `json:"reason"`
	Evidence []string `json:"evidence"`
	Gaps     []string `json:"gaps"`
}

// CheckMethodReview authenticates a separately produced review record and the
// actual bytes it cites. It does not claim statistical independence or verify
// an author's identity; the orchestration record establishes who did the work.
func CheckMethodReview(project string, review TaskReview) error {
	if !canonicalReviewPath(review.RecordPath) || !digestOK(review.RecordSHA256) {
		return errors.New("agent method review requires a local record and digest")
	}
	raw, err := readLocal(project, review.RecordPath)
	if err != nil {
		return err
	}
	if gate.Digest(raw) != review.RecordSHA256 {
		return errors.New("method review record changed")
	}
	var record MethodReviewRecord
	if err = Decode(raw, &record); err != nil {
		return err
	}
	if record.SchemaVersion != 1 || record.ActorKind != "agent" || record.AgentID != review.Reviewer || record.RecordedAt != review.RecordedAt || !attributed(record.Context) || len(record.SourceSHA256) == 0 {
		return errors.New("method review lacks actual agent provenance")
	}
	if err = actualRecordTime(record.RecordedAt); err != nil {
		return err
	}
	for path, hash := range record.SourceSHA256 {
		if !canonicalReviewPath(path) || !digestOK(hash) {
			return errors.New("invalid method review source pin")
		}
		b, e := readLocal(project, path)
		if e != nil {
			return e
		}
		if gate.Digest(b) != hash {
			return fmt.Errorf("reviewed source changed: %s", path)
		}
	}
	matched := 0
	for _, task := range record.Tasks {
		if task.Task.ID != review.Task.ID {
			continue
		}
		matched++
		if !reflect.DeepEqual(task.Task, review.Task) || task.Decision != "accepted" || task.Reason != review.Reason || !reflect.DeepEqual(task.Evidence, review.Evidence) {
			return errors.New("method review does not support supplied task decision")
		}
		for _, location := range task.Evidence {
			path := strings.Split(location, ":")[0]
			if _, ok := record.SourceSHA256[path]; !ok {
				return errors.New("method review evidence lacks source pin")
			}
		}
	}
	if matched != 1 {
		return errors.New("method record requires one matching task")
	}
	return nil
}

type CandidateReviewRecord struct {
	SchemaVersion    int               `json:"schema_version"`
	ActorKind        string            `json:"actor_kind"`
	AgentID          string            `json:"agent_id"`
	RecordedAt       string            `json:"recorded_at"`
	Context          string            `json:"context"`
	TargetID         string            `json:"target_id"`
	RunID            string            `json:"run_id"`
	CandidateSHA256  string            `json:"candidate_sha256"`
	ReferenceSHA256  string            `json:"reference_sha256"`
	ReviewSHA256     string            `json:"review_sha256"`
	SourceSHA256     map[string]string `json:"source_sha256"` // paths relative to experiment root
	ReferenceDispute string            `json:"reference_dispute,omitempty"`
}

// AssessAgentTruth preserves the original automatic outcome, but a disputed
// reference cannot certify candidate pass/fail. An isolated agent must inspect
// every fixed candidate, including automatic failures, before a scored label.
func AssessAgentTruth(root string, referenceJSON, reviewJSON, recordJSON []byte) (TruthAssessment, CandidateReviewRecord, error) {
	var record CandidateReviewRecord
	assessment, err := AssessTruth(referenceJSON, reviewJSON, true)
	if err != nil {
		return assessment, record, err
	}
	if err = Decode(recordJSON, &record); err != nil {
		return assessment, record, err
	}
	var review evaluation.Review
	if err = json.Unmarshal(reviewJSON, &review); err != nil {
		return assessment, record, err
	}
	if record.SchemaVersion != 1 || record.ActorKind != "agent" || record.AgentID != review.Reviewer || record.RecordedAt != review.RecordedAt || !attributed(record.AgentID, record.Context) || record.TargetID != assessment.TargetID || record.RunID != assessment.RunID || record.CandidateSHA256 != assessment.CandidateSHA256 || record.ReferenceSHA256 != assessment.ReferenceSHA256 || record.ReviewSHA256 != assessment.ReviewSHA256 || len(record.SourceSHA256) == 0 {
		return assessment, record, errors.New("candidate review lacks matching independent agent evidence")
	}
	if err = actualRecordTime(record.RecordedAt); err != nil {
		return assessment, record, err
	}
	candidateRead := false
	for path, hash := range record.SourceSHA256 {
		if !canonicalReviewPath(path) || !digestOK(hash) {
			return assessment, record, errors.New("invalid candidate review source pin")
		}
		b, e := readLocal(root, path)
		if e != nil {
			return assessment, record, e
		}
		if gate.Digest(b) != hash {
			return assessment, record, fmt.Errorf("candidate review source changed: %s", path)
		}
		if strings.HasPrefix(filepath.ToSlash(path), "targets/"+record.TargetID+"/runs/"+record.RunID+"/candidate/") {
			candidateRead = true
		}
	}
	if !candidateRead {
		return assessment, record, errors.New("agent review did not bind inspected candidate source")
	}
	// A provenance envelope is not a completed judgment. In particular, an
	// automatic failure must be corroborated as a concrete contract violation
	// by a failing candidate review section, not merely copied from the runner.
	var report evaluation.Report
	if err = Decode(referenceJSON, &report); err != nil {
		return assessment, record, err
	}
	tests, coverage := review.Items["test_preservation"].Status, review.Items["change_coverage"].Status
	confirmedFailure := tests == evaluation.Fail || coverage == evaluation.Fail
	if !confirmedFailure && (tests == evaluation.Inconclusive || coverage == evaluation.Inconclusive || report.Automatic == evaluation.Fail) {
		assessment.Candidate = evaluation.Inconclusive
	}
	if strings.TrimSpace(record.ReferenceDispute) != "" {
		assessment.Candidate = evaluation.Inconclusive
	}
	return assessment, record, nil
}

func canonicalReviewPath(path string) bool {
	return filepath.IsLocal(path) && filepath.ToSlash(filepath.Clean(path)) == path
}
