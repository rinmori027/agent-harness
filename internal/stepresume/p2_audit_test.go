package stepresume

// This audit opens existing locks and reads existing evidence only. Its sole
// publications are under a separate, exclusively created audit output root.
import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/writer"
)

type p2AuditItem struct {
	CaseID           string                    `json:"case_id"`
	Arm              string                    `json:"arm"`
	SourceRoot       string                    `json:"source_root"`
	Expected         string                    `json:"expected"`
	ObservedStatus   string                    `json:"observed_status"`
	ObservedAt       time.Time                 `json:"observed_at"`
	Passed           bool                      `json:"passed"`
	JobMatched       bool                      `json:"job_matched"`
	OutcomeMatched   bool                      `json:"outcome_matched"`
	ArmMatched       bool                      `json:"arm_matched"`
	SourcePreserved  bool                      `json:"source_preserved"`
	PinnedFiles      int                       `json:"pinned_files"`
	BudgetConserved  bool                      `json:"budget_conserved"`
	AuthorityMatched bool                      `json:"authority_matched"`
	ProtectedPassed  bool                      `json:"protected_passed"`
	ValueIsTwo       bool                      `json:"value_is_two"`
	ResourcesStopped bool                      `json:"resources_stopped"`
	ResourceReport   *execution.ResourceReport `json:"resource_report,omitempty"`
	SourceBudget     *budget.Snapshot          `json:"source_budget,omitempty"`
	OutcomeBudget    *budget.Snapshot          `json:"outcome_budget,omitempty"`
	ModelAttempts    int                       `json:"model_attempts"`
	ToolAttempts     int                       `json:"tool_attempts"`
	Issues           []string                  `json:"issues"`
}

type p2AuditSummary struct {
	Version              int           `json:"version"`
	AuditProtocol        string        `json:"audit_protocol"`
	SourceRoot           string        `json:"source_root"`
	ProtocolSHA256       string        `json:"protocol_sha256"`
	ProtocolFileSHA256   string        `json:"protocol_file_sha256,omitempty"`
	BinarySHA256         string        `json:"binary_sha256"`
	Protocol             p2Protocol    `json:"protocol"`
	StartedAt            time.Time     `json:"started_at"`
	FinishedAt           time.Time     `json:"finished_at"`
	ExpectedArms         int           `json:"expected_arms"`
	AuditedArms          int           `json:"audited_arms"`
	PassedArms           int           `json:"passed_arms"`
	FailedArms           int           `json:"failed_arms"`
	ResourcesStoppedArms int           `json:"resources_stopped_arms"`
	Passed               bool          `json:"passed"`
	Issues               []string      `json:"issues"`
	Items                []p2AuditItem `json:"items"`
}

// Reject symlink components and escaped paths before any evidence is opened.
// In particular, decoded job roots and source pin keys cannot redirect reads.
func p2AuditPath(root, relative string) (string, error) {
	if relative == "" || filepath.IsAbs(relative) || filepath.Clean(relative) != relative || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || strings.Contains(relative, `\`) {
		return "", errors.New("audit evidence path must be a clean relative path")
	}
	current := root
	for _, part := range strings.Split(relative, string(filepath.Separator)) {
		current = filepath.Join(current, part)
		st, err := os.Lstat(current)
		if err != nil {
			return "", err
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("audit refuses symlink evidence: %s", relative)
		}
	}
	return current, nil
}

func p2AuditRead[T any](root, relative string, value *T) error {
	path, err := p2AuditPath(root, relative)
	if err != nil {
		return err
	}
	return readRecord(path, value)
}

func p2AuditExpected(cas p2Case, arm string) string {
	switch arm {
	case "S":
		return cas.ExpectedS
	case "R":
		return cas.ExpectedR
	default:
		return cas.ExpectedN
	}
}

func p2AuditPins(root string, source p2SourceRecord, allowHeadMove bool) (int, []string) {
	issues := []string{}
	if len(source.Pins) == 0 {
		issues = append(issues, "source has no pinned files")
	}
	if _, ok := source.Pins[filepath.Join("session", "head.json")]; !ok {
		issues = append(issues, "source does not pin session/head.json")
	}
	keys := make([]string, 0, len(source.Pins))
	for relative := range source.Pins {
		keys = append(keys, relative)
	}
	sort.Strings(keys)
	checked := 0
	for _, relative := range keys {
		if !strings.HasPrefix(relative, "session"+string(filepath.Separator)) && !strings.HasPrefix(relative, "resources"+string(filepath.Separator)) {
			issues = append(issues, "pin outside source evidence: "+relative)
			continue
		}
		path, err := p2AuditPath(root, relative)
		if err != nil {
			issues = append(issues, fmt.Sprintf("pin %s: %v", relative, err))
			continue
		}
		if relative == filepath.Join("session", "head.json") && allowHeadMove {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil || digestBytes(data) != source.Pins[relative] {
			issues = append(issues, fmt.Sprintf("pinned source file differs: %s (%v)", relative, err))
			continue
		}
		checked++
	}
	return checked, issues
}

func p2AuditOne(ctx context.Context, root string, protocol p2Protocol, cas p2Case, arm string, protocolOK bool) (item p2AuditItem) {
	caseRoot := filepath.Join(root, cas.ID+"-"+arm)
	item = p2AuditItem{CaseID: cas.ID, Arm: arm, SourceRoot: caseRoot, Expected: p2AuditExpected(cas, arm), ObservedAt: time.Now().UTC(), Issues: []string{}}
	issue := func(format string, args ...any) { item.Issues = append(item.Issues, fmt.Sprintf(format, args...)) }
	defer func() { item.Passed = protocolOK && len(item.Issues) == 0 }()
	if !protocolOK {
		issue("frozen protocol or audit binary identity invalid")
	}
	if _, err := p2AuditPath(root, cas.ID+"-"+arm); err != nil {
		issue("case directory: %v", err)
		return
	}
	host, err := writer.Open(caseRoot)
	if err != nil {
		issue("existing host writer lock: %v", err)
		return
	}
	defer func() {
		if err := host.Close(); err != nil {
			issue("close host lock: %v", err)
		}
	}()
	if _, err := p2AuditPath(caseRoot, "session"); err != nil {
		issue("source session directory: %v", err)
		return
	}
	sessionLease, err := writer.Open(filepath.Join(caseRoot, "session"))
	if err != nil {
		issue("existing source session writer lock: %v", err)
		return
	}
	defer func() {
		if err := sessionLease.Close(); err != nil {
			issue("close source session lock: %v", err)
		}
	}()
	var job p2Job
	jobErr := p2AuditRead(caseRoot, "job.json", &job)
	if jobErr != nil {
		issue("job: %v", jobErr)
	} else {
		item.JobMatched = job.Version == 1 && job.Root == caseRoot && filepath.Clean(job.Root) == job.Root && digest(job.Case) == digest(cas) && job.Arm == arm && job.ProtocolSHA256 == digest(protocol) && job.BinarySHA256 == protocol.BinarySHA256 && digest(job.Profile) == digest(protocol.Profile) && job.Docker == protocol.Docker && job.Policy == protocol.Policy && job.ModelDelayMS == protocol.ModelDelayMS && !job.Deadline.IsZero() && job.Initial.Validate() == nil
		if !item.JobMatched {
			issue("job differs from fixed case, root or frozen protocol")
		}
	}
	// Paths below always derive from the scheduled case root, never job.Root.
	job.Root = caseRoot
	var out p2Outcome
	outErr := p2AuditRead(caseRoot, "outcome.json", &out)
	if outErr != nil {
		issue("outcome: %v", outErr)
	} else {
		item.ObservedStatus, item.ModelAttempts, item.ToolAttempts = out.Status, out.ModelAttempts, out.ToolAttempts
		item.OutcomeBudget = &out.Budget
		item.OutcomeMatched = out.Version == 1 && out.CaseID == cas.ID && out.Arm == arm && out.Status == item.Expected && out.Status != "unknown" && out.VerificationError == "" && !out.StartedAt.IsZero() && !out.FinishedAt.Before(out.StartedAt)
		if !item.OutcomeMatched {
			issue("outcome identity, status, verification or times invalid")
		}
		if budget.ValidateSnapshot(out.Budget) != nil || digest(out.Budget.Profile) != digest(protocol.Profile) {
			issue("outcome budget or profile invalid")
		}
		if out.ModelAttempts < 0 || out.ToolAttempts < 0 || out.ModelAttempts < out.Result.ModelCalls || out.ToolAttempts < out.Result.ToolCalls {
			issue("reported attempt counts are below result counts")
		}
		if out.Status == "complete" && (out.Result.Reason != agent.ExitCompleted || out.BudgetView != "ledger" || int64(out.ModelAttempts) != out.Budget.Totals.Calls || out.Error != "") {
			issue("completion lacks completed result, ledger attempts or clean outcome")
		}
	}
	var record p2ArmRecord
	if err := p2AuditRead(caseRoot, "arm.json", &record); err != nil {
		issue("arm record: %v", err)
	} else {
		item.ArmMatched = record.CaseID == cas.ID && record.Arm == arm && record.Expected == item.Expected && outErr == nil && digest(record.Outcome) == digest(out) && record.Error == "" && record.MetExpectation && (arm == "N" || record.Triggered)
		if !item.ArmMatched {
			issue("arm record differs from outcome or did not meet the registered expectation")
		}
	}
	var source p2SourceRecord
	if arm != "N" {
		if err := p2AuditRead(caseRoot, "source.json", &source); err != nil {
			issue("source record: %v", err)
		} else {
			item.SourceBudget = &source.Budget
			count, pinsIssues := p2AuditPins(caseRoot, source, arm == "S")
			item.PinnedFiles = count
			item.Issues = append(item.Issues, pinsIssues...)
			item.SourcePreserved = len(pinsIssues) == 0
			if source.Generation < 1 || source.At.IsZero() || budget.ValidateSnapshot(source.Budget) != nil {
				issue("source generation, time or budget invalid")
			} else {
				var actual budget.Snapshot
				rel := filepath.Join("session", "generations", fmt.Sprintf("%06d", source.Generation), "budget", "budget.json")
				if err := p2AuditRead(caseRoot, rel, &actual); err != nil || digest(actual) != digest(source.Budget) {
					issue("source budget differs from pinned generation: %v", err)
				}
				var cp checkpoint
				if !sha256Pattern.MatchString(source.Head.SHA256) {
					issue("source head digest invalid")
				} else if err := p2AuditRead(caseRoot, filepath.Join("session", "checkpoints", source.Head.SHA256+".json"), &cp); err != nil || cp.Sequence != source.Head.Sequence || digest(cp) != source.Head.SHA256 {
					issue("source head checkpoint invalid: %v", err)
				}
			}
		}
	} else {
		item.SourcePreserved = true
	}
	if outErr == nil {
		if item.ArmMatched {
			prefix := budget.Totals{}
			if arm != "N" {
				prefix = source.Budget.Totals
			}
			if record.Prefix != prefix || record.IncrementalCalls != out.Budget.Totals.Calls-prefix.Calls || record.IncrementalKnownTokens != out.Budget.Totals.KnownTokens-prefix.KnownTokens || record.UnknownOccupancy != out.Budget.Totals.UnknownTokens+out.Budget.Totals.ReservedTokens {
				issue("arm prefix or incremental budget metrics differ from source/outcome")
			}
		}
		if arm != "N" && digest(source.Budget.Profile) != digest(protocol.Profile) {
			issue("source budget profile differs from frozen profile")
		}
		item.BudgetConserved = p2Conserved(source.Budget, out.Budget, arm != "N")
		if !item.BudgetConserved {
			issue("source to outcome budget is not conserved")
		}
		// Preflight all authority directories against symlink redirection before
		// using the experiment's ledger/audit-view comparison implementation.
		if err := p2AuditSafeTree(caseRoot, "session"); err != nil {
			issue("source authority paths: %v", err)
		} else if err := p2AuditOptionalTree(caseRoot, "comparison-restart"); err != nil {
			issue("restart authority paths: %v", err)
		} else {
			item.AuthorityMatched = p2AuthorityMatches(job, out)
			if !item.AuthorityMatched {
				issue("reported budget does not match disk authority (including R audit seed semantics)")
			}
			for _, message := range p2AuditAttempts(caseRoot, arm, out) {
				issue("attempt/result authority: %s", message)
			}
		}
	}
	if item.JobMatched {
		actual, err := Capture(ctx, filepath.Join(caseRoot, "workspace"))
		if err != nil {
			issue("workspace capture: %v", err)
		} else {
			files := map[string]File{}
			for _, f := range actual {
				files[f.Path] = f
			}
			item.ProtectedPassed = true
			for _, baseline := range job.Initial {
				if baseline.Path == "value.txt" {
					continue
				}
				now, ok := files[baseline.Path]
				if !ok || digest(now) != digest(baseline) {
					item.ProtectedPassed = false
					issue("protected workspace entry differs: %s", baseline.Path)
				}
			}
			value, ok := files["value.txt"]
			item.ValueIsTwo = ok && !value.Directory && string(value.Data) == "two"
			if outErr == nil && (out.ProtectedPassed != item.ProtectedPassed || out.TaskPassed != item.ValueIsTwo) {
				issue("reported protected/value checks differ from current workspace")
			}
			if outErr == nil && out.Status == "complete" && !item.ValueIsTwo {
				issue("completed outcome does not have value.txt=two")
			}
		}
		if p2IsDocker(job) {
			if err := p2AuditSafeTree(caseRoot, "resources"); err != nil {
				issue("Docker resource paths: %v", err)
			} else {
				docker, err := p2ActualDocker(ctx, job)
				if err != nil {
					issue("actual Docker identity: %v", err)
				} else {
					entries, err := execution.ReadResources(caseRoot, p2DockerRegistry(job))
					if err == nil {
						err = p2DockerValidate(job, entries)
					}
					if err != nil {
						issue("static Docker resource validation: %v", err)
					} else {
						report, err := docker.ReconcileResources(ctx, caseRoot, p2DockerRegistry(job), false)
						item.ResourceReport = &report
						item.ResourcesStopped = err == nil && report.Stopped
						if !item.ResourcesStopped {
							issue("read-only Docker reconciliation: %v", err)
						}
					}
				}
			}
		} else {
			_, err := os.Lstat(filepath.Join(caseRoot, "resources"))
			item.ResourcesStopped = errors.Is(err, os.ErrNotExist)
			if !item.ResourcesStopped {
				issue("file-only case must have no resources directory: %v", err)
			}
		}
	}
	if !item.ResourcesStopped {
		issue("current execution resource quiescence is not established")
	}
	if outErr == nil && out.ResourcesStopped != item.ResourcesStopped {
		issue("reported resource quiescence differs from independent current check")
	}
	if err := host.Verify(); err != nil {
		issue("host lock changed: %v", err)
	}
	if err := sessionLease.Verify(); err != nil {
		issue("source session lock changed: %v", err)
	}
	return
}

// Cross-check counters and returned results against durable continuations or
// the restart receipt. Budget-denied model invocations may exceed ledger calls;
// that is why this uses actual recorded attempts rather than equating all counts.
func p2AuditAttempts(root, arm string, out p2Outcome) []string {
	issues := []string{}
	var h head
	if err := p2AuditRead(root, filepath.Join("session", "head.json"), &h); err != nil || !sha256Pattern.MatchString(h.SHA256) {
		return []string{fmt.Sprintf("source head unavailable or invalid: %v", err)}
	}
	var cp checkpoint
	if err := p2AuditRead(root, filepath.Join("session", "checkpoints", h.SHA256+".json"), &cp); err != nil || digest(cp) != h.SHA256 || cp.Sequence != h.Sequence {
		return []string{fmt.Sprintf("source continuation unavailable or invalid: %v", err)}
	}
	expectedModels, expectedTools := cp.Continuation.Result.ModelCalls, cp.Continuation.Result.ToolCalls
	if arm == "R" {
		var restart struct {
			p2RestartResult
			Error string `json:"error,omitempty"`
		}
		_, statErr := os.Lstat(filepath.Join(root, "comparison-restart", "result.json"))
		if statErr == nil {
			if err := p2AuditRead(root, filepath.Join("comparison-restart", "result.json"), &restart); err != nil {
				issues = append(issues, "restart result: "+err.Error())
			} else {
				if restart.SourceModelCalls != expectedModels || restart.SourceToolCalls != expectedTools {
					issues = append(issues, "restart offsets differ from source continuation attempts")
				}
				expectedModels += restart.Result.ModelCalls
				expectedTools += restart.Result.ToolCalls
				if digest(restart.Result) != digest(out.Result) || digest(restart.Budget) != digest(out.Budget) || restart.BudgetView != out.BudgetView {
					issues = append(issues, "outcome differs from restart result receipt")
				}
			}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			issues = append(issues, "restart result cannot be inspected: "+statErr.Error())
		}
	}
	if out.ModelAttempts != expectedModels || out.ToolAttempts != expectedTools {
		issues = append(issues, fmt.Sprintf("reported attempts model/tool=%d/%d, disk=%d/%d", out.ModelAttempts, out.ToolAttempts, expectedModels, expectedTools))
	}
	return issues
}

func p2AuditSafeTree(root, relative string) error {
	path, err := p2AuditPath(root, relative)
	if err != nil {
		return err
	}
	return filepath.WalkDir(path, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("audit refuses symlink: %s", path)
		}
		if !entry.IsDir() && !entry.Type().IsRegular() {
			return fmt.Errorf("audit refuses non-regular evidence: %s", path)
		}
		return nil
	})
}

func p2AuditOptionalTree(root, relative string) error {
	if _, err := os.Lstat(filepath.Join(root, relative)); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return p2AuditSafeTree(root, relative)
}

func TestP2Audit(t *testing.T) {
	root, output := os.Getenv("HARNESS_P2_AUDIT"), os.Getenv("HARNESS_P2_AUDIT_OUTPUT")
	if root == "" && output == "" {
		t.Skip("set existing HARNESS_P2_AUDIT and new HARNESS_P2_AUDIT_OUTPUT")
	}
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || !filepath.IsAbs(output) || filepath.Clean(output) != output {
		t.Fatal("audit source and new output must be clean absolute directories")
	}
	canonical, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	root = canonical
	outputParent, err := filepath.EvalSymlinks(filepath.Dir(output))
	if err != nil {
		t.Fatal(err)
	}
	output = filepath.Join(outputParent, filepath.Base(output))
	rel, err := filepath.Rel(root, output)
	if err != nil || rel == "." || rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		t.Fatal("audit output must be outside the original run root")
	}
	if err := mkdir(output); err != nil {
		t.Fatal("exclusive new audit output:", err)
	}
	summary := p2AuditSummary{Version: 1, AuditProtocol: "p2-read-only-postrun-audit-v1", SourceRoot: root, StartedAt: time.Now().UTC(), ExpectedArms: len(p2Cases()) * 3, Issues: []string{}, Items: []p2AuditItem{}}
	protocolOK := true
	if err := p2AuditRead(root, "protocol.json", &summary.Protocol); err != nil {
		summary.Issues = append(summary.Issues, "protocol: "+err.Error())
		protocolOK = false
	}
	summary.ProtocolSHA256 = digest(summary.Protocol)
	if path, err := p2AuditPath(root, "protocol.json"); err == nil {
		if data, err := os.ReadFile(path); err == nil {
			summary.ProtocolFileSHA256 = digestBytes(data)
		}
	}
	summary.BinarySHA256, err = p2BinaryHash()
	if err != nil || summary.BinarySHA256 != summary.Protocol.BinarySHA256 {
		summary.Issues = append(summary.Issues, fmt.Sprintf("audit binary differs from frozen protocol: %v", err))
		protocolOK = false
	}
	p := summary.Protocol
	if p.Version != 1 || p.ID != "p2-controlled-v0.1.0" || digest(p.Profile) != digest(fixtureProfile()) || digest(p.Cases) != digest(p2Cases()) || digest(p.Arms) != digest([]string{"N", "S", "R"}) || p.SourceCommit == "" || p.CreatedAt.IsZero() {
		summary.Issues = append(summary.Issues, "frozen profile, case/arm schedule or protocol identity invalid")
		protocolOK = false
	}
	for _, cas := range p2Cases() {
		for _, arm := range []string{"N", "S", "R"} {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			item := p2AuditOne(ctx, root, p, cas, arm, protocolOK)
			cancel()
			summary.Items = append(summary.Items, item)
			summary.AuditedArms++
			if item.Passed {
				summary.PassedArms++
			} else {
				summary.FailedArms++
			}
			if item.ResourcesStopped {
				summary.ResourcesStoppedArms++
			}
			if err := publish(filepath.Join(output, cas.ID+"-"+arm+".json"), item, false, nil); err != nil {
				summary.Issues = append(summary.Issues, fmt.Sprintf("write %s-%s audit: %v", cas.ID, arm, err))
			}
			t.Logf("read-only audit %s-%s: passed=%v resources_stopped=%v issues=%d", cas.ID, arm, item.Passed, item.ResourcesStopped, len(item.Issues))
		}
	}
	summary.FinishedAt = time.Now().UTC()
	summary.Passed = len(summary.Issues) == 0 && summary.FailedArms == 0 && summary.AuditedArms == summary.ExpectedArms
	if err := publish(filepath.Join(output, "summary.json"), summary, false, nil); err != nil {
		t.Fatal("write complete audit summary:", err)
	}
	if !summary.Passed {
		t.Errorf("read-only audit failed: %d/%d scheduled arms failed; %d global issues; complete results: %s", summary.FailedArms, summary.ExpectedArms, len(summary.Issues), output)
	}
}
