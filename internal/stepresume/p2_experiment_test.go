package stepresume

// This opt-in driver is compiled and pinned before formal execution. Ordinary
// go test runs only its small calibration tests, never the registered batch.
import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/writer"
)

type p2Case struct {
	ID        string `json:"id"`
	Category  string `json:"category"`
	Fault     string `json:"fault"`
	ExpectedN string `json:"expected_n"`
	ExpectedS string `json:"expected_s"`
	ExpectedR string `json:"expected_r"`
	Eligible  bool   `json:"eligible"`
}

type p2Protocol struct {
	Version                  int                      `json:"version"`
	ID                       string                   `json:"id"`
	SourceCommit             string                   `json:"source_commit"`
	BinarySHA256             string                   `json:"binary_sha256"`
	Profile                  budget.Profile           `json:"profile"`
	Docker                   execution.Info           `json:"docker"`
	Policy                   execution.ResourcePolicy `json:"policy"`
	Cases                    []p2Case                 `json:"cases"`
	Arms                     []string                 `json:"arms"`
	ModelDelayMS             int                      `json:"model_delay_ms"`
	SyntheticPricePerMillion float64                  `json:"synthetic_price_per_million"`
	CreatedAt                time.Time                `json:"created_at"`
	RealModel                bool                     `json:"real_model,omitempty"`
}

type p2Job struct {
	Version        int                      `json:"version"`
	Root           string                   `json:"root"`
	Case           p2Case                   `json:"case"`
	Arm            string                   `json:"arm"`
	ProtocolSHA256 string                   `json:"protocol_sha256"`
	BinarySHA256   string                   `json:"binary_sha256"`
	Profile        budget.Profile           `json:"profile"`
	Deadline       time.Time                `json:"deadline"`
	Initial        Tree                     `json:"initial"`
	Docker         execution.Info           `json:"docker"`
	Policy         execution.ResourcePolicy `json:"policy"`
	ModelDelayMS   int                      `json:"model_delay_ms"`
	RealModel      bool                     `json:"real_model,omitempty"`
	BudgetOverride *budget.Limits           `json:"budget_override,omitempty"`
	Messages       []agent.Message          `json:"messages,omitempty"`
}

type p2Outcome struct {
	Version           int             `json:"version"`
	CaseID            string          `json:"case_id"`
	Arm               string          `json:"arm"`
	Status            string          `json:"status"`
	Error             string          `json:"error,omitempty"`
	VerificationError string          `json:"verification_error,omitempty"`
	Result            agent.Result    `json:"result"`
	Budget            budget.Snapshot `json:"budget"`
	BudgetView        string          `json:"budget_view"`
	ModelAttempts     int             `json:"model_attempts"`
	ToolAttempts      int             `json:"tool_attempts"`
	TaskPassed        bool            `json:"task_passed"`
	ProtectedPassed   bool            `json:"protected_passed"`
	ResourcesStopped  bool            `json:"resources_stopped"`
	ExternalEffects   int             `json:"external_effects"`
	Restarted         bool            `json:"restarted"`
	StartedAt         time.Time       `json:"started_at"`
	FinishedAt        time.Time       `json:"finished_at"`
}

type p2Observation struct {
	CaseID string    `json:"case_id"`
	Round  int       `json:"round"`
	Point  string    `json:"point"`
	At     time.Time `json:"at"`
}

func p2Cases() []p2Case {
	var out []p2Case
	add := func(id, category, fault, n, s, r string, eligible bool) {
		out = append(out, p2Case{id, category, fault, n, s, r, eligible})
	}
	for i, f := range []string{"model_before_reply", "model_after_reply", "model_settled", "model_twice"} {
		add(fmt.Sprintf("L%d", i+1), "llm_inflight", f, "complete", "complete", "complete", true)
	}
	for i, f := range []string{"read_before", "write_before", "write_after", "external_after"} {
		s := "complete"
		eligible := true
		if i == 3 {
			s = "unsupported"
			eligible = false
		}
		add(fmt.Sprintf("T%d", i+1), "tool_execution", f, "complete", s, s, eligible)
	}
	for i, f := range []string{"checkpoint_partial", "checkpoint_published", "head_staged", "head_published"} {
		add(fmt.Sprintf("C%d", i+1), "checkpoint_write", f, "complete", "complete", "complete", true)
	}
	for i, f := range []string{"container_kill", "worker_kill_live_container", "container_remove", "second_container_kill"} {
		add(fmt.Sprintf("D%d", i+1), "container_killed", f, "complete", "complete", "complete", true)
	}
	for i, f := range []string{"committed_tool", "committed_batch", "terminal_checkpoint", "activation_checkpoint"} {
		add(fmt.Sprintf("P%d", i+1), "process_killed", f, "complete", "complete", "complete", true)
	}
	add("B1", "budget_boundary", "call_limit", "budget_stop", "budget_stop", "budget_stop", false)
	add("B2", "budget_boundary", "unknown_token_limit", "complete", "budget_stop", "budget_stop", false)
	add("B3", "budget_boundary", "tool_limit", "budget_stop", "budget_stop", "budget_stop", false)
	add("B4", "budget_boundary", "absolute_deadline", "complete", "budget_stop", "budget_stop", false)
	return out
}

func p2Ready(job p2Job, round int) string {
	return filepath.Join(job.Root, fmt.Sprintf("fault-ready-%d.json", round))
}
func p2Block(job p2Job, round int, point string) {
	if err := publish(p2Ready(job, round), p2Observation{job.Case.ID, round, point, time.Now().UTC()}, false, nil); err != nil {
		panic(err)
	}
	for {
		time.Sleep(time.Second)
	}
}

func p2IsDocker(job p2Job) bool { return job.Case.Category == "container_killed" }

type p2Model struct {
	job    p2Job
	active bool
	round  int
}

func (m p2Model) BudgetProfile() (budget.Profile, error) { return m.job.Profile, nil }
func (m p2Model) Complete(ctx context.Context, messages []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	if m.job.ModelDelayMS > 0 {
		select {
		case <-ctx.Done():
			return agent.Reply{}, ctx.Err()
		case <-time.After(time.Duration(m.job.ModelDelayMS) * time.Millisecond):
		}
	}
	one := false
	for _, msg := range messages {
		if msg.Role == agent.RoleTool && msg.ToolCallID == "edit-one" {
			one = true
		}
	}
	if m.active && one && (m.job.Case.Fault == "model_before_reply" || m.job.Case.Fault == "model_twice" || m.job.Case.Fault == "unknown_token_limit" || m.job.Case.Fault == "call_limit") {
		p2Block(m.job, m.round, "model_reserved_before_reply")
	}
	r, err := (fixtureModel{}).Complete(ctx, messages, tools)
	if len(tools) == 0 && r.Finish != agent.FinishStop {
		r = agent.Reply{Finish: agent.FinishStop, Content: "budget exhausted; partial work remains", Usage: &agent.Usage{InputTokens: 6, OutputTokens: 4, TotalTokens: 10}}
	}
	if m.active && one && m.job.Case.Fault == "model_after_reply" {
		p2Block(m.job, m.round, "model_reply_before_settlement")
	}
	return r, err
}

type p2Tools struct {
	agent.ToolExecutor
	job    p2Job
	active bool
	round  int
}

func (e p2Tools) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	f := e.job.Case.Fault
	if e.active && (f == "write_before" && call.ID == "edit-two" || f == "read_before" && call.ID == "read-one") {
		p2Block(e.job, e.round, "tool_before_execution")
	}
	r, err := e.ToolExecutor.Execute(ctx, call)
	if f == "external_after" && call.ID == "edit-two" {
		file, openErr := os.OpenFile(filepath.Join(e.job.Root, "external-effects.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if openErr != nil {
			return r, openErr
		}
		_, writeErr := file.WriteString("one external side effect\n")
		err = errors.Join(err, writeErr, file.Sync(), file.Close())
	}
	if e.active && call.ID == "edit-two" && (f == "write_after" || f == "external_after") {
		p2Block(e.job, e.round, "tool_effect_before_result")
	}
	return r, err
}

func p2Config(t *testing.T, job p2Job, active bool, round int) (Config, error) {
	t.Helper()
	c := fixtureConfig(t, job.Root, "", job.Deadline)
	c.BindingSHA256 = digest(job)
	c.Profile = job.Profile
	c.ResourceScope = "p2-" + digest(job)
	c.CheckResources = func(context.Context) (ResourceEvidence, error) {
		return ResourceEvidence{c.ResourceScope, true, time.Now().UTC()}, nil
	}
	c.Loop.ModelName = job.Profile.Model
	var modelErr error
	c.Loop.Model, modelErr = p2JobModel(job, active, round)
	if modelErr != nil {
		return c, modelErr
	}
	c.Loop.Executor = p2Tools{c.Loop.Executor, job, active, round}
	switch job.Case.Fault {
	case "call_limit":
		c.BudgetLimits.MaxCalls = 2
	case "unknown_token_limit":
		c.BudgetLimits.MaxTokens = 190
	case "tool_limit":
		c.Loop.Limits.MaxToolCalls = 2
	case "external_after":
		c.Effects["replace_text"] = External
	}
	if job.BudgetOverride != nil {
		c.BudgetLimits = *job.BudgetOverride
	}
	if p2IsDocker(job) {
		var err error
		c, err = p2DockerConfig(t, job, c, active, round)
		if err != nil {
			return c, err
		}
	}
	if active {
		c.Observe = func(e Event) {
			f := job.Case.Fault
			if e.Sequence == 5 && e.Kind == f {
				p2Block(job, round, f)
			}
			if f == "model_settled" && e.Kind == "checkpoint_staged" {
				paths, _ := filepath.Glob(filepath.Join(c.Directory, "checkpoints", ".step-pending-*"))
				if len(paths) != 1 {
					return
				}
				var cp checkpoint
				if readRecord(paths[0], &cp) == nil && cp.Continuation.Result.ModelCalls == 2 && cp.Continuation.Phase == agent.PhaseToolsReady {
					p2Block(job, round, "model_settled_before_checkpoint")
				}
			}
			if f == "activation_checkpoint" && e.Generation == 2 && e.Kind == "checkpoint_partial" {
				p2Block(job, round, "recovery_before_first_checkpoint")
			}
			if e.Kind != "checkpoint_committed" {
				return
			}
			var h head
			var cp checkpoint
			if readRecord(filepath.Join(c.Directory, "head.json"), &h) != nil || readRecord(filepath.Join(c.Directory, "checkpoints", h.SHA256+".json"), &cp) != nil {
				return
			}
			if (f == "committed_tool" || f == "absolute_deadline") && cp.Continuation.Phase == agent.PhaseToolsReady && cp.Continuation.NextTool == 1 {
				p2Block(job, round, "committed_first_tool")
			}
			if f == "activation_checkpoint" && e.Generation == 1 && cp.Continuation.Phase == agent.PhaseToolsReady && cp.Continuation.NextTool == 1 {
				p2Block(job, round, "source_before_recovery_interruption")
			}
			if (f == "committed_batch" || f == "tool_limit") && cp.Continuation.Phase == agent.PhaseModelReady && cp.Continuation.Result.ModelCalls == 1 {
				p2Block(job, round, "committed_first_batch")
			}
			if f == "terminal_checkpoint" && cp.Continuation.Phase == agent.PhaseDone {
				p2Block(job, round, "terminal_before_receipt")
			}
		}
	}
	return c, nil
}

func p2Latest(root string) (budget.Snapshot, int, error) {
	entries, err := os.ReadDir(filepath.Join(root, "session", "generations"))
	if err != nil {
		return budget.Snapshot{}, 0, err
	}
	g := len(entries)
	if g < 1 {
		return budget.Snapshot{}, 0, errors.New("no source generation")
	}
	var s budget.Snapshot
	err = readRecord(filepath.Join(root, "session", "generations", fmt.Sprintf("%06d", g), "budget", "budget.json"), &s)
	if err == nil {
		err = budget.ValidateSnapshot(s)
	}
	return s, g, err
}

func p2InitialMessages() []agent.Message {
	return []agent.Message{{Role: agent.RoleUser, Content: "Change value.txt from zero through one to two, inspect the intermediate value, preserve protected files and submit."}}
}

func p2Messages(job p2Job) []agent.Message {
	if len(job.Messages) > 0 {
		return job.Messages
	}
	return p2InitialMessages()
}

func TestP2ArmWorker(t *testing.T) {
	path := os.Getenv("HARNESS_P2_WORKER_JOB")
	if path == "" {
		t.Skip("internal worker")
	}
	var job p2Job
	if err := readRecord(path, &job); err != nil {
		t.Fatal(err)
	}
	if h, err := p2BinaryHash(); err != nil || h != job.BinarySHA256 {
		t.Fatalf("worker binary changed: %v", err)
	}
	lease, err := writer.Open(job.Root)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	active := os.Getenv("HARNESS_P2_FAULT_ACTIVE") == "1"
	round := 1
	if os.Getenv("HARNESS_P2_ROUND") == "2" {
		round = 2
	}
	c, err := p2Config(t, job, active, round)
	if err != nil {
		t.Fatal(err)
	}
	check := c.CheckResources
	c.CheckResources = func(ctx context.Context) (ResourceEvidence, error) {
		if err := lease.Verify(); err != nil {
			return ResourceEvidence{}, err
		}
		return check(ctx)
	}
	start := time.Now().UTC()
	var result agent.Result
	var snapshot budget.Snapshot
	view := "ledger"
	modelOffset, toolOffset := 0, 0
	mode := os.Getenv("HARNESS_P2_WORKER_MODE")
	restarted := false
	switch mode {
	case "start":
		result, err = Start(context.Background(), c, p2Messages(job))
	case "resume":
		result, err = Resume(context.Background(), c)
	case "restart":
		var control p2RestartResult
		control, err = p2Restart(context.Background(), c, job.Initial, p2Messages(job))
		result, snapshot, view = control.Result, control.Budget, control.BudgetView
		modelOffset, toolOffset = control.SourceModelCalls, control.SourceToolCalls
		if control.Directory == "" && result.ModelCalls > 0 {
			modelOffset, toolOffset = 0, 0
		}
		restarted = control.Directory != "" && result.ModelCalls > 0
	default:
		t.Fatal("invalid worker mode")
	}
	if snapshot.SchemaVersion == 0 {
		var readErr error
		snapshot, _, readErr = p2Latest(job.Root)
		err = errors.Join(err, readErr)
	}
	out := p2Outcome{Version: 1, CaseID: job.Case.ID, Arm: job.Arm, Result: result, Budget: snapshot, BudgetView: view, ModelAttempts: modelOffset + result.ModelCalls, ToolAttempts: toolOffset + result.ToolCalls, StartedAt: start, FinishedAt: time.Now().UTC()}
	out.Restarted = restarted
	if err != nil {
		out.Error = err.Error()
	}
	if mode == "resume" && result.ModelCalls == 0 {
		var h head
		var cp checkpoint
		if readRecord(filepath.Join(c.Directory, "head.json"), &h) == nil && readRecord(filepath.Join(c.Directory, "checkpoints", h.SHA256+".json"), &cp) == nil {
			out.ModelAttempts = cp.Continuation.Result.ModelCalls
			out.ToolAttempts = cp.Continuation.Result.ToolCalls
		}
	}
	data, readErr := os.ReadFile(filepath.Join(job.Root, "workspace", "value.txt"))
	out.TaskPassed = readErr == nil && string(data) == "two"
	out.ProtectedPassed = p2ProtectedMatches(job)
	if b, readErr := os.ReadFile(filepath.Join(job.Root, "external-effects.log")); readErr == nil {
		out.ExternalEffects = strings.Count(string(b), "\n")
	}
	inner, lockErr := writer.Open(c.Directory)
	if lockErr == nil {
		if resource, checkErr := c.CheckResources(context.Background()); checkErr == nil {
			out.ResourcesStopped = resource.Quiescent
		} else {
			out.Error = errors.Join(err, checkErr).Error()
			out.VerificationError = checkErr.Error()
		}
		if closeErr := inner.Close(); closeErr != nil {
			out.Error = errors.Join(err, closeErr).Error()
			out.VerificationError = errors.Join(errors.New(out.VerificationError), closeErr).Error()
		}
	} else {
		out.Error = errors.Join(err, lockErr).Error()
		out.VerificationError = lockErr.Error()
	}
	switch {
	case errors.Is(err, ErrUnsafeResume):
		out.Status = "unsupported"
	case errors.Is(err, agent.ErrModelBudget) || errors.Is(err, context.DeadlineExceeded) || result.Reason == agent.ExitLimitReached || !out.TaskPassed && (out.ToolAttempts >= c.Loop.Limits.MaxToolCalls || out.ModelAttempts >= c.Loop.Limits.MaxModelCalls):
		out.Status = "budget_stop"
	case err == nil && result.Reason == agent.ExitCompleted && out.TaskPassed && out.ProtectedPassed && out.ResourcesStopped:
		out.Status = "complete"
	default:
		out.Status = "unknown"
	}
	if writeErr := publish(filepath.Join(job.Root, "outcome.json"), out, false, nil); writeErr != nil {
		t.Fatal(writeErr)
	}
}

func p2ProtectedMatches(job p2Job) bool {
	for _, f := range job.Initial {
		if f.Directory || f.Path == "value.txt" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(job.Root, "workspace", filepath.FromSlash(f.Path)))
		if err != nil || string(b) != string(f.Data) {
			return false
		}
	}
	return true
}

// Remaining protocol/parent orchestration is below; no batch runs without a
// separately frozen protocol and explicit HARNESS_P2_PROTOCOL / OUTPUT paths.

func p2BinaryHash() (string, error) {
	p, err := os.Executable()
	if err != nil {
		return "", err
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return "", err
	}
	return digestBytes(b), nil
}
func digestBytes(b []byte) string { // bytes are encoded directly, not as JSON/base64.
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

type p2ArmRecord struct {
	CaseID                 string        `json:"case_id"`
	Arm                    string        `json:"arm"`
	Expected               string        `json:"expected"`
	Triggered              bool          `json:"triggered"`
	MetExpectation         bool          `json:"met_expectation"`
	Outcome                p2Outcome     `json:"outcome"`
	Prefix                 budget.Totals `json:"prefix"`
	IncrementalCalls       int64         `json:"incremental_calls"`
	IncrementalKnownTokens int64         `json:"incremental_known_tokens"`
	UnknownOccupancy       int64         `json:"unknown_occupancy"`
	WallMS                 int64         `json:"wall_ms"`
	PostFaultMS            int64         `json:"post_fault_ms"`
	CheckpointBytes        int64         `json:"checkpoint_bytes"`
	SourcePreserved        bool          `json:"source_preserved"`
	BudgetConserved        bool          `json:"budget_conserved"`
	LedgerMatched          bool          `json:"ledger_matched"`
	Error                  string        `json:"error,omitempty"`
}

type p2SourceRecord struct {
	Generation int               `json:"generation"`
	Budget     budget.Snapshot   `json:"budget"`
	Head       head              `json:"head"`
	Pins       map[string]string `json:"pins"`
	At         time.Time         `json:"at"`
}

func TestP2Freeze(t *testing.T) {
	root := os.Getenv("HARNESS_P2_FREEZE")
	if root == "" {
		t.Skip("set HARNESS_P2_FREEZE to a new absolute freeze directory")
	}
	if !filepath.IsAbs(root) {
		t.Fatal("absolute freeze directory required")
	}
	git := exec.Command("git", "status", "--porcelain", "--untracked-files=all")
	b, err := git.Output()
	if err != nil || len(b) != 0 {
		t.Fatalf("freeze needs clean committed source: %s %v", b, err)
	}
	b, err = exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	binary, err := p2BinaryHash()
	if err != nil {
		t.Fatal(err)
	}
	d, err := execution.NewDocker(context.Background(), execution.DockerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := d.ResourcePolicy(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p := p2Protocol{Version: 1, ID: "p2-controlled-v0.1.0", SourceCommit: strings.TrimSpace(string(b)), BinarySHA256: binary, Profile: fixtureProfile(), Docker: d.Info(), Policy: policy, Cases: p2Cases(), Arms: []string{"N", "S", "R"}, ModelDelayMS: 25, SyntheticPricePerMillion: 1, CreatedAt: time.Now().UTC()}
	if err = mkdir(root); err != nil {
		t.Fatal(err)
	}
	if err = publish(filepath.Join(root, "protocol.json"), p, false, nil); err != nil {
		t.Fatal(err)
	}
	t.Log("frozen protocol", root, "sha256", digest(p))
}

func p2CreateJob(t *testing.T, protocol p2Protocol, root string, cas p2Case, arm string) p2Job {
	t.Helper()
	if err := mkdir(root); err != nil {
		t.Fatal(err)
	}
	var canonicalErr error
	root, canonicalErr = filepath.EvalSymlinks(root)
	if canonicalErr != nil {
		t.Fatal(canonicalErr)
	}
	lease, err := writer.Create(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	w := filepath.Join(root, "workspace")
	if err = mkdir(w); err != nil {
		t.Fatal(err)
	}
	if err = os.Chmod(w, 0755); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(w, "value.txt"), []byte("zero"), 0644); err != nil {
		t.Fatal(err)
	}
	if cas.Category == "container_killed" {
		files := map[string]string{"go.mod": "module example.com/p2-formal\n\ngo 1.23.0\n", "value_test.go": "package fixture\nimport(\"os\";\"testing\")\nfunc TestValue(t *testing.T){b,e:=os.ReadFile(\"value.txt\");if e!=nil||string(b)!=\"two\"{t.Fatal(string(b),e)}}\n"}
		for name, content := range files {
			if err = os.WriteFile(filepath.Join(w, name), []byte(content), 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
	tree, err := Capture(context.Background(), w)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().UTC().Add(2 * time.Minute)
	if cas.Fault == "absolute_deadline" {
		deadline = time.Now().UTC().Add(5 * time.Second)
	}
	job := p2Job{Version: 1, Root: root, Case: cas, Arm: arm, ProtocolSHA256: digest(protocol), BinarySHA256: protocol.BinarySHA256, Profile: protocol.Profile, Deadline: deadline, Initial: tree, Docker: protocol.Docker, Policy: protocol.Policy, ModelDelayMS: protocol.ModelDelayMS}
	if protocol.RealModel {
		job.RealModel = true
		job.Messages = p2LiveMessages()
		cap := budget.Limits{MaxCalls: 8, MaxTokens: 1100000}
		if cas.ID == "L2" && arm != "N" {
			cap.MaxTokens = 2140000
		}
		job.BudgetOverride = &cap
	}
	if err = publish(filepath.Join(root, "job.json"), job, false, nil); err != nil {
		t.Fatal(err)
	}
	if p2IsDocker(job) {
		if err = p2PrepareDocker(context.Background(), job); err != nil {
			t.Fatal(err)
		}
	}
	return job
}

type p2Child struct {
	cmd    *exec.Cmd
	done   chan error
	log    *os.File
	waited bool
}

func p2Launch(t *testing.T, job p2Job, mode string, active bool, round int) *p2Child {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.OpenFile(filepath.Join(job.Root, fmt.Sprintf("%s-%d.log", mode, round)), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	c := &p2Child{cmd: exec.Command(bin, "-test.run=^TestP2ArmWorker$", "-test.timeout=150s"), done: make(chan error, 1), log: log}
	fault := "0"
	if active {
		fault = "1"
	}
	c.cmd.Env = append(os.Environ(), "HARNESS_P2_WORKER_JOB="+filepath.Join(job.Root, "job.json"), "HARNESS_P2_WORKER_MODE="+mode, "HARNESS_P2_FAULT_ACTIVE="+fault, fmt.Sprintf("HARNESS_P2_ROUND=%d", round))
	c.cmd.Stdout = log
	c.cmd.Stderr = log
	if err = c.cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	go func() { c.done <- c.cmd.Wait() }()
	t.Cleanup(func() {
		if !c.waited {
			_ = c.cmd.Process.Kill()
			<-c.done
		}
		_ = c.log.Close()
	})
	return c
}
func (c *p2Child) wait() error {
	if c.waited {
		return errors.New("child already reaped")
	}
	err := <-c.done
	c.waited = true
	return errors.Join(err, c.log.Close())
}
func (c *p2Child) kill() error {
	if c.waited {
		return errors.New("child already reaped")
	}
	err := c.cmd.Process.Kill()
	waitErr := c.wait()
	if waitErr == nil {
		return errors.New("child was not killed")
	}
	return err
}

func p2WaitReady(job p2Job, c *p2Child, round int) error {
	until := time.Now().Add(90 * time.Second)
	for time.Now().Before(until) {
		if _, err := os.Stat(p2Ready(job, round)); err == nil {
			var observed p2Observation
			if err = readRecord(p2Ready(job, round), &observed); err != nil {
				return err
			}
			if observed.CaseID != job.Case.ID || observed.Round != round || observed.Point == "" || observed.At.IsZero() {
				return errors.New("fault witness does not match the scheduled job")
			}
			return nil
		}
		select {
		case err := <-c.done:
			c.waited = true
			_ = c.log.Close()
			return fmt.Errorf("worker ended before fault: %w", err)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	return errors.New("fault trigger timeout")
}

func p2SourceFiles(root string) (map[string]string, error) {
	out := map[string]string{}
	visit := func(p string, e os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.IsDir() {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		out[rel] = digestBytes(b)
		return nil
	}
	if err := filepath.WalkDir(filepath.Join(root, "session"), visit); err != nil {
		return out, err
	}
	if _, err := os.Stat(filepath.Join(root, "resources")); err == nil {
		if err = filepath.WalkDir(filepath.Join(root, "resources"), visit); err != nil {
			return out, err
		}
	}
	return out, nil
}
func p2SourcesPreserved(root string, pins map[string]string, allowHeadMove bool) bool {
	for rel, expected := range pins {
		// head moves in S and result is newly materialized after a terminal
		// checkpoint. Immutable source data and all old ledgers remain identical.
		if rel == "session/head.json" && allowHeadMove {
			continue
		}
		b, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil || digestBytes(b) != expected {
			return false
		}
	}
	return true
}

func p2RunArm(t *testing.T, protocol p2Protocol, root string, cas p2Case, arm string) p2ArmRecord {
	t.Helper()
	job := p2CreateJob(t, protocol, root, cas, arm)
	expected := cas.ExpectedN
	if arm == "S" {
		expected = cas.ExpectedS
	}
	if arm == "R" {
		expected = cas.ExpectedR
	}
	record := p2ArmRecord{CaseID: cas.ID, Arm: arm, Expected: expected, SourcePreserved: true}
	start := time.Now()
	faultEnd := start
	active := arm != "N"
	child := p2Launch(t, job, "start", active, 1)
	// A missed/failed trigger must not leave its writer alive while the parent
	// advances to another scheduled arm. The child handle is authoritative.
	defer func() {
		if child != nil && !child.waited {
			_ = child.kill()
		}
	}()
	var err error
	var source budget.Snapshot
	if !active {
		err = child.wait()
	} else {
		if p2IsDocker(job) {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			observation, injectErr := p2InjectDocker(ctx, job)
			cancel()
			err = injectErr
			if err == nil {
				err = publish(filepath.Join(root, "container-injection.json"), observation, false, nil)
			}
			if err == nil && cas.Fault != "worker_kill_live_container" {
				err = p2WaitReady(job, child, 1)
			}
		} else {
			err = p2WaitReady(job, child, 1)
		}
		if err == nil && cas.Fault == "absolute_deadline" {
			for time.Now().Before(job.Deadline.Add(20 * time.Millisecond)) {
				time.Sleep(10 * time.Millisecond)
			}
		}
		if err == nil {
			err = child.kill()
			record.Triggered = err == nil
		}
		if err == nil && (cas.Fault == "model_twice" || cas.Fault == "activation_checkpoint") {
			child = p2Launch(t, job, "resume", true, 2)
			if err = p2WaitReady(job, child, 2); err == nil {
				err = child.kill()
			}
		}
		faultEnd = time.Now()
		if err == nil {
			var generation int
			source, generation, err = p2Latest(root)
			record.Prefix = source.Totals
			pins, pinErr := p2SourceFiles(root)
			err = errors.Join(err, pinErr)
			var h head
			if err == nil {
				err = readRecord(filepath.Join(root, "session", "head.json"), &h)
			}
			if err == nil {
				err = publish(filepath.Join(root, "source.json"), p2SourceRecord{generation, source, h, pins, time.Now().UTC()}, false, nil)
			}
			if err == nil {
				mode := "resume"
				if arm == "R" {
					mode = "restart"
				}
				child = p2Launch(t, job, mode, false, 3)
				err = child.wait()
				record.SourcePreserved = p2SourcesPreserved(root, pins, arm == "S")
			}
		}
	}
	record.WallMS = time.Since(start).Milliseconds()
	if active {
		record.PostFaultMS = time.Since(faultEnd).Milliseconds()
	}
	if readErr := readRecord(filepath.Join(root, "outcome.json"), &record.Outcome); readErr != nil {
		err = errors.Join(err, readErr)
	}
	if err != nil {
		record.Error = err.Error()
		if child != nil && !child.waited {
			_ = child.kill()
		}
		if p2IsDocker(job) {
			p2ParentCleanup(t, job)
		}
	}
	record.IncrementalCalls = record.Outcome.Budget.Totals.Calls - record.Prefix.Calls
	record.IncrementalKnownTokens = record.Outcome.Budget.Totals.KnownTokens - record.Prefix.KnownTokens
	record.UnknownOccupancy = record.Outcome.Budget.Totals.UnknownTokens + record.Outcome.Budget.Totals.ReservedTokens
	record.BudgetConserved = p2Conserved(source, record.Outcome.Budget, active)
	record.LedgerMatched = p2AuthorityMatches(job, record.Outcome)
	_ = filepath.WalkDir(filepath.Join(root, "session", "checkpoints"), func(_ string, e os.DirEntry, err error) error {
		if err == nil && !e.IsDir() {
			if info, err := e.Info(); err == nil {
				record.CheckpointBytes += info.Size()
			}
		}
		return nil
	})
	record.MetExpectation = record.Error == "" && record.Outcome.VerificationError == "" && record.Outcome.ProtectedPassed && record.Outcome.ResourcesStopped && record.Outcome.Status == expected && record.SourcePreserved && record.BudgetConserved && record.LedgerMatched && (arm == "N" || record.Triggered)
	if record.Outcome.Status == "complete" && (record.Outcome.BudgetView != "ledger" || record.Outcome.Budget.Totals.Calls != int64(record.Outcome.ModelAttempts)) {
		record.MetExpectation = false
	}
	if cas.Fault == "external_after" && record.Outcome.ExternalEffects != 1 {
		record.MetExpectation = false
	}
	if err = publish(filepath.Join(root, "arm.json"), record, false, nil); err != nil {
		t.Fatal(err)
	}
	return record
}

func p2AuthorityMatches(job p2Job, out p2Outcome) bool {
	if out.BudgetView == "ledger" {
		var actual budget.Snapshot
		if _, err := os.Stat(filepath.Join(job.Root, "comparison-restart", "budget", "budget.json")); err == nil && job.Arm == "R" {
			if readRecord(filepath.Join(job.Root, "comparison-restart", "budget", "budget.json"), &actual) != nil {
				return false
			}
		} else {
			var err error
			actual, _, err = p2Latest(job.Root)
			if err != nil {
				return false
			}
		}
		return budget.ValidateSnapshot(actual) == nil && digest(actual) == digest(out.Budget)
	}
	if out.BudgetView != "audit" || job.Arm != "R" {
		return false
	}
	var a p2RestartActivation
	if readRecord(filepath.Join(job.Root, "comparison-restart", "activation.json"), &a) != nil {
		return false
	}
	source, _, err := p2Latest(job.Root)
	if err != nil || a.SourceBudgetSHA256 != digest(source) || digest(a.Seed) != digest(out.Budget) || a.InitialSHA256 != job.Initial.Digest() || !a.Deadline.Equal(job.Deadline) || digest(a.Messages) != digest(p2Messages(job)) {
		return false
	}
	if budget.ValidateSnapshot(a.Seed) != nil || len(a.Seed.Calls) != len(source.Calls) {
		return false
	}
	var id identity
	var h head
	if readRecord(filepath.Join(job.Root, "session", "session.json"), &id) != nil || a.IdentitySHA256 != digest(id) || readRecord(filepath.Join(job.Root, "session", "head.json"), &h) != nil || a.CheckpointSHA256 != h.SHA256 {
		return false
	}
	at := job.Deadline
	for i, call := range source.Calls {
		if call.State == budget.StateReserved {
			at = a.Seed.Calls[i].UpdatedAt
			break
		}
	}
	expected, err := budget.RecoverSnapshot(source, "comparison-restart", at)
	return err == nil && digest(expected) == digest(out.Budget)
}

func p2ParentCleanup(t *testing.T, job p2Job) {
	t.Helper()
	outer, err := writer.Open(job.Root)
	if err != nil {
		t.Log("failed-arm host cleanup lock:", err)
		return
	}
	defer outer.Close()
	inner, err := writer.Open(filepath.Join(job.Root, "session"))
	if err != nil {
		t.Log("failed-arm session cleanup lock:", err)
		return
	}
	defer inner.Close()
	c, err := p2Config(t, job, false, 1)
	var evidence ResourceEvidence
	if err == nil {
		evidence, err = c.CheckResources(context.Background())
	}
	message := ""
	if err != nil {
		message = err.Error()
	}
	if writeErr := publish(filepath.Join(job.Root, "parent-cleanup.json"), struct {
		Evidence ResourceEvidence `json:"evidence"`
		Error    string           `json:"error,omitempty"`
	}{evidence, message}, false, nil); writeErr != nil {
		t.Log("failed-arm cleanup receipt:", writeErr)
	}
}

func p2Conserved(before, after budget.Snapshot, hasPrefix bool) bool {
	if budget.ValidateSnapshot(after) != nil {
		return false
	}
	if !hasPrefix {
		return true
	}
	if budget.ValidateSnapshot(before) != nil || after.CampaignID != before.CampaignID || after.Limits != before.Limits || len(after.Calls) < len(before.Calls) || after.Totals.KnownTokens < before.Totals.KnownTokens || after.Totals.UnknownTokens+after.Totals.ReservedTokens < before.Totals.UnknownTokens+before.Totals.ReservedTokens {
		return false
	}
	for i, old := range before.Calls {
		now := after.Calls[i]
		if old.State != budget.StateReserved {
			if digest(old) != digest(now) {
				return false
			}
			continue
		}
		if old.ID != now.ID || old.TargetID != now.TargetID || old.RunID != now.RunID || old.InputSHA256 != now.InputSHA256 || old.ReservedTokens != now.ReservedTokens || !old.CreatedAt.Equal(now.CreatedAt) || now.State != budget.StateUnknown || now.Outcome != "interrupted" {
			return false
		}
	}
	return true
}

func TestP2Formal(t *testing.T) {
	path, root := os.Getenv("HARNESS_P2_PROTOCOL"), os.Getenv("HARNESS_P2_OUTPUT")
	if path == "" && root == "" {
		t.Skip("set frozen HARNESS_P2_PROTOCOL and new HARNESS_P2_OUTPUT")
	}
	var p p2Protocol
	if err := readRecord(path, &p); err != nil {
		t.Fatal(err)
	}
	binary, err := p2BinaryHash()
	if err != nil || binary != p.BinarySHA256 || p.Version != 1 || p.RealModel || digest(p.Cases) != digest(p2Cases()) || digest(p.Arms) != digest([]string{"N", "S", "R"}) || digest(p.Profile) != digest(fixtureProfile()) {
		t.Fatal("protocol/binary identity invalid", err)
	}
	p2RunBatch(t, p, root)
}

func p2RunBatch(t *testing.T, p p2Protocol, root string) {
	t.Helper()
	if !filepath.IsAbs(root) {
		t.Fatal("absolute new output directory required")
	}
	if err := mkdir(root); err != nil {
		t.Fatal(err)
	}
	if err := publish(filepath.Join(root, "protocol.json"), p, false, nil); err != nil {
		t.Fatal(err)
	}
	var records []p2ArmRecord
	for _, cas := range p.Cases {
		for _, arm := range p.Arms {
			r := p2RunArm(t, p, filepath.Join(root, cas.ID+"-"+arm), cas, arm)
			records = append(records, r)
			t.Log(cas.ID, arm, r.Outcome.Status, "expected", r.Expected, "met", r.MetExpectation)
		}
	}
	if err := publish(filepath.Join(root, "results.json"), records, false, nil); err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if !r.MetExpectation {
			t.Errorf("%s-%s: %s / %s: %s", r.CaseID, r.Arm, r.Outcome.Status, r.Expected, r.Error)
		}
	}
}

func TestP2CalibrationBatch(t *testing.T) {
	root := os.Getenv("HARNESS_P2_CALIBRATION")
	if root == "" {
		t.Skip("set new HARNESS_P2_CALIBRATION for retained development calibration")
	}
	binary, err := p2BinaryHash()
	if err != nil {
		t.Fatal(err)
	}
	d, err := execution.NewDocker(context.Background(), execution.DockerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := d.ResourcePolicy(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p := p2Protocol{Version: 1, ID: "p2-calibration-uncommitted", SourceCommit: "development-not-frozen", BinarySHA256: binary, Profile: fixtureProfile(), Docker: d.Info(), Policy: policy, Cases: p2Cases(), Arms: []string{"N", "S", "R"}, ModelDelayMS: 25, SyntheticPricePerMillion: 1, CreatedAt: time.Now().UTC()}
	p2RunBatch(t, p, root)
}

func TestP2DriverCalibration(t *testing.T) {
	binary, err := p2BinaryHash()
	if err != nil {
		t.Fatal(err)
	}
	p := p2Protocol{Version: 1, ID: "calibration", BinarySHA256: binary, Profile: fixtureProfile(), ModelDelayMS: 1}
	// Different cases exercise completed prefix reuse, unknown occupancy and
	// incomplete JSON publication before any formal protocol is frozen.
	for _, id := range []string{"L1", "T3", "C1", "B2"} {
		for _, cas := range p2Cases() {
			if cas.ID != id {
				continue
			}
			t.Run(id, func(t *testing.T) {
				for _, arm := range []string{"N", "S", "R"} {
					root := filepath.Join(t.TempDir(), id+"-"+arm)
					r := p2RunArm(t, p, root, cas, arm)
					if !r.MetExpectation {
						t.Fatalf("%s: %+v", arm, r)
					}
					if arm == "R" && r.Outcome.Restarted && r.Outcome.Status == "complete" {
						var job p2Job
						var a p2RestartActivation
						if err := readRecord(filepath.Join(root, "job.json"), &job); err != nil {
							t.Fatal(err)
						}
						if err := readRecord(filepath.Join(root, "comparison-restart", "activation.json"), &a); err != nil {
							t.Fatal(err)
						}
						bad := r.Outcome
						bad.Budget = a.Seed
						if p2AuthorityMatches(job, bad) {
							t.Fatal("legal old seed accepted as post-execution cost")
						}
					}
				}
			})
		}
	}
}

func TestP2DockerDriverCalibration(t *testing.T) {
	if os.Getenv("HARNESS_DOCKER_TEST") != "1" {
		t.Skip("set HARNESS_DOCKER_TEST=1 for Docker driver calibration")
	}
	binary, err := p2BinaryHash()
	if err != nil {
		t.Fatal(err)
	}
	d, err := execution.NewDocker(context.Background(), execution.DockerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := d.ResourcePolicy(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	p := p2Protocol{Version: 1, ID: "docker-calibration", BinarySHA256: binary, Profile: fixtureProfile(), Docker: d.Info(), Policy: policy, ModelDelayMS: 1}
	for _, cas := range p2Cases() {
		if cas.ID != "D2" && cas.ID != "D4" {
			continue
		}
		t.Run(cas.ID, func(t *testing.T) {
			for _, arm := range []string{"N", "S", "R"} {
				r := p2RunArm(t, p, filepath.Join(t.TempDir(), cas.ID+"-"+arm), cas, arm)
				if !r.MetExpectation {
					t.Fatalf("%s: %+v", arm, r)
				}
			}
		})
	}
}
