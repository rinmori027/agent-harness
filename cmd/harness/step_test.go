package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/stepresume"
)

type stepFixture struct {
	config          stepRequest
	path            string
	gets            atomic.Int32
	posts           atomic.Int32
	changedMetadata atomic.Bool
	blockSecond     atomic.Bool
	truncateSecond  atomic.Bool
	malformedSecond atomic.Bool
}

func newStepFixture(t *testing.T) *stepFixture {
	t.Helper()
	f := &stepFixture{}
	base := t.TempDir()
	workspace := filepath.Join(base, "workspace")
	readonly := filepath.Join(base, "spec")
	for _, dir := range []string{workspace, readonly} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(workspace, "hello.txt"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(readonly, "spec.md"), []byte("replace old with new"), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer step-cli-test-secret" {
			t.Errorf("invalid authorization header")
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/models":
			f.gets.Add(1)
			body := `{"object":"list","data":[{"id":"test-step-model","context_window":100,"max_output_tokens":20,"input_modalities":["text"],"output_modalities":["text"]}]}`
			if f.changedMetadata.Load() {
				body += "\n"
			}
			io.WriteString(w, body)
		case r.Method == http.MethodPost && r.URL.Path == "/chat/completions":
			n := f.posts.Add(1)
			var request struct {
				Model    string `json:"model"`
				Messages []struct {
					Role       string `json:"role"`
					Content    string `json:"content"`
					ToolCallID string `json:"tool_call_id"`
				} `json:"messages"`
				Tools []struct {
					Function struct {
						Name string `json:"name"`
					} `json:"function"`
				} `json:"tools"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Model != "test-step-model" {
				t.Errorf("request: %+v err=%v", request, err)
			}
			if n == 2 && f.truncateSecond.Load() {
				w.Header().Set("Content-Length", "1000")
				io.WriteString(w, `{"choices":`)
				return
			}
			if n == 2 && f.malformedSecond.Load() {
				io.WriteString(w, `{`)
				return
			}
			if n == 2 && f.blockSecond.Load() {
				<-r.Context().Done()
				return
			}
			for _, tool := range request.Tools {
				if tool.Function.Name == "go_check" && !f.config.Execution.GoCheck {
					t.Error("file-only session advertised execution")
				}
			}
			if n == 1 {
				body := `{"choices":[{"message":{"role":"assistant","content":"read then edit","tool_calls":[{"id":"read","type":"function","function":{"name":"read_file","arguments":"{\"root\":\"workspace\",\"path\":\"hello.txt\"}"}},{"id":"edit","type":"function","function":{"name":"replace_text","arguments":"{\"path\":\"hello.txt\",\"old\":\"old\",\"new\":\"new\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}`
				if f.config.Execution.GoCheck {
					body = strings.Replace(body, `}]},"finish_reason"`, `},{"id":"check","type":"function","function":{"name":"go_check","arguments":"{\"kind\":\"test\"}"}}]},"finish_reason"`, 1)
				}
				io.WriteString(w, body)
			} else {
				foundRead, foundEdit, foundCheck := false, false, false
				for _, message := range request.Messages {
					if message.Role == "tool" && message.ToolCallID == "read" && strings.Contains(message.Content, "old") {
						foundRead = true
					}
					if message.Role == "tool" && message.ToolCallID == "edit" {
						foundEdit = true
					}
					if message.Role == "tool" && message.ToolCallID == "check" && strings.HasPrefix(message.Content, "go test passed") {
						foundCheck = true
					}
				}
				if !foundRead || !foundEdit || f.config.Execution.GoCheck && !foundCheck {
					t.Errorf("lost tool results: %+v", request.Messages)
				}
				io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"submitted"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}`)
			}
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("DEEPSEEK_API_KEY", "step-cli-test-secret")
	f.config = stepRequest{SchemaVersion: 1, RootDirectory: filepath.Join(base, "host"), Workspace: workspace,
		Initial: []agent.Message{{Role: agent.RoleUser, Content: "Replace old with new in hello.txt"}},
		Limits:  stepLimits{3, 6}, Budget: budget.Limits{MaxCalls: 6, MaxTokens: 1000}, Deadline: time.Now().UTC().Add(5 * time.Minute),
		Model: stepModel{Name: "test-step-model", Endpoint: server.URL + "/chat/completions", MaxTokens: 16}, ReadOnlyRoots: map[string]string{"spec": readonly}}
	f.path = filepath.Join(base, "request.json")
	f.write(t)
	return f
}

func (f *stepFixture) write(t *testing.T) {
	t.Helper()
	b, err := json.MarshalIndent(f.config, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.path, b, 0600); err != nil {
		t.Fatal(err)
	}
}

func (f *stepFixture) run(t *testing.T, extra ...string) (int, string, string) {
	t.Helper()
	args := append([]string{"step", "--config", f.path}, extra...)
	var out, errout bytes.Buffer
	code := run(context.Background(), args, &out, &errout)
	return code, out.String(), errout.String()
}

func TestStepCheckDoesNotUseCredentialsNetworkExecutionOrWrite(t *testing.T) {
	f := newStepFixture(t)
	t.Setenv("DEEPSEEK_API_KEY", "")
	before, err := stepresume.Capture(context.Background(), f.config.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	code, out, errout := f.run(t, "--check")
	if code != 0 || !strings.Contains(out, "were not queried") || errout != "" || f.gets.Load() != 0 || f.posts.Load() != 0 {
		t.Fatalf("code=%d out=%s err=%s requests=%d/%d", code, out, errout, f.gets.Load(), f.posts.Load())
	}
	if _, err := os.Lstat(f.config.RootDirectory); !os.IsNotExist(err) {
		t.Fatalf("check created control output: %v", err)
	}
	if err := before.Matches(context.Background(), f.config.Workspace); err != nil {
		t.Fatal(err)
	}
}

func TestStepCommandRunsProductionFileToolsWithBudgetAndTerminalReentry(t *testing.T) {
	f := newStepFixture(t)
	if code, out, errout := f.run(t); code != 0 || errout != "" || !strings.Contains(out, "cumulative model attempts=2 tool attempts=2") {
		t.Fatalf("code=%d out=%s err=%s", code, out, errout)
	}
	if f.gets.Load() != 1 || f.posts.Load() != 2 {
		t.Fatalf("requests=%d/%d", f.gets.Load(), f.posts.Load())
	}
	b, err := os.ReadFile(filepath.Join(f.config.Workspace, "hello.txt"))
	if err != nil || string(b) != "new" {
		t.Fatalf("workspace=%q %v", b, err)
	}
	ledgerPath := filepath.Join(f.config.RootDirectory, "session/generations/000001/budget/budget.json")
	var ledger budget.Snapshot
	if err := stepReadJSON(ledgerPath, &ledger); err != nil {
		t.Fatal(err)
	}
	if ledger.Totals.Calls != 2 || ledger.Totals.KnownTokens != 24 || ledger.Totals.UnknownTokens != 0 || ledger.Totals.ReservedTokens != 0 {
		t.Fatalf("ledger=%+v", ledger.Totals)
	}
	original, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	if code, out, errout := f.run(t, "--resume"); code != 0 || errout != "" {
		t.Fatalf("resume code=%d out=%s err=%s", code, out, errout)
	}
	if f.posts.Load() != 2 || f.gets.Load() != 2 {
		t.Fatalf("terminal reentry generated: %d/%d", f.gets.Load(), f.posts.Load())
	}
	current, _ := os.ReadFile(ledgerPath)
	if !bytes.Equal(original, current) {
		t.Fatal("terminal reentry changed budget")
	}
	checks, err := os.ReadDir(filepath.Join(f.config.RootDirectory, "revalidations"))
	if err != nil || len(checks) != 1 {
		t.Fatalf("missing revalidation: %v %v", checks, err)
	}
	if err := filepath.WalkDir(f.config.RootDirectory, func(path string, e os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.IsDir() {
			return nil
		}
		b, err := os.ReadFile(path)
		if err == nil && bytes.Contains(b, []byte("step-cli-test-secret")) {
			t.Errorf("secret persisted in %s", path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStepRejectsConfigurationBinaryAndReadOnlyInputDrift(t *testing.T) {
	for _, kind := range []string{"request", "binary", "readonly", "metadata", "original-models", "resource-records"} {
		t.Run(kind, func(t *testing.T) {
			f := newStepFixture(t)
			if code, _, errout := f.run(t); code != 0 {
				t.Fatal(errout)
			}
			switch kind {
			case "request":
				f.config.Initial[0].Content = "a changed task"
				f.write(t)
			case "binary":
				var h stepHost
				if err := stepReadJSON(filepath.Join(f.config.RootDirectory, "host.json"), &h); err != nil {
					t.Fatal(err)
				}
				h.BinarySHA256 = strings.Repeat("0", 64)
				b, _ := json.MarshalIndent(h, "", "  ")
				if err := os.WriteFile(filepath.Join(f.config.RootDirectory, "host.json"), append(b, '\n'), 0600); err != nil {
					t.Fatal(err)
				}
			case "readonly":
				if err := os.WriteFile(filepath.Join(f.config.ReadOnlyRoots["spec"], "spec.md"), []byte("changed input"), 0600); err != nil {
					t.Fatal(err)
				}
			case "metadata":
				f.changedMetadata.Store(true)
			case "original-models":
				if err := os.WriteFile(filepath.Join(f.config.RootDirectory, "models.json"), []byte("changed source"), 0600); err != nil {
					t.Fatal(err)
				}
			case "resource-records":
				if err := os.Mkdir(filepath.Join(f.config.RootDirectory, "resources"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			if code, _, errout := f.run(t, "--resume"); code == 0 || errout == "" {
				t.Fatalf("accepted %s drift: code=%d err=%s", kind, code, errout)
			}
			if f.posts.Load() != 2 {
				t.Fatal("rejected resume generated model calls")
			}
		})
	}
}

func TestStepRejectsUnsafeLocalInputsWithoutRequestsOrOutput(t *testing.T) {
	for _, kind := range []string{"overlap", "readonly-exposure", "pending-history", "symlink-workspace", "symlink-file", "unknown-field", "external-execution"} {
		t.Run(kind, func(t *testing.T) {
			f := newStepFixture(t)
			switch kind {
			case "overlap":
				f.config.RootDirectory = filepath.Join(f.config.Workspace, "host")
			case "readonly-exposure":
				f.config.ReadOnlyRoots["unsafe"] = filepath.Dir(f.config.RootDirectory)
			case "pending-history":
				f.config.Initial = []agent.Message{{Role: agent.RoleAssistant, ToolCalls: []agent.ToolCall{{ID: "unsafe", Name: "read_file", Arguments: "{}"}}}}
			case "symlink-workspace":
				link := filepath.Join(filepath.Dir(f.path), "linked-workspace")
				if err := os.Symlink(f.config.Workspace, link); err != nil {
					t.Fatal(err)
				}
				f.config.Workspace = link
			case "symlink-file":
				if err := os.Symlink(filepath.Join(f.config.ReadOnlyRoots["spec"], "spec.md"), filepath.Join(f.config.Workspace, "linked")); err != nil {
					t.Fatal(err)
				}
			}
			f.write(t)
			if kind == "unknown-field" || kind == "external-execution" {
				b, _ := os.ReadFile(f.path)
				field := `"unknown": true,`
				if kind == "external-execution" {
					field = `"trusted_local": true,`
				}
				b = bytes.Replace(b, []byte(`"execution": {`), []byte(`"execution": {`+field), 1)
				if err := os.WriteFile(f.path, b, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if code, _, errout := f.run(t, "--check"); code != 2 || errout == "" {
				t.Fatalf("accepted unsafe %s: code=%d err=%s", kind, code, errout)
			}
			if f.gets.Load() != 0 || f.posts.Load() != 0 {
				t.Fatal("unsafe request performed network I/O")
			}
			if _, err := os.Lstat(f.config.RootDirectory); !os.IsNotExist(err) {
				t.Fatalf("unsafe request created output: %v", err)
			}
		})
	}
}

func TestStepStaticResourceScopeRejectsForeignOwnerImageAndMounts(t *testing.T) {
	f := newStepFixture(t)
	c, err := loadStepRequest(f.path)
	if err != nil {
		t.Fatal(err)
	}
	registry := execution.ResourceRegistry{SchemaVersion: 1, CampaignID: "step-test", PlanSHA256: strings.Repeat("a", 64), Policy: execution.ResourcePolicy{Protocol: execution.ResourceProtocol, Context: "test", EngineID: "engine"}}
	h := stepHost{Request: c, Resources: &registry, Backend: execution.Info{Kind: execution.KindDocker, Image: "sha256:" + strings.Repeat("b", 64)}}
	owner := stepOwner(h)
	intent := execution.ResourceIntent{SchemaVersion: 1, CommandID: strings.Repeat("c", 32), Name: "harness-owned-" + strings.Repeat("c", 32), Owner: owner, Image: h.Backend.Image, ArgsSHA256: strings.Repeat("d", 64), CreatedAt: time.Now().UTC(), Mounts: []execution.ResourceMount{{Source: c.Workspace, Destination: "/workspace/" + filepath.Base(c.Workspace), ReadOnly: true}, {Source: c.ReadOnlyRoots["spec"], Destination: "/workspace/spec", ReadOnly: true}}}
	if err := stepValidateResources(h, []execution.ResourceEntry{{Intent: intent}}); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*execution.ResourceIntent){func(i *execution.ResourceIntent) {
		i.Owner.RunID = "foreign"
		i.Owner.RunDirectory = "targets/session/runs/foreign"
	}, func(i *execution.ResourceIntent) { i.Image = "sha256:" + strings.Repeat("e", 64) }, func(i *execution.ResourceIntent) {
		i.Mounts[0].Source = c.RootDirectory
		i.Mounts[0].Destination = "/workspace/" + filepath.Base(c.RootDirectory)
	}} {
		bad := intent
		bad.Mounts = append([]execution.ResourceMount(nil), intent.Mounts...)
		mutate(&bad)
		if err := stepValidateResources(h, []execution.ResourceEntry{{Intent: bad}}); err == nil {
			t.Fatalf("accepted foreign resource: %+v", bad)
		}
	}
}

func TestStepCLIChild(t *testing.T) {
	p := os.Getenv("HARNESS_STEP_CHILD_CONFIG")
	if p == "" {
		return
	}
	code := run(context.Background(), []string{"step", "--config", p}, os.Stdout, os.Stderr)
	if code != 0 {
		t.Fatalf("child exit %d", code)
	}
}

func TestStepCLIResumesKilledWriterWithFreshCapabilitiesAndCumulativeBudget(t *testing.T) {
	f := newStepFixture(t)
	f.blockSecond.Store(true)
	log, err := os.Create(filepath.Join(filepath.Dir(f.path), "child.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestStepCLIChild$", "-test.timeout=45s")
	cmd.Env = append(os.Environ(), "HARNESS_STEP_CHILD_CONFIG="+f.path)
	cmd.Stdout = log
	cmd.Stderr = log
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	waited := false
	defer func() {
		if !waited {
			_ = cmd.Process.Kill()
			<-done
		}
	}()
	until := time.Now().Add(20 * time.Second)
	for f.posts.Load() < 2 && time.Now().Before(until) {
		select {
		case err := <-done:
			waited = true
			b, _ := os.ReadFile(log.Name())
			t.Fatalf("child exited before in-flight call: %v\n%s", err, b)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	if f.posts.Load() != 2 {
		t.Fatal("second provider request was not observed")
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-done
	waited = true
	f.blockSecond.Store(false)
	if code, out, errout := f.run(t, "--resume"); code != 0 || errout != "" || !strings.Contains(out, "cumulative model attempts=3 tool attempts=2") {
		t.Fatalf("resume %d %s %s", code, out, errout)
	}
	var ledger budget.Snapshot
	if err = stepReadJSON(filepath.Join(f.config.RootDirectory, "session/generations/000002/budget/budget.json"), &ledger); err != nil {
		t.Fatal(err)
	}
	if ledger.Totals.Calls != 3 || ledger.Totals.KnownTokens != 24 || ledger.Totals.UnknownTokens != 116 || ledger.Totals.ReservedTokens != 0 {
		t.Fatalf("lost or double-counted usage: %+v", ledger.Totals)
	}
	if f.gets.Load() != 2 || f.posts.Load() != 3 {
		t.Fatalf("requests=%d/%d", f.gets.Load(), f.posts.Load())
	}
}

func TestStepDockerGoCheckIntegration(t *testing.T) {
	if os.Getenv("HARNESS_DOCKER_TEST") != "1" {
		t.Skip("set HARNESS_DOCKER_TEST=1 for real owned Docker integration")
	}
	f := newStepFixture(t)
	f.config.Execution.GoCheck = true
	f.write(t)
	for name, content := range map[string]string{"go.mod": "module example.com/step-fixture\n\ngo 1.23.0\n", "value_test.go": "package fixture\nimport (\"os\";\"testing\")\nfunc TestValue(t *testing.T){b,e:=os.ReadFile(\"hello.txt\");if e!=nil||string(b)!=\"new\"{t.Fatal(string(b),e)}}\n"} {
		if err := os.WriteFile(filepath.Join(f.config.Workspace, name), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if code, out, errout := f.run(t); code != 0 || errout != "" || !strings.Contains(out, "tool attempts=3") {
		t.Fatalf("Docker session %d %s %s", code, out, errout)
	}
	var host stepHost
	if err := stepReadJSON(filepath.Join(f.config.RootDirectory, "host.json"), &host); err != nil {
		t.Fatal(err)
	}
	if host.Resources == nil {
		t.Fatal("missing Docker registry")
	}
	entries, err := execution.ReadResources(host.Request.RootDirectory, *host.Resources)
	if err != nil || len(entries) != 1 || entries[0].Removed == nil {
		t.Fatalf("unconfirmed Docker command: %+v %v", entries, err)
	}
	d, err := execution.NewDocker(context.Background(), execution.DockerConfig{Image: host.Backend.Image, CPUs: host.Backend.CPUs, MemoryBytes: host.Backend.MemoryBytes, Pids: host.Backend.Pids})
	if err != nil {
		t.Fatal(err)
	}
	report, err := d.ReconcileResources(context.Background(), host.Request.RootDirectory, *host.Resources, false)
	if err != nil || !report.Stopped {
		t.Fatalf("live Docker resources: %+v %v", report, err)
	}
	before, err := os.ReadDir(filepath.Join(host.Request.RootDirectory, "resource-checks"))
	if err != nil {
		t.Fatal(err)
	}
	if code, out, errout := f.run(t, "--resume", "--cleanup-resources"); code != 0 || errout != "" {
		t.Fatalf("terminal resource check %d %s %s", code, out, errout)
	}
	after, err := os.ReadDir(filepath.Join(host.Request.RootDirectory, "resource-checks"))
	if err != nil || len(after) <= len(before) {
		t.Fatalf("explicit terminal resource request was ignored: %v %v", after, err)
	}
	if f.posts.Load() != 2 {
		t.Fatal("terminal cleanup generated new requests")
	}
}
