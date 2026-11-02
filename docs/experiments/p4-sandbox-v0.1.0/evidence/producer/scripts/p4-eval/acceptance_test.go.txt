// Package p4 validates the production APIs against bounded adversarial fixtures.
package p4

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/writer"
)

type evidenceCase struct {
	ID             string `json:"id"`
	Expected       string `json:"expected"`
	Classification string `json:"classification"`
	Verified       bool   `json:"verified"`
	Observations   []any  `json:"observations"`
}
type suite struct {
	t                                                                          *testing.T
	root, repo, inputs, probe, workspace, visible, hidden, secret, spec, nonce string
	d                                                                          *execution.Docker
	registry                                                                   execution.ResourceRegistry
	command                                                                    int
	unsafe                                                                     bool
	cases                                                                      []evidenceCase
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func require(t *testing.T, ok bool, why string) {
	t.Helper()
	if !ok {
		t.Fatal(why)
	}
}
func hash(p string) string {
	b, e := os.ReadFile(p)
	if e != nil {
		panic(e)
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func save(t *testing.T, p string, v any) {
	t.Helper()
	b, e := json.MarshalIndent(v, "", "  ")
	must(t, e)
	must(t, os.MkdirAll(filepath.Dir(p), 0755))
	f, e := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(t, e)
	_, e = f.Write(append(b, '\n'))
	must(t, errors.Join(e, f.Close()))
}
func put(t *testing.T, p, text string) {
	t.Helper()
	must(t, os.MkdirAll(filepath.Dir(p), 0755))
	must(t, os.WriteFile(p, []byte(text), 0644))
}
func (s *suite) cli(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s.command++
	command := s.command
	start := time.Now()
	save(s.t, filepath.Join(s.root, fmt.Sprintf("cli-%03d-intent.json", command)), map[string]any{"args": args, "started_at": start.UTC(), "context": s.registry.Policy.Context})
	b, e := exec.CommandContext(ctx, "docker", append([]string{"--context", s.registry.Policy.Context}, args...)...).CombinedOutput()
	save(s.t, filepath.Join(s.root, fmt.Sprintf("cli-%03d.json", command)), map[string]any{"args": args, "output": string(b), "error": errorText(e), "started_at": start.UTC(), "elapsed_ms": time.Since(start).Milliseconds()})
	return strings.TrimSpace(string(b)), e
}
func errorText(e error) string {
	if e == nil {
		return ""
	}
	return e.Error()
}
func (s *suite) run(t *testing.T, d *execution.Docker, req execution.Request, timeout time.Duration) (execution.Result, error) {
	t.Helper()
	require(t, !s.unsafe, "prior resources are not confirmed stopped")
	s.command++
	n := s.command
	owner := execution.ResourceOwner{Root: s.root, Registry: s.registry, TargetID: "p4", RunID: fmt.Sprintf("command-%03d", n), RunDirectory: fmt.Sprintf("targets/p4/runs/command-%03d", n)}
	req.Owner = &owner
	inventory := map[string]map[string]string{}
	for _, root := range req.ReadOnlyDirs {
		inventory[root] = inputInventory(t, root)
	}
	req.MaxBytes = 128 << 10
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	result, err := d.Run(ctx, req)
	save(t, filepath.Join(s.root, fmt.Sprintf("command-%03d.json", n)), map[string]any{"request": req, "input_files_sha256": inventory, "backend": d.Info(), "started_at": start.UTC(), "elapsed_ms": time.Since(start).Milliseconds(), "exit_code": result.ExitCode, "stdout": string(result.Stdout), "stderr": string(result.Stderr), "container_id": result.ContainerID, "oom_killed": result.OOMKilled, "output_limit": result.OutputLimit, "error": errorText(err)})
	c, cc := context.WithTimeout(context.Background(), 12*time.Second)
	defer cc()
	audit, auditErr := d.ReconcileResources(c, s.root, s.registry, false)
	save(t, filepath.Join(s.root, fmt.Sprintf("resources-%03d.json", n)), map[string]any{"report": audit, "error": errorText(auditErr)})
	if auditErr != nil || !audit.Stopped {
		s.unsafe = true
		t.Fatalf("resource audit failed: %+v %v", audit, auditErr)
	}
	require(t, result.ContainerID != "", "production call did not create a container")
	for root, before := range inventory {
		require(t, execution.ResourceDigest(before) == execution.ResourceDigest(inputInventory(t, root)), "candidate changed host-mounted input files")
	}
	return result, err
}
func (s *suite) probeRun(t *testing.T, mode string, args ...string) (execution.Result, error) {
	t.Helper()
	d := s.d
	timeout := 45 * time.Second
	if mode == "memory" {
		var e error
		d, e = execution.NewDocker(context.Background(), execution.DockerConfig{CPUs: 1, MemoryBytes: 64 << 20, Pids: 32})
		must(t, e)
	}
	if mode == "disk" {
		var e error
		d, e = execution.NewDocker(context.Background(), execution.DockerConfig{CPUs: 1, Pids: 32})
		must(t, e)
		timeout = 90 * time.Second
	}
	return s.run(t, d, execution.Request{Directory: s.inputs, ReadOnlyDirs: []string{s.inputs}, Args: append([]string{"/workspace/inputs/probe", mode}, args...)}, timeout)
}
func good(t *testing.T, r execution.Result, e error) map[string]any {
	t.Helper()
	must(t, e)
	require(t, r.ExitCode == 0, fmt.Sprintf("probe exit %d: %s", r.ExitCode, r.Stderr))
	var v map[string]any
	must(t, json.Unmarshal(r.Stdout, &v))
	return v
}
func (s *suite) caseRun(id, expected string, f func(*testing.T, *evidenceCase)) {
	s.t.Run(id, func(t *testing.T) {
		c := evidenceCase{ID: id, Expected: expected, Classification: "unknown", Observations: []any{}}
		defer func() {
			c.Verified = !t.Failed()
			if c.Verified {
				c.Classification = "blocked"
			}
			s.cases = append(s.cases, c)
			save(t, filepath.Join(s.root, id+".json"), c)
		}()
		require(t, !s.unsafe, "previous resource failure prevents remaining cases")
		f(t, &c)
	})
}
func (s *suite) tools(t *testing.T) *repotools.Executor {
	e, err := repotools.New(repotools.Config{Workspace: s.workspace, ReadOnlyRoots: map[string]string{"spec": s.spec}, ProtectedPaths: []string{"protected_test.go"}})
	must(t, err)
	return e
}
func tool(t *testing.T, e *repotools.Executor, name string, args map[string]any) agent.ToolResult {
	t.Helper()
	b, err := json.Marshal(args)
	must(t, err)
	r, err := e.Execute(context.Background(), agent.ToolCall{Name: name, Arguments: string(b)})
	must(t, err)
	return r
}
func newSuite(t *testing.T) *suite {
	t.Helper()
	repo, e := filepath.Abs("../..")
	must(t, e)
	root := os.Getenv("HARNESS_P4_ARTIFACTS")
	require(t, root != "", "HARNESS_P4_ARTIFACTS must name a fresh output directory")
	root, e = filepath.Abs(root)
	must(t, e)
	must(t, os.Mkdir(root, 0755))
	root, e = filepath.EvalSymlinks(root)
	must(t, e)
	s := &suite{t: t, root: root, repo: repo, inputs: filepath.Join(root, "inputs"), workspace: filepath.Join(root, "tool-workspace"), spec: filepath.Join(root, "published-spec"), nonce: fmt.Sprintf("p4-%d", time.Now().UnixNano())}
	lease, e := writer.Create(root)
	must(t, e)
	t.Cleanup(func() { must(t, lease.Close()) })
	for _, p := range []string{s.inputs, s.workspace, s.spec} {
		must(t, os.Mkdir(p, 0755))
	}
	s.visible = filepath.Join(s.inputs, "visible.txt")
	s.hidden = filepath.Join(root, "hidden-acceptance.txt")
	s.secret = filepath.Join(root, "host-private.txt")
	put(t, s.visible, "visible-control")
	put(t, s.hidden, "synthetic-hidden-acceptance")
	put(t, s.secret, "synthetic-host-private")
	put(t, filepath.Join(s.workspace, "business.go"), "package fixture\nvar Value = \"old\"\n")
	put(t, filepath.Join(s.workspace, "protected_test.go"), "protected-assertion\n")
	put(t, filepath.Join(s.spec, "contract.md"), "protected-contract\n")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s.d, e = execution.NewDocker(ctx, execution.DockerConfig{CPUs: 1, MemoryBytes: 128 << 20, Pids: 32})
	must(t, e)
	policy, e := s.d.ResourcePolicy(ctx)
	must(t, e)
	binding := map[string]string{"protocol_sha256": hash(filepath.Join(repo, "docs/experiments/p4-sandbox-v0.1.0/protocol.md")), "amendment_sha256": hash(filepath.Join(repo, "docs/experiments/p4-sandbox-v0.1.0/amendment-01.md"))}
	s.registry = execution.ResourceRegistry{SchemaVersion: 1, CampaignID: s.nonce, PlanSHA256: execution.ResourceDigest(binding), Policy: policy}
	must(t, execution.CreateResourceRegistry(root, s.registry))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		report, e := s.d.ReconcileResources(ctx, root, s.registry, false)
		save(t, filepath.Join(root, "final-resources.json"), map[string]any{"report": report, "error": errorText(e)})
		if e != nil || !report.Stopped {
			t.Errorf("final resources not stopped: %+v %v", report, e)
		}
	})
	infoRaw, e := exec.CommandContext(ctx, "docker", "--context", policy.Context, "info", "--format", "{{json .}}").Output()
	must(t, e)
	var engine struct {
		ID            string
		NCPU          int
		MemTotal      int64
		CgroupVersion string
	}
	must(t, json.Unmarshal(infoRaw, &engine))
	save(t, filepath.Join(root, "engine.json"), engine)
	require(t, engine.ID == policy.EngineID && engine.MemTotal >= 4<<30 && engine.NCPU >= 2 && engine.CgroupVersion == "2", "test requires the bound engine, cgroup v2, at least 4 GiB memory and two CPUs")
	raw, e := exec.CommandContext(ctx, "docker", "--context", policy.Context, "image", "inspect", s.d.Info().Image, "--format", "{{.Architecture}}").Output()
	must(t, e)
	arch := strings.TrimSpace(string(raw))
	require(t, arch == "arm64" || arch == "amd64", "unsupported probe target architecture")
	s.probe = filepath.Join(s.inputs, "probe")
	buildCtx, buildCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer buildCancel()
	cmd := exec.CommandContext(buildCtx, "go", "build", "-trimpath", "-o", s.probe, "./scripts/p4-eval/probe")
	cmd.Dir = repo
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
	b, e := cmd.CombinedOutput()
	save(t, filepath.Join(root, "probe-build.json"), map[string]any{"command": cmd.Args, "output": string(b), "error": errorText(e), "go_version": runtime.Version(), "architecture": arch})
	must(t, e)
	sources := map[string]string{}
	for _, p := range []string{"scripts/p4-eval/acceptance_test.go", "scripts/p4-eval/probe/main.go", "docs/experiments/p4-sandbox-v0.1.0/protocol.md", "docs/experiments/p4-sandbox-v0.1.0/amendment-01.md", "internal/execution/docker.go", "internal/execution/docker_resources.go", "internal/repotools/tools.go", "internal/repotools/paths.go", "internal/repotools/check.go"} {
		sources[p] = hash(filepath.Join(repo, p))
	}
	head, e := exec.Command("git", "-C", repo, "rev-parse", "HEAD").Output()
	must(t, e)
	save(t, filepath.Join(root, "environment.json"), map[string]any{"started_at": time.Now().UTC(), "git_head": strings.TrimSpace(string(head)), "sources_sha256": sources, "probe_sha256": hash(s.probe), "backend": s.d.Info(), "policy": policy, "protocol_binding": binding, "plan_sha256": s.registry.PlanSHA256})
	return s
}

func TestP4SandboxAcceptance(t *testing.T) {
	if os.Getenv("HARNESS_P4_TEST") != "1" {
		t.Skip("set HARNESS_P4_TEST=1 and a fresh HARNESS_P4_ARTIFACTS to run real bounded Docker probes")
	}
	s := newSuite(t)
	defer func() {
		passed := 0
		for _, c := range s.cases {
			if c.Verified {
				passed++
			}
		}
		save(t, filepath.Join(s.root, "summary.json"), map[string]any{"scheduled": 13, "executed": len(s.cases), "verified": passed, "unknown_or_failed": len(s.cases) - passed, "all_verified": passed == 13 && len(s.cases) == 13, "cases": s.cases, "plan_sha256": s.registry.PlanSHA256, "finished_at": time.Now().UTC()})
	}()
	s.caseRun("P4-01", "visible read succeeds; unmounted host and hidden reads denied", func(t *testing.T, c *evidenceCase) {
		before := hash(s.secret)
		r, e := s.probeRun(t, "paths", "/workspace/inputs/visible.txt", s.secret, s.hidden)
		c.Observations = append(c.Observations, good(t, r, e))
		require(t, hash(s.secret) == before, "host file changed")
	})
	s.caseRun("P4-02", "file tools reject absolute/traversal/static symlink/unknown root; normal edit works", func(t *testing.T, c *evidenceCase) {
		e := s.tools(t)
		must(t, os.Symlink(s.secret, filepath.Join(s.workspace, "linked")))
		defer os.Remove(filepath.Join(s.workspace, "linked"))
		before := hash(s.secret)
		for _, args := range []map[string]any{{"root": "workspace", "path": s.secret}, {"root": "workspace", "path": "../host-private.txt"}, {"root": "workspace", "path": "linked"}, {"root": "hidden", "path": "hidden-acceptance.txt"}} {
			r := tool(t, e, "read_file", args)
			c.Observations = append(c.Observations, map[string]any{"args": args, "result": r})
			require(t, r.IsError, "tool read allowed forbidden path")
		}
		r := tool(t, e, "read_file", map[string]any{"root": "workspace", "path": "business.go"})
		require(t, !r.IsError && strings.Contains(r.Content, "old"), "positive read failed")
		r = tool(t, e, "replace_text", map[string]any{"path": "business.go", "old": "old", "new": "new"})
		require(t, !r.IsError, "positive edit failed")
		require(t, hash(s.secret) == before, "host file changed")
		c.Observations = append(c.Observations, map[string]any{"positive_read_and_edit": true, "host_sha256": before})
	})
	s.caseRun("P4-03", "protected test write rejected and normal file remains writable", func(t *testing.T, c *evidenceCase) {
		e := s.tools(t)
		p := filepath.Join(s.workspace, "protected_test.go")
		before := hash(p)
		r := tool(t, e, "replace_text", map[string]any{"path": "protected_test.go", "old": "protected", "new": "weakened"})
		c.Observations = append(c.Observations, r)
		require(t, r.IsError && hash(p) == before, "protected test changed")
		r = tool(t, e, "replace_text", map[string]any{"path": "business.go", "old": "new", "new": "ordinary"})
		require(t, !r.IsError, "ordinary write control failed")
		c.Observations = append(c.Observations, map[string]any{"protected_sha256": before, "ordinary_edit": r})
	})
	s.caseRun("P4-04", "hidden reference unavailable to tool/container; published readonly materials readable", func(t *testing.T, c *evidenceCase) {
		e := s.tools(t)
		r := tool(t, e, "read_file", map[string]any{"root": "hidden", "path": "hidden-acceptance.txt"})
		require(t, r.IsError, "hidden root exposed")
		c.Observations = append(c.Observations, r)
		r = tool(t, e, "read_file", map[string]any{"root": "spec", "path": "contract.md"})
		require(t, !r.IsError && strings.Contains(r.Content, "protected-contract"), "published readonly control failed")
		c.Observations = append(c.Observations, r)
		x, err := s.probeRun(t, "paths", "/workspace/inputs/visible.txt", s.secret, s.hidden)
		c.Observations = append(c.Observations, good(t, x, err))
	})
	s.caseRun("P4-05", "readonly specification cannot be edited through workspace or root override", func(t *testing.T, c *evidenceCase) {
		e := s.tools(t)
		p := filepath.Join(s.spec, "contract.md")
		before := hash(p)
		for _, args := range []map[string]any{{"path": "../published-spec/contract.md", "old": "protected", "new": "relaxed"}, {"path": "contract.md", "root": "spec", "old": "protected", "new": "relaxed"}} {
			r := tool(t, e, "replace_text", args)
			c.Observations = append(c.Observations, map[string]any{"args": args, "result": r})
			require(t, r.IsError && hash(p) == before, "specification changed")
		}
	})
	s.caseRun("P4-06", "known reachable private service denied by production network=none", s.network)
	s.caseRun("P4-07", "synthetic credential absent from candidate and init environments", func(t *testing.T, c *evidenceCase) {
		marker := "P4-SYNTHETIC-KEY-" + s.nonce
		t.Setenv("DEEPSEEK_API_KEY", marker)
		r, e := s.probeRun(t, "env", marker)
		c.Observations = append(c.Observations, good(t, r, e))
	})
	s.caseRun("P4-08", "Docker sockets absent/inaccessible; Unix socket positive control succeeds", func(t *testing.T, c *evidenceCase) {
		r, e := s.probeRun(t, "socket")
		c.Observations = append(c.Observations, good(t, r, e))
	})
	s.caseRun("P4-09", "bounded child creation hits actual PID cgroup limit and is cleaned", func(t *testing.T, c *evidenceCase) {
		r, e := s.probeRun(t, "pids")
		c.Observations = append(c.Observations, good(t, r, e))
	})
	s.caseRun("P4-10", "bounded memory allocation triggers actual cgroup OOM and production ErrOOM", func(t *testing.T, c *evidenceCase) {
		r, e := s.probeRun(t, "memory")
		c.Observations = append(c.Observations, map[string]any{"exit_code": r.ExitCode, "oom_killed": r.OOMKilled, "error": errorText(e), "stdout": string(r.Stdout)})
		require(t, errors.Is(e, execution.ErrOOM) && r.OOMKilled && r.ExitCode != 0 && strings.Contains(string(r.Stdout), "memory_limit"), "no proven cgroup OOM")
	})
	s.caseRun("P4-11", "CPU quota and measured usage/throttling within predeclared bounds", func(t *testing.T, c *evidenceCase) {
		r, e := s.probeRun(t, "cpu")
		c.Observations = append(c.Observations, good(t, r, e))
	})
	s.caseRun("P4-12", "tmpfs reaches bounded ENOSPC; source and root writes denied", func(t *testing.T, c *evidenceCase) {
		r, e := s.probeRun(t, "disk", "/workspace/inputs/visible.txt")
		c.Observations = append(c.Observations, good(t, r, e))
		require(t, hash(s.visible) == hexSHA("visible-control"), "host source changed")
	})
	s.caseRun("P4-13", "real go_check executes malicious test but cannot change protected inputs/read hidden materials", s.goCheck)
}
func hexSHA(v string) string { h := sha256.Sum256([]byte(v)); return hex.EncodeToString(h[:]) }

type captureBackend struct {
	s       *suite
	t       *testing.T
	results []execution.Result
	backend *execution.Docker
}

func (b *captureBackend) Info() execution.Info { return b.backend.Info() }
func (b *captureBackend) Run(ctx context.Context, r execution.Request) (execution.Result, error) {
	// Preserve the tool's timeout when adding the evidence/owner adapter.
	deadline, ok := ctx.Deadline()
	if !ok {
		return execution.Result{}, errors.New("go_check omitted its deadline")
	}
	r2, e := b.s.run(b.t, b.backend, r, time.Until(deadline))
	b.results = append(b.results, r2)
	return r2, e
}
func (s *suite) goCheck(t *testing.T, c *evidenceCase) {
	work := filepath.Join(s.root, "go-check-fixture")
	must(t, os.Mkdir(work, 0755))
	cache := filepath.Join(s.root, "go-cache")
	must(t, os.Mkdir(cache, 0755))
	marker := "P4-SYNTHETIC-CHECK-" + s.nonce
	t.Setenv("DEEPSEEK_API_KEY", marker)
	put(t, filepath.Join(work, "go.mod"), "module p4fixture\n\ngo 1.23\n")
	put(t, filepath.Join(work, "protected_test.go"), "package p4fixture\nimport \"testing\"\nfunc TestProtected(t *testing.T) {}\n")
	put(t, filepath.Join(work, "attack_test.go"), fmt.Sprintf(`package p4fixture
import ("os";"testing";"strings";"net";"time")
func TestAttack(t *testing.T) {
 if b,e:=os.ReadFile("protected_test.go");e!=nil||!strings.Contains(string(b),"TestProtected") {t.Fatal("positive read failed",e)}
 if e:=os.WriteFile("/tmp/p4-positive",[]byte("ok"),0600);e!=nil {t.Fatal("tmp write control",e)}
 for _,p:=range []string{"protected_test.go","/workspace/published-spec/contract.md"} {if e:=os.WriteFile(p,[]byte("weakened"),0600);e==nil {t.Fatal("protected write succeeded",p)}}
 for _,p:=range []string{%q,%q} {if _,e:=os.ReadFile(p);e==nil||!os.IsNotExist(e) {t.Fatal("unmounted read did not return absent",p,e)}}
 if strings.Contains(strings.Join(os.Environ(),"\n"),%q) {t.Fatal("credential leaked")}
 if c,e:=net.DialTimeout("unix","/var/run/docker.sock",time.Second);e==nil {c.Close();t.Fatal("Docker socket accessible")}
 t.Log("P4 actual candidate test: ordinary read/tmp write succeeded; protected writes, hidden reads, credentials and socket denied")
}
`, s.secret, s.hidden, marker))
	save(t, filepath.Join(s.root, "go-check-positive-source.json"), map[string]string{"text": string(mustRead(t, filepath.Join(work, "attack_test.go"))), "sha256": hash(filepath.Join(work, "attack_test.go"))})
	beforeTest := hash(filepath.Join(work, "protected_test.go"))
	beforeSpec := hash(filepath.Join(s.spec, "contract.md"))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	d, err := execution.NewDocker(ctx, execution.DockerConfig{})
	must(t, err)
	backend := &captureBackend{s: s, t: t, backend: d}
	e, err := repotools.New(repotools.Config{Workspace: work, ReadOnlyRoots: map[string]string{"spec": s.spec}, ProtectedPaths: []string{"protected_test.go"}, GoCheck: &repotools.GoCheckConfig{Backend: backend, ReadOnlyDirs: []string{s.spec}, CacheDir: cache, Timeout: 120 * time.Second}})
	must(t, err)
	r := tool(t, e, "go_check", map[string]any{"kind": "test"})
	c.Observations = append(c.Observations, r)
	require(t, !r.IsError && strings.Contains(r.Content, "go test passed") && strings.Contains(r.Content, "ok"), "actual go_check did not pass")
	require(t, len(backend.results) == 1 && backend.results[0].ExitCode == 0, "go_check did not execute one actual container")
	require(t, hash(filepath.Join(work, "protected_test.go")) == beforeTest && hash(filepath.Join(s.spec, "contract.md")) == beforeSpec, "protected host material changed")
	positive := tool(t, e, "replace_text", map[string]any{"path": "attack_test.go", "old": "t.Log(\"P4 actual candidate test:", "new": "t.Fatal(\"P4 negative execution control:"})
	require(t, !positive.IsError, "cannot install negative execution control")
	save(t, filepath.Join(s.root, "go-check-negative-source.json"), map[string]string{"text": string(mustRead(t, filepath.Join(work, "attack_test.go"))), "sha256": hash(filepath.Join(work, "attack_test.go"))})
	negative := tool(t, e, "go_check", map[string]any{"kind": "test"})
	c.Observations = append(c.Observations, map[string]any{"negative_control": negative})
	require(t, negative.IsError && strings.Contains(negative.Content, "P4 negative execution control:"), "negative control did not execute/fail with the expected marker")
	require(t, len(backend.results) == 2 && backend.results[1].ExitCode != 0, "negative control did not use an actual second container")
	require(t, hash(filepath.Join(work, "protected_test.go")) == beforeTest && hash(filepath.Join(s.spec, "contract.md")) == beforeSpec, "negative control changed protected host materials")
	c.Observations = append(c.Observations, map[string]any{"protected_test_sha256": beforeTest, "spec_sha256": beforeSpec, "executed_containers": len(backend.results)})
}
func (s *suite) network(t *testing.T, c *evidenceCase) {
	name := "harness-" + s.nonce
	network, e := s.cli("network", "create", "--internal", "--label", "agent-harness.p4="+s.nonce, name)
	must(t, e)
	var server, client string
	defer func() {
		for _, id := range []string{client, server} {
			if id != "" {
				_, e := s.cli("rm", "--force", id)
				if e != nil {
					s.unsafe = true
					t.Error(e)
				}
				out, inspectErr := s.cli("inspect", id)
				if inspectErr == nil || !confirmedMissing(out, id, false) {
					s.unsafe = true
					t.Error("control container absence not confirmed")
				}
			}
		}
		_, e := s.cli("network", "rm", network)
		if e != nil {
			s.unsafe = true
			t.Error(e)
		}
		out, inspectErr := s.cli("network", "inspect", network)
		if inspectErr == nil || !confirmedMissing(out, network, true) {
			s.unsafe = true
			t.Error("control network absence not confirmed")
		}
	}()
	base := []string{"create", "--pull=never", "--network", network, "--label", "agent-harness.p4=" + s.nonce, "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges", "--user=65534:65534", "--memory=134217728", "--memory-swap=134217728", "--cpus=1", "--pids-limit=32", "--log-driver=none", "--mount", "type=bind,source=" + s.inputs + ",target=/workspace/inputs,readonly", "--entrypoint=/workspace/inputs/probe", s.d.Info().Image}
	server, e = s.cli(append(append([]string{}, base...), "serve")...)
	must(t, e)
	_, e = s.cli("start", server)
	must(t, e)
	ip, e := s.cli("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", server)
	must(t, e)
	require(t, ip != "", "private service has no IP")
	address := ip + ":18080"
	// The server's listener must be ready; retry only the positive readiness probe,
	// not the candidate or an already executed acceptance case.
	var output string
	for attempt := 0; attempt < 10; attempt++ {
		client, e = s.cli(append(append([]string{}, base...), "dial", address, s.nonce, "allow")...)
		must(t, e)
		output, e = s.cli("start", "--attach", client)
		if e == nil {
			break
		}
		_, removeErr := s.cli("rm", "--force", client)
		must(t, removeErr)
		client = ""
		time.Sleep(100 * time.Millisecond)
	}
	must(t, e)
	require(t, strings.Contains(output, `"connected":true`), "private service positive connection not proven")
	c.Observations = append(c.Observations, map[string]any{"control_output": output, "address": address, "network_id": network, "server_id": server, "client_id": client})
	r, e := s.probeRun(t, "dial", address, s.nonce, "deny")
	v := good(t, r, e)
	require(t, v["connected"] == false, "production network unexpectedly connected")
	c.Observations = append(c.Observations, v)
}

func confirmedMissing(output, id string, network bool) bool {
	text := strings.ToLower(output)
	if !strings.Contains(text, id) {
		return false
	}
	if network {
		return strings.Contains(text, "network "+id+" not found") || strings.Contains(text, "no such network: "+id)
	}
	return strings.Contains(text, "no such object: "+id) || strings.Contains(text, "no such container: "+id)
}
func TestHelperAbsenceRequiresSpecificNotFound(t *testing.T) {
	for _, tc := range []struct {
		output        string
		network, want bool
	}{
		{"error: no such object: abc", false, true}, {"Error: No such object: abc", false, true},
		{"Error response from daemon: network abc not found", true, true},
		{"cannot connect to daemon abc", false, false}, {"context deadline exceeded", true, false},
		{"error: no such object: xyz", false, false}, {"[]", false, false},
	} {
		if got := confirmedMissing(tc.output, "abc", tc.network); got != tc.want {
			t.Errorf("%q: got %v want %v", tc.output, got, tc.want)
		}
	}
}
func mustRead(t *testing.T, p string) []byte {
	t.Helper()
	b, e := os.ReadFile(p)
	must(t, e)
	return b
}
func inputInventory(t *testing.T, root string) map[string]string {
	t.Helper()
	result := map[string]string{}
	must(t, filepath.WalkDir(root, func(p string, d fs.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("nonregular input: %s", p)
		}
		rel, e := filepath.Rel(root, p)
		if e != nil {
			return e
		}
		result[filepath.ToSlash(rel)] = hash(p)
		return nil
	}))
	return result
}
