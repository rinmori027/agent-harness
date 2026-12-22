package eval

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
)

func scriptedEdits(calls ...agent.ToolCall) ScriptedStep {
	return func(context.Context, []agent.Message, []agent.ToolSpec) (agent.Reply, error) {
		return agent.Reply{Finish: agent.FinishToolCalls, ToolCalls: calls}, nil
	}
}

func TestCouplingTrials(t *testing.T) {
	if testing.Short() {
		t.Skip("runs local module gates")
	}
	cfg := CouplingConfig{Backend: execution.Local{}, Budget: 48, Concurrency: 2, Online: true, Evidence: runtime.EvidenceStatement}
	tasks, err := couplingCases([]string{"thread", "early", "rev-comment_inline", "rev-string_literal_mutate"})
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		t.Run(task.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			if task.revision != nil {
				r, err := runCouplingTrial(ctx, cfg, task, ArmRuntimeSpecGraded, 1, func(string, int) (agent.Model, error) { return NewScriptedModel("unchanged"), nil })
				if err != nil || r.Injected == "" || r.Invalidation == nil {
					t.Fatalf("revision: %v %+v", err, r)
				}
				if task.revision.Operator == "comment_inline" && (!r.Verified || r.Invalidation.EarlyCutoffs == 0) {
					t.Fatalf("missing cutoff: %+v", r)
				}
				if task.revision.Operator == "string_literal_mutate" && (r.Verified || r.Invalidation.GradeBehavior == 0 || r.Invalidation.EvidenceMissing == 0) {
					t.Fatalf("unobserved error path was accepted: %+v", r)
				}
				t.Logf("injected %s, grades %+v", r.Injected, r.Invalidation)
				return
			}
			nodes := buildSimChainTopology(2, 1, 0)
			dirs, _, err := materializeSimChain(t.TempDir(), nodes)
			if err != nil {
				t.Fatal(err)
			}
			edits := func(i int, stub, three bool) []agent.ToolCall {
				n := nodes[i]
				src, test := renderSimStepCode(n, nil, three, stub)
				if task.name == "early" && i == 1 && !stub {
					src = strings.Replace(src, "core.Tag(tenant, name)", "core.Tag(normalizeTenant(tenant), normalizeName(name))", 1)
				}
				var out []agent.ToolCall
				for j, name := range []string{"step.go", "step_test.go"} {
					b, err := os.ReadFile(filepath.Join(dirs[n.ID], name))
					if err != nil {
						t.Fatal(err)
					}
					out = append(out, simReplaceCall(name, name, string(b), []string{src, test}[j]))
				}
				return out
			}
			stub := edits(1, true, false)
			final := edits(1, false, task.name == "thread")
			leaf := edits(2, false, false)
			leaf = append(leaf, simReplaceCall("submit", "submit.go", "return Step(name)", "return Step(tenant,name)"))
			impl := []agent.ToolCall{}
			for i, name := range []string{"step.go", "step_test.go"} {
				var a, b struct{ New string }
				if err := json.Unmarshal([]byte(stub[i].Arguments), &a); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(final[i].Arguments), &b); err != nil {
					t.Fatal(err)
				}
				if a.New != b.New {
					impl = append(impl, simReplaceCall("final"+name, name, a.New, b.New))
				}
			}
			if task.name == "early" {
				for _, path := range []string{"tenant.go", "name.go"} {
					impl = append(impl, simReplaceCall("import"+path, path, "package m1_0", "package m1_0\nimport \"strings\""), simReplaceCall("trim"+path, path, "return s", "return strings.TrimSpace(s)"))
				}
			}
			started := make(chan struct{})
			var once sync.Once
			r, err := runCouplingTrial(ctx, cfg, task, ArmRuntimeSpec, 1, func(id string, attempt int) (agent.Model, error) {
				if id == "m2_0" {
					once.Do(func() { close(started) })
					return NewScriptedModel("done", scriptedEdits(leaf...)), nil
				}
				if attempt > 1 {
					return NewScriptedModel("repaired", scriptedEdits(simReplaceCall("fix", "m2_0/step.go", "m1_0.Step(tenant, name)", "m1_0.Step(tenant, name, 2)"))), nil
				}
				return NewScriptedModel("done", scriptedEdits(stub...), nil, func(ctx context.Context, msgs []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
					select {
					case <-started:
					case <-ctx.Done():
						return agent.Reply{}, ctx.Err()
					}
					return scriptedEdits(impl...)(ctx, msgs, tools)
				}), nil
			})
			t.Logf("stats=%+v timeline=%+v merges=%v", r.Speculation, r.Timeline, r.Merges)
			if err != nil || !r.Verified || r.Speculation == nil || r.Speculation.SpeculativeStarts == 0 {
				t.Fatalf("%v %+v", err, r)
			}
			if task.name == "thread" && (r.Speculation.Mismatched != 1 || len(r.Merges) != 1 || r.Timeline.HandoffRepairRounds != 1 || r.Timeline.TotalRepairRounds != 1) {
				t.Fatal("missing coupling events")
			}
		})
	}
}

func TestScalingExceedsSmallContext(t *testing.T) {
	dirs, _, _, err := materializeScalingWorkspace(t.TempDir(), 16)
	if err != nil {
		t.Fatal(err)
	}
	bytes := 0
	for id, dir := range dirs {
		if id == "core-idl" {
			continue
		}
		err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(path, ".go") {
				info, err := d.Info()
				if err != nil {
					return err
				}
				bytes += int(info.Size())
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("managed Go source: %d bytes", bytes)
	if bytes < 3*8000 {
		t.Fatal("expected source alone to exceed 8000 estimated tokens")
	}
}
