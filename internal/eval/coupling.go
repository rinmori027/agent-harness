package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
	"github.com/secacy/agent-harness/scenarios/multirepo"
)

type CouplingConfig struct {
	Backend                      execution.Executor
	Factory                      func() (agent.Model, error)
	Tasks, Arms                  []string
	Repeats, Budget, Concurrency int
	Online                       bool
	Evidence, OutDir             string
	Progress                     func(string)
}

type couplingCase struct {
	name     string
	revision *RevisionCase
}

type couplingResult struct {
	Task         string                         `json:"task"`
	Arm          string                         `json:"arm"`
	Repeat       int                            `json:"repeat"`
	Budget       int                            `json:"budget"`
	Online       bool                           `json:"online_merge"`
	Evidence     string                         `json:"evidence_mode,omitempty"`
	Verified     bool                           `json:"verified"`
	Injected     string                         `json:"injected_revision,omitempty"`
	Status       map[string]workflow.NodeStatus `json:"status"`
	Merges       []workflow.UnitsMergedPayload  `json:"merges,omitempty"`
	Speculation  *workflow.SpeculationStats     `json:"speculation,omitempty"`
	Invalidation *workflow.InvalidationStats    `json:"invalidation,omitempty"`
	Timeline     TimelineMetrics                `json:"timeline"`
	Usage        UsageSummary                   `json:"usage"`
	Cost         float64                        `json:"estimated_cost_usd"`
	Seconds      float64                        `json:"seconds"`
}

func couplingCases(tasks []string) ([]couplingCase, error) {
	cases := []couplingCase{{name: "early"}, {name: "thread"}}
	corpus, err := GenerateRevisionCorpus()
	if err != nil {
		return nil, err
	}
	// Include regression cases where function coverage credited the wrong branch.
	preferred := map[string]string{"string_literal_mutate": "RSDK-21_", "stmt_delete_guard": "RSDK-36_", "const_string_mutate": "RIDL-11_"}
	seen := map[string]bool{}
	for _, rc := range corpus {
		if seen[rc.Operator] || !strings.HasPrefix(rc.ID, preferred[rc.Operator]) {
			continue
		}
		seen[rc.Operator] = true
		cases = append(cases, couplingCase{name: "rev-" + rc.Operator, revision: &rc})
	}
	if slices.Contains(tasks, "all") {
		return cases, nil
	}
	var selected []couplingCase
	for _, task := range tasks {
		task = strings.TrimSpace(task)
		n := len(selected)
		for _, c := range cases {
			if c.name == task || task == "revisions" && c.revision != nil {
				selected = append(selected, c)
			}
		}
		if len(selected) == n {
			return nil, fmt.Errorf("unknown coupling task %q", task)
		}
	}
	return selected, nil
}

// RunCoupling records each completed trial independently. A review is an
// outcome, not an infrastructure error or an implicit verification.
func RunCoupling(ctx context.Context, cfg CouplingConfig) error {
	cases, err := couplingCases(cfg.Tasks)
	if err != nil {
		return err
	}
	if cfg.Backend == nil || cfg.Factory == nil || cfg.Repeats <= 0 || cfg.Budget <= 0 {
		return fmt.Errorf("backend, model factory, positive repeats and budget required")
	}
	for _, arm := range cfg.Arms {
		switch arm {
		case ArmRuntime, ArmRuntimeSingle, ArmRuntimeAdaptive, ArmRuntimeSpec, ArmRuntimeAdaptiveSpec, ArmRuntimeSpecGraded:
		default:
			return fmt.Errorf("unsupported coupling arm %q", arm)
		}
	}
	if err := os.MkdirAll(cfg.OutDir, 0755); err != nil {
		return err
	}
	for _, task := range cases {
		for repeat := 1; repeat <= cfg.Repeats; repeat++ {
			for _, arm := range cfg.Arms {
				if err := ctx.Err(); err != nil {
					return err
				}
				name := fmt.Sprintf("%s-%s-%d", task.name, arm, repeat)
				if cfg.Progress != nil {
					cfg.Progress(name)
				}
				raw, err := cfg.Factory()
				if err != nil {
					return err
				}
				trialCtx, cancel := context.WithTimeout(ctx, 15*time.Minute)
				result, err := runCouplingTrial(trialCtx, cfg, task, arm, repeat, func(string, int) (agent.Model, error) { return raw, nil })
				cancel()
				if err != nil {
					return fmt.Errorf("%s: %w", name, err)
				}
				data, err := json.MarshalIndent(result, "", "  ")
				if err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(cfg.OutDir, name+".json"), data, 0644); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func couplingFixture(root string, task couplingCase) ([]runtime.RepoSource, error) {
	if rc := task.revision; rc != nil {
		ws, err := multirepo.MaterializeBaseline(filepath.Join(root, "baseline"))
		if err != nil {
			return nil, err
		}
		return buildRevisionChangeSetSpec("", "", ws.Repos, rc.ExternalRepos, "", 1).Repos, nil
	}
	nodes := buildSimChainTopology(2, 1, 0)
	dirs, target, err := materializeSimChain(filepath.Join(root, "baseline"), nodes)
	if err != nil {
		return nil, err
	}
	guide := "Tag now takes the calling tenant. Submit(tenant, name string) must return tenant + colon + name for arbitrary inputs. Preserve tenant identity end to end. Do not hardcode a tenant."
	extra := map[string]string{"m2_0/submit.go": "package m2_0\nfunc Submit(tenant,name string) string {return Step(name)}\n"}
	if task.name == "early" {
		guide += " Both Step APIs now take (tenant, name string). Normalize tenant and name with strings.TrimSpace in the SDK before calling Tag."
		extra["m1_0/tenant.go"] = "package m1_0\nfunc normalizeTenant(s string)string{return s}\n"
		extra["m1_0/name.go"] = "package m1_0\nfunc normalizeName(s string)string{return s}\n"
		extra["m1_0/batch_test.go"] = `package m1_0
import ("testing";"time")
func TestBatch(t *testing.T){
 for _,s:=range []string{"west","east","staging"}{
  if normalizeName(s)!=s || normalizeTenant(s)!=s {t.Fatal("unexpected rewrite")}
 }
 time.Sleep(1500*time.Millisecond)
}
`
	}
	for path, src := range extra {
		if err := os.WriteFile(filepath.Join(root, "baseline", path), []byte(src), 0644); err != nil {
			return nil, err
		}
	}
	var repos []runtime.RepoSource
	for _, n := range nodes {
		r := runtime.RepoSource{ID: n.ID, Dir: dirs[n.ID], Kind: workflow.KindAgentManaged}
		if n.ID == "core" {
			r.Kind = workflow.KindExternal
			r.TargetDir = target
			r.MigrationGuide = guide
		}
		frozen := ""
		if n.ID == "m2_0" {
			frozen = `package m2_0
import "testing"
func TestSubmitTenant(t *testing.T){for _,x:=range []string{"north","south"}{if Submit(x,"z")!=x+":z"{t.Fatal("tenant lost")}}}
`
		}
		if n.ID == "m1_0" && task.name == "early" {
			frozen = `package m1_0
import "testing"
func TestNormalization(t *testing.T){if normalizeTenant(" t ")!="t" || normalizeName(" x ")!="x" || Step(" t "," x ")!="t:x"{t.Fatal("normalization missing")}}
`
			r.ProtectedPaths = []string{"batch_test.go"}
		}
		if frozen != "" {
			path := filepath.Join(root, n.ID+"_frozen_test.go")
			if err := os.WriteFile(path, []byte(frozen), 0644); err != nil {
				return nil, err
			}
			r.FrozenTests = map[string]string{"contract_frozen_test.go": path}
		}
		repos = append(repos, r)
	}
	return repos, nil
}

func runCouplingTrial(ctx context.Context, cfg CouplingConfig, task couplingCase, arm string, repeat int, factory func(string, int) (agent.Model, error)) (couplingResult, error) {
	r := couplingResult{Task: task.name, Arm: arm, Repeat: repeat, Budget: cfg.Budget, Online: cfg.Online, Status: map[string]workflow.NodeStatus{}}
	gran, ok := ArmGranularity(arm)
	if !ok {
		return r, fmt.Errorf("unsupported arm %q", arm)
	}
	root, err := os.MkdirTemp("", "coupling-*")
	if err != nil {
		return r, err
	}
	defer os.RemoveAll(root)
	repos, err := couplingFixture(root, task)
	if err != nil {
		return r, err
	}
	spec := runtime.ChangeSetSpec{ID: "coupling", StateDir: filepath.Join(root, "state"), Repos: repos, Granularity: gran, OnlineMerge: cfg.Online, Invalidation: ArmInvalidation(arm), Speculation: ArmSpeculation(arm), Concurrency: cfg.Concurrency, MaxTotalModelCalls: cfg.Budget, MaxRoundsPerNode: 4}
	if spec.Speculation == runtime.SpeculationInterfaceFirst {
		spec.InterfacePublication = runtime.PublicationStaged
	}
	if spec.Invalidation == runtime.InvalidationGraded {
		spec.EvidenceMode = cfg.Evidence
		r.Evidence = cfg.Evidence
	}
	var usage UsageCollector
	start := time.Now()
	coord, err := runtime.Open(ctx, spec, runtime.Options{Backend: cfg.Backend, ModelFactory: func(id string, a int) (agent.Model, error) {
		model, err := factory(id, a)
		if err != nil {
			return nil, err
		}
		return usage.Wrap(model), nil
	}})
	if err != nil {
		return r, err
	}
	defer coord.Close()
	st, err := coord.Run(ctx)
	if err != nil {
		return r, err
	}
	if rc := task.revision; rc != nil && workflow.AllReadyForRelease(st) {
		dst := filepath.Join(root, "revision")
		for _, repo := range repos {
			if repo.ID != rc.UpstreamRepo {
				continue
			}
			if err := copyEvalTree(repo.Dir, dst); err != nil {
				return r, err
			}
			if err := rc.Apply(dst); err != nil {
				return r, err
			}
			if err := coord.IngestUpstreamRevision(ctx, repo.ID, dst, rc.Description); err != nil {
				return r, err
			}
			r.Injected = rc.ID
			st, err = coord.Run(ctx)
			if err != nil {
				return r, err
			}
		}
	}
	r.Seconds = time.Since(start).Seconds()
	r.Usage = usage.Snapshot()
	r.Cost = EstimateCacheAdjustedCostUSD(r.Usage.InputTokens, r.Usage.OutputTokens, r.Usage.CacheHitTokens, r.Usage.CacheMissTokens)
	r.Verified = workflow.AllReadyForRelease(st)
	for id, n := range st.Nodes {
		r.Status[id] = n.Status
	}
	r.Speculation, r.Invalidation = st.Speculation, st.Invalidation
	events, err := workflow.ReadJournalSnapshot(spec.StateDir)
	if err != nil {
		return r, err
	}
	for _, ev := range events {
		if ev.Type != workflow.EventUnitsMerged {
			continue
		}
		var p workflow.UnitsMergedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return r, err
		}
		r.Merges = append(r.Merges, p)
	}
	r.Timeline = ComputeTimelineMetrics(events, st, coord.TimingStats())
	return r, nil
}
