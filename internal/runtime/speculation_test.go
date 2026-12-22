package runtime_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

const (
	helperTestV1 = `if got := Format("bob"); got != "[hi:bob]" {`
	helperTestV2 = `if got := Format("t", "bob"); got != "[t/hi:bob]" {`
	helperV1     = `func Format(name string) string { return "[" + core.Greet(name) + "]" }`
	// The published interface: final signature, stub behavior.
	helperStub = `func Format(tenant, name string) string { _ = core.DefaultPrefix; return "TODO" }`
	helperImpl = `func Format(tenant, name string) string { return "[" + core.Greet(tenant, name) + "]" }`
)

func speculationSpec(t *testing.T, id string) runtime.ChangeSetSpec {
	t.Helper()
	baseDirs, coreV2Dir, _ := buildThreeRepoFixture(t)
	return runtime.ChangeSetSpec{
		ID:                 id,
		StateDir:           filepath.Join(t.TempDir(), "state"),
		ReleaseVersion:     "v0.2.0",
		Concurrency:        2,
		Speculation:        runtime.SpeculationInterfaceFirst,
		MaxTotalModelCalls: 30,
		Repos: []runtime.RepoSource{
			{ID: "core-lib", Kind: workflow.KindExternal, Dir: baseDirs["core-lib"], TargetDir: coreV2Dir},
			{ID: "helper-lib", Kind: workflow.KindAgentManaged, Dir: baseDirs["helper-lib"]},
			{ID: "app-svc", Kind: workflow.KindAgentManaged, Dir: baseDirs["app-svc"]},
		},
	}
}

func reply(calls ...agent.ToolCall) (agent.Reply, error) {
	return agent.Reply{ToolCalls: calls, Finish: agent.FinishToolCalls}, nil
}

func toolResult(msgs []agent.Message, id string) string {
	for _, m := range msgs {
		if m.Role == agent.RoleTool && m.ToolCallID == id {
			return m.Content
		}
	}
	return ""
}

// appSpeculativeEdits adapts app-svc to helper's two-argument interface.
func appSpeculativeEdits() []agent.ToolCall {
	return []agent.ToolCall{
		replaceCall("a1", "app.go", `core.Greet(name) + "|" + helper.Format(name)`, `core.Greet("t", name) + "|" + helper.Format("t", name)`),
		replaceCall("a2", "app_test.go", `"hi:carol|[hi:carol]"`, `"t/hi:carol|[t/hi:carol]"`),
	}
}

type specHarness struct {
	mu           sync.Mutex
	appStarted   chan struct{}
	appAttempts  []int
	appPrompts   []string
	helperErrors []error
}

func (h *specHarness) fail(err error) (agent.Reply, error) {
	h.mu.Lock()
	h.helperErrors = append(h.helperErrors, err)
	h.mu.Unlock()
	return agent.Reply{}, err
}

func journalTypes(t *testing.T, stateDir string) []workflow.Event {
	t.Helper()
	evs, err := workflow.ReadJournalSnapshot(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	return evs
}

// TestRuntime_InterfaceFirstSpeculationConfirmed: helper-lib publishes a
// compiling interface with STUB behavior; app-svc starts against it while
// helper-lib is still running, is accepted by compile-level gates only
// (provisional), and is confirmed by the full suite against the final helper
// with zero additional model calls.
func TestRuntime_InterfaceFirstSpeculationConfirmed(t *testing.T) {
	ctx := context.Background()
	spec := speculationSpec(t, "cs-spec-hit")
	path := filepath.Join(t.TempDir(), "changespec.json")
	if err := changespec.SaveManifest(path, changespec.Manifest{Version: 1, ID: "confirmation", Approved: true, ModuleDir: verdictTestModule(t), Clauses: []changespec.Clause{
		{ID: "only-at-confirmation", Kind: changespec.KindExample, Boundary: "app API", Summary: "app handles tenant", Check: "check", Scope: []string{"app-svc"}},
	}}); err != nil {
		t.Fatal(err)
	}
	frozen := filepath.Join(t.TempDir(), "app_frozen_test.go")
	if err := os.WriteFile(frozen, []byte("package app\nimport \"testing\"\nfunc TestFinal(t *testing.T) { if Handle(\"carol\")==\"\" { t.Fatal() } }\n"), 0644); err != nil {
		t.Fatal(err)
	}
	spec.Repos[2].FrozenTests = map[string]string{"app_frozen_test.go": frozen}
	spec.Verification = &runtime.VerificationConfig{ChangeSpecPath: path, JudgeOnlyFrozenTests: true}
	profile := testBudgetProfile()
	h := &specHarness{appStarted: make(chan struct{})}
	var publishOut string

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend: execution.Local{}, SkipCacheWarm: true,
		ModelFactory: func(repoID string, attempt int) (agent.Model, error) {
			if repoID == "app-svc" {
				h.mu.Lock()
				h.appAttempts = append(h.appAttempts, attempt)
				h.mu.Unlock()
				close(h.appStarted)
				return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
					func(msgs []agent.Message) (agent.Reply, error) {
						h.mu.Lock()
						h.appPrompts = append(h.appPrompts, msgs[0].Content)
						h.mu.Unlock()
						return reply(appSpeculativeEdits()...)
					},
				}}, nil
			}
			return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
				func(msgs []agent.Message) (agent.Reply, error) {
					if !strings.Contains(msgs[0].Content, "INTERFACE-FIRST") || !strings.Contains(msgs[0].Content, `"app-svc"`) {
						return h.fail(fmt.Errorf("publisher prompt missing interface-first framing:\n%s", msgs[0].Content))
					}
					return reply(replaceCall("h1", "helper.go", helperV1, helperStub),
						replaceCall("h1t", "helper_test.go", helperTestV1, helperTestV2),
						agent.ToolCall{ID: "pub", Name: "publish_interface", Arguments: `{}`})
				},
				func(msgs []agent.Message) (agent.Reply, error) {
					publishOut = toolResult(msgs, "pub")
					select {
					case <-h.appStarted: // downstream overlaps with this session
					case <-time.After(2 * time.Minute):
						return h.fail(fmt.Errorf("app-svc never started speculatively"))
					}
					return reply(replaceCall("h2", "helper.go", helperStub, helperImpl))
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(h.helperErrors) > 0 {
		t.Fatalf("helper script errors: %v", h.helperErrors)
	}
	if !strings.Contains(publishOut, "Interface published for helper-lib") {
		t.Fatalf("publish_interface output: %q", publishOut)
	}
	for _, id := range []string{"helper-lib", "app-svc"} {
		if n := st.Nodes[id]; n.Status != workflow.StatusVerified {
			t.Fatalf("%s = %s (%s / %s)", id, n.Status, n.FailReason, n.ReviewFeedback)
		}
	}
	if len(h.appPrompts) != 1 || !strings.Contains(h.appPrompts[0], "SPECULATIVE START") {
		t.Fatalf("app-svc must run exactly one (speculative) agent session: %d prompts", len(h.appPrompts))
	}
	if st.ModelCalls["app-svc"] != 2 {
		t.Fatalf("confirmation must cost zero model calls; app-svc calls = %d", st.ModelCalls["app-svc"])
	}
	if want := (workflow.SpeculationStats{InterfacesPublished: 1, SpeculativeStarts: 1, Provisional: 1, Confirmed: 1}); *st.Speculation != want {
		t.Fatalf("speculation stats = %+v, want %+v", *st.Speculation, want)
	}

	// Journal: app-svc's speculative start pinned the interface and happened
	// BEFORE helper-lib was verified; its provisional result was confirmed by a
	// reverify-only attempt on the final helper artifact.
	var ifaceArt string
	var specStartSeq, helperVerifiedSeq uint64
	var confirmPins map[string]string
	for _, ev := range journalTypes(t, spec.StateDir) {
		switch ev.Type {
		case workflow.EventInterfacePublished:
			var p workflow.InterfacePublishedPayload
			_ = ev.DecodePayload(&p)
			ifaceArt = p.ArtifactID
		case workflow.EventNodeStarted:
			var p workflow.NodeStartedPayload
			_ = ev.DecodePayload(&p)
			if p.RepoID == "app-svc" && p.Speculative {
				specStartSeq = ev.Seq
				if p.PinnedUpstreams["helper-lib"] != ifaceArt {
					t.Fatalf("speculative start pinned %q, interface is %q", p.PinnedUpstreams["helper-lib"], ifaceArt)
				}
			}
			if p.RepoID == "app-svc" && p.ReverifyOnly {
				confirmPins = p.PinnedUpstreams
			}
		case workflow.EventNodeVerified:
			var p workflow.NodeVerifiedPayload
			_ = ev.DecodePayload(&p)
			if p.RepoID == "helper-lib" && helperVerifiedSeq == 0 {
				helperVerifiedSeq = ev.Seq
			}
		}
	}
	if specStartSeq == 0 || helperVerifiedSeq == 0 || specStartSeq > helperVerifiedSeq {
		t.Fatalf("app-svc speculative start (seq %d) must precede helper-lib verification (seq %d)", specStartSeq, helperVerifiedSeq)
	}
	if confirmPins["helper-lib"] != st.Nodes["helper-lib"].ActiveArtifactID {
		t.Fatalf("confirmation must pin the final helper artifact: %v", confirmPins)
	}
	if got := st.Nodes["app-svc"].VerifiedFixedExamples; !slices.Equal(got, []string{"TestFinal", "spec:only-at-confirmation"}) {
		t.Fatalf("missing confirmation judgments: %v", got)
	}
	if !workflow.AllReadyForRelease(st) {
		t.Fatal("confirmed ChangeSet must be releasable")
	}
}

// TestRuntime_InterfaceFirstSpeculationMissRepairsWithInterfaceDiff: helper-lib
// changes its exported API AFTER publishing. app-svc's provisional result is
// settled as a miss; the confirmation fails to compile and the repair session
// is told exactly which helper symbol changed since the interface it used.
func TestRuntime_InterfaceFirstSpeculationMissRepairsWithInterfaceDiff(t *testing.T) {
	ctx := context.Background()
	spec := speculationSpec(t, "cs-spec-miss")
	profile := testBudgetProfile()
	h := &specHarness{appStarted: make(chan struct{})}
	var startOnce sync.Once
	const helperFinal = `func Format(tenant, name string, upper bool) string { return "[" + core.Greet(tenant, name) + "]" }`

	coord, err := runtime.Open(ctx, spec, runtime.Options{
		Backend: execution.Local{}, SkipCacheWarm: true,
		ModelFactory: func(repoID string, attempt int) (agent.Model, error) {
			if repoID == "app-svc" {
				h.mu.Lock()
				h.appAttempts = append(h.appAttempts, attempt)
				n := len(h.appAttempts)
				h.mu.Unlock()
				startOnce.Do(func() { close(h.appStarted) })
				if n == 1 {
					return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
						func([]agent.Message) (agent.Reply, error) { return reply(appSpeculativeEdits()...) },
					}}, nil
				}
				return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
					func(msgs []agent.Message) (agent.Reply, error) {
						h.mu.Lock()
						h.appPrompts = append(h.appPrompts, msgs[1].Content)
						h.mu.Unlock()
						return reply(replaceCall("r1", "app.go", `helper.Format("t", name)`, `helper.Format("t", name, false)`))
					},
				}}, nil
			}
			return &scriptedModel{profile: profile, steps: []func([]agent.Message) (agent.Reply, error){
				func([]agent.Message) (agent.Reply, error) {
					return reply(replaceCall("h1", "helper.go", helperV1, helperStub),
						replaceCall("h1t", "helper_test.go", helperTestV1, helperTestV2),
						agent.ToolCall{ID: "pub", Name: "publish_interface", Arguments: `{}`})
				},
				func([]agent.Message) (agent.Reply, error) {
					select {
					case <-h.appStarted:
					case <-time.After(2 * time.Minute):
						return h.fail(fmt.Errorf("app-svc never started speculatively"))
					}
					return reply(replaceCall("h2", "helper.go", helperStub, helperFinal),
						replaceCall("h3", "helper_test.go", helperTestV2, `if got := Format("t", "bob", false); got != "[t/hi:bob]" {`))
				},
			}}, nil
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = coord.Close() }()

	st, err := coord.Run(ctx)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(h.helperErrors) > 0 {
		t.Fatalf("helper script errors: %v", h.helperErrors)
	}
	for _, id := range []string{"helper-lib", "app-svc"} {
		if n := st.Nodes[id]; n.Status != workflow.StatusVerified {
			t.Fatalf("%s = %s (%s / %s)", id, n.Status, n.FailReason, n.ReviewFeedback)
		}
	}
	if st.Speculation == nil || st.Speculation.Mismatched != 1 || st.Speculation.Confirmed != 0 {
		t.Fatalf("speculation stats = %+v, want one mismatch", st.Speculation)
	}
	// attempt 1 speculative, attempt 2 failed confirmation, attempt 3 repair.
	if len(h.appAttempts) != 2 || h.appAttempts[1] != 3 || st.Nodes["app-svc"].Attempt != 3 {
		t.Fatalf("app-svc agent attempts = %v, final attempt = %d", h.appAttempts, st.Nodes["app-svc"].Attempt)
	}
	if len(h.appPrompts) != 1 || !strings.Contains(h.appPrompts[0], "helper-lib changed its exported API after you speculatively built") ||
		!strings.Contains(h.appPrompts[0], "Changes since the interface you built on") {
		t.Fatalf("repair prompt must carry the interface diff:\n%v", h.appPrompts)
	}
	if len(st.Nodes["app-svc"].SpecMisses) != 0 {
		t.Fatal("verification must clear SpecMisses")
	}
}

func TestStagedInterfacePublication(t *testing.T) {
	ctx := context.Background()
	spec := speculationSpec(t, "staged")
	spec.InterfacePublication = runtime.PublicationStaged
	spec.Invalidation = runtime.InvalidationGraded
	spec.EvidenceMode = runtime.EvidenceStatement
	const stub = `func Format(tenant, name string) string { return core.DefaultPrefix }`
	var coord *runtime.Coordinator
	started := make(chan struct{})
	c, err := runtime.Open(ctx, spec, runtime.Options{Backend: execution.Local{}, ModelFactory: func(id string, attempt int) (agent.Model, error) {
		if id == "app-svc" {
			if attempt == 1 {
				close(started)
			}
			return &scriptedModel{profile: testBudgetProfile(), steps: []func([]agent.Message) (agent.Reply, error){
				func([]agent.Message) (agent.Reply, error) {
					deadline := time.Now().Add(time.Minute)
					for coord.State().Nodes["helper-lib"].Status != workflow.StatusVerified {
						if time.Now().After(deadline) {
							return agent.Reply{}, fmt.Errorf("publisher did not finish")
						}
						time.Sleep(10 * time.Millisecond)
					}
					return reply(appSpeculativeEdits()...)
				},
			}}, nil
		}
		return &scriptedModel{profile: testBudgetProfile(), steps: []func([]agent.Message) (agent.Reply, error){
			func([]agent.Message) (agent.Reply, error) {
				return reply(replaceCall("stub", "helper.go", helperV1, stub), replaceCall("test", "helper_test.go", helperTestV1, helperTestV2))
			},
			func([]agent.Message) (agent.Reply, error) {
				return agent.Reply{Content: "API ready", Finish: agent.FinishStop}, nil
			},
			func(msgs []agent.Message) (agent.Reply, error) {
				select {
				case <-started:
				case <-time.After(time.Minute):
					return agent.Reply{}, fmt.Errorf("downstream did not start")
				}
				return reply(replaceCall("impl", "helper.go", stub, helperImpl))
			},
		}}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	coord = c
	st, err := c.Run(ctx)
	if err != nil || !workflow.AllReadyForRelease(st) || st.Speculation == nil || st.Speculation.Confirmed != 1 || st.Invalidation == nil || st.Invalidation.EvidenceCovered != 1 {
		t.Fatalf("%v %+v %+v %+v", err, st.Speculation, st.Invalidation, st.Nodes["app-svc"])
	}
}
