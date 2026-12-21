package runtime_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

func TestComputeRolloutOrder_TopoSortAndCycleDetection(t *testing.T) {
	// Edge 1: A before B; Edge 2: C before A => MUST sort as [C, A, B] (NOT naive [A, B, C]!).
	order, err := runtime.ComputeRolloutOrder([][2]string{
		{"svc-a", "svc-b"},
		{"svc-c", "svc-a"},
	})
	if err != nil {
		t.Fatalf("ComputeRolloutOrder: %v", err)
	}
	if !slices.Equal(order, []string{"svc-c", "svc-a", "svc-b"}) {
		t.Fatalf("got rollout order %v, want [svc-c svc-a svc-b]", order)
	}

	// Conflicting cycle: A before B AND B before A => MUST fail closed!
	if _, err := runtime.ComputeRolloutOrder([][2]string{
		{"svc-a", "svc-b"},
		{"svc-b", "svc-a"},
	}); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle error for conflicting rollout edges, got %v", err)
	}
}

func TestCheckFairShare_ReservesDownstreamFloorAndRespectsTotalBudget(t *testing.T) {
	st := workflow.State{
		TopoOrder: []string{"idl", "sdk", "billing", "order"},
		Nodes: map[string]*workflow.NodeState{
			"idl":     {RepoID: "idl", Kind: workflow.KindExternal, Status: workflow.StatusVerified},
			"sdk":     {RepoID: "sdk", Kind: workflow.KindAgentManaged, Status: workflow.StatusRunning},
			"billing": {RepoID: "billing", Kind: workflow.KindAgentManaged, Status: workflow.StatusPending},
			"order":   {RepoID: "order", Kind: workflow.KindAgentManaged, Status: workflow.StatusPending},
		},
		ModelCalls: map[string]int{},
	}
	// drain admits calls for repo (as the coordinator would journal them) until
	// the policy denies one or max is reached.
	drain := func(repo string, maxCalls int) int {
		n := 0
		for ; n < maxCalls; n++ {
			err := runtime.CheckFairShare(st, repo, 36, 10)
			if errors.Is(err, agent.ErrModelBudget) {
				break
			}
			if err != nil {
				t.Fatalf("unexpected %s err: %v", repo, err)
			}
			st.ModelCalls[repo]++
		}
		return n
	}

	if got := drain("sdk", 10); got != 10 {
		t.Fatalf("sdk should get 10 calls, got %d", got)
	}
	st.Nodes["sdk"].Status = workflow.StatusVerified
	st.Nodes["billing"].Status = workflow.StatusRunning

	// billing tries to drain the pool while order is still pending:
	// total remaining = 26, order floor = 10 -> billing MUST stop at 16 calls.
	if got := drain("billing", 25); got != 16 {
		t.Fatalf("expected billing capped at 16 calls (reserving 10 for order), got %d", got)
	}
	st.Nodes["billing"].Status = workflow.StatusVerified
	st.Nodes["order"].Status = workflow.StatusRunning

	if got := drain("order", 15); got != 10 {
		t.Fatalf("expected order to receive its 10 reserved calls, got %d", got)
	}
	if st.TotalModelCalls() != 36 {
		t.Fatalf("expected exact total cap 36, got %d", st.TotalModelCalls())
	}
	if err := runtime.CheckFairShare(st, "order", 36, 10); !errors.Is(err, agent.ErrModelBudget) {
		t.Fatalf("exhausted pool must deny, got %v", err)
	}
	if err := runtime.CheckFairShare(st, "order", 0, 10); err != nil {
		t.Fatalf("zero total budget disables the cap, got %v", err)
	}
}

func TestRuntime_GoModOnlyBumpAndSubdirGitTagResolution(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	// Create a monorepo-style subdirectory module at mono/sdk tagged as "sdk/v1.4.2"!
	monoDir := filepath.Join(root, "mono")
	sdkDir := filepath.Join(monoDir, "sdk")
	if err := os.MkdirAll(sdkDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(sdkDir, "go.mod"), []byte("module example.com/mono/sdk\n\ngo 1.25.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sdkDir, "sdk.go"), []byte("package sdk\n\nfunc Ping() string { return \"pong\" }\n"), 0o644)
	initGit(t, monoDir)
	runGit(t, monoDir, "tag", "sdk/v1.4.2")

	// sdk v2 is source-compatible (no change needed in mid-lib's .go files, only mid-lib's go.mod gets bumped!).
	sdkV2 := filepath.Join(root, "sdk-v2")
	_ = os.MkdirAll(sdkV2, 0o755)
	_ = os.WriteFile(filepath.Join(sdkV2, "go.mod"), []byte("module example.com/mono/sdk\n\ngo 1.25.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sdkV2, "sdk.go"), []byte("package sdk\n\n// comment change\nfunc Ping() string { return \"pong\" }\n"), 0o644)

	midDir := filepath.Join(root, "mid-lib")
	_ = os.MkdirAll(midDir, 0o755)
	_ = os.WriteFile(filepath.Join(midDir, "go.mod"), []byte("module example.com/mid-lib\n\ngo 1.25.0\n\nrequire example.com/mono/sdk v1.4.2\n"), 0o644)
	_ = os.WriteFile(filepath.Join(midDir, "mid.go"), []byte("package mid\n\nimport \"example.com/mono/sdk\"\n\nfunc Call() string { return sdk.Ping() }\n"), 0o644)
	_ = os.WriteFile(filepath.Join(midDir, "mid_test.go"), []byte("package mid\n\nimport \"testing\"\n\nfunc TestCall(t *testing.T) { if Call() != \"pong\" { t.Fatal() } }\n"), 0o644)
	initGit(t, midDir)
	runGit(t, midDir, "tag", "v1.0.0")

	leafDir := filepath.Join(root, "leaf-svc")
	_ = os.MkdirAll(leafDir, 0o755)
	_ = os.WriteFile(filepath.Join(leafDir, "go.mod"), []byte("module example.com/leaf-svc\n\ngo 1.25.0\n\nrequire example.com/mid-lib v1.0.0\n"), 0o644)
	_ = os.WriteFile(filepath.Join(leafDir, "leaf.go"), []byte("package leaf\n\nimport \"example.com/mid-lib\"\n\nfunc Run() string { return mid.Call() }\n"), 0o644)
	_ = os.WriteFile(filepath.Join(leafDir, "leaf_test.go"), []byte("package leaf\n\nimport \"testing\"\n\nfunc TestRun(t *testing.T) { if Run() != \"pong\" { t.Fatal() } }\n"), 0o644)
	initGit(t, leafDir)

	// Case 1: mid-lib has ZERO .go source changes, ONLY its go.mod is bumped (sdk v1.4.2 -> v1.5.0).
	// Attempting to keep mid-lib at v1.0.0 MUST be rejected because go.mod changed!
	specSameMid := runtime.ChangeSetSpec{
		ID:       "cs-gomod-only",
		StateDir: filepath.Join(root, "state-1"),
		Repos: []runtime.RepoSource{
			{ID: "sdk", Kind: workflow.KindExternal, Dir: sdkDir, TargetDir: sdkV2, TargetVersion: "v1.5.0"},
			{ID: "mid-lib", Kind: workflow.KindAgentManaged, Dir: midDir, TargetVersion: "v1.0.0"},
			{ID: "leaf-svc", Kind: workflow.KindAgentManaged, Dir: leafDir, TargetVersion: "v1.1.0"},
		},
	}
	coord1, err := runtime.Open(ctx, specSameMid, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{profile: testBudgetProfile()}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord1.Run(ctx); err != nil {
		t.Fatalf("Run 1: %v", err)
	}
	if relErr := coord1.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); relErr == nil || !strings.Contains(relErr.Error(), "must strictly bump") {
		t.Fatalf("expected go.mod-only bumped mid-lib at v1.0.0 to be rejected, got: %v", relErr)
	}
	_ = coord1.Close()

	// Case 2: Bumping mid-lib to v1.0.1 succeeds under StrictBaselineTags=true, proving
	// subdirectory tag "sdk/v1.4.2" resolved cleanly as git_tag!
	specValid := specSameMid
	specValid.ID = "cs-subdir-tag-ok"
	specValid.StateDir = filepath.Join(root, "state-2")
	specValid.Repos = []runtime.RepoSource{
		{ID: "sdk", Kind: workflow.KindExternal, Dir: sdkDir, TargetDir: sdkV2, TargetVersion: "v1.5.0"},
		{ID: "mid-lib", Kind: workflow.KindAgentManaged, Dir: midDir, TargetVersion: "v1.0.1"},
		{ID: "leaf-svc", Kind: workflow.KindAgentManaged, Dir: leafDir, TargetVersion: "v1.1.0"},
	}
	coord2, err := runtime.Open(ctx, specValid, runtime.Options{
		Backend:       execution.Local{},
		SkipCacheWarm: true,
		ModelFactory: func(_ string, _ int) (agent.Model, error) {
			return &scriptedModel{profile: testBudgetProfile()}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = coord2.Close() }()
	if _, err := coord2.Run(ctx); err != nil {
		t.Fatalf("Run 2: %v", err)
	}
	if relErr := coord2.VerifyPredictiveRelease(ctx, runtime.ReleaseOptions{StrictBaselineTags: true}); relErr != nil {
		t.Fatalf("expected StrictBaselineTags to resolve subdir tag sdk/v1.4.2 cleanly, got: %v", relErr)
	}
	if got := coord2.State().Release.BaselineResolution["mid-lib"]; got != "git_tag" {
		t.Fatalf("expected BaselineResolution[mid-lib]=git_tag, got %+v", coord2.State().Release.BaselineResolution)
	}
}

func TestCheckFairShare_UnitSharesPooledFloors(t *testing.T) {
	st := workflow.State{
		TopoOrder: []string{"idl", "sdk", "billing", "order"},
		Nodes: map[string]*workflow.NodeState{
			"idl":     {RepoID: "idl", Kind: workflow.KindExternal, Status: workflow.StatusVerified},
			"sdk":     {RepoID: "sdk", Kind: workflow.KindAgentManaged, Status: workflow.StatusRunning, Unit: "u"},
			"billing": {RepoID: "billing", Kind: workflow.KindAgentManaged, Status: workflow.StatusRunning, Unit: "u"},
			"order":   {RepoID: "order", Kind: workflow.KindAgentManaged, Status: workflow.StatusPending},
		},
		ModelCalls: map[string]int{},
	}
	// The unit (2 repos) spends from one pool charged to its lead; order keeps its floor.
	n := 0
	for ; n < 40; n++ {
		if err := runtime.CheckFairShare(st, "sdk", 36, 10); err != nil {
			if !errors.Is(err, agent.ErrModelBudget) {
				t.Fatal(err)
			}
			break
		}
		st.ModelCalls["sdk"]++
	}
	if n != 26 {
		t.Fatalf("unit of 2 should get 36-10=26 calls while order is pending, got %d", n)
	}
}
