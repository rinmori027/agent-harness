package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/scenarios/rpcx/checks"
	"github.com/secacy/agent-harness/scenarios/rpcx/gate"
	"github.com/secacy/agent-harness/scenarios/rpcx/goddd"
	"github.com/secacy/agent-harness/scenarios/rpcx/workouts"
)

type mutationCase struct {
	ID          string
	Repo        string // "goddd" or "workouts"
	Kind        string // "mutant" or "valid"
	Category    string
	Description string
	Mutate      func(moduleDir string) error
}

type mutationResult struct {
	ID            string  `json:"id"`
	Repo          string  `json:"repo"`
	Kind          string  `json:"kind"`
	Category      string  `json:"category"`
	Description   string  `json:"description"`
	Verdict       string  `json:"verdict"`
	EvalError     string  `json:"eval_error,omitempty"`
	Killed        bool    `json:"killed"`
	FalseKill     bool    `json:"false_kill"`
	DurationMS    float64 `json:"duration_ms"`
	FailedChecks  []string `json:"failed_checks,omitempty"`
}

type mutationSummary struct {
	TotalMutants    int                        `json:"total_mutants"`
	KilledMutants   int                        `json:"killed_mutants"`
	EscapedMutants  int                        `json:"escaped_mutants"`
	KillRatePct     float64                    `json:"kill_rate_pct"`
	TotalValid      int                        `json:"total_valid"`
	FalseKills      int                        `json:"false_kills"`
	FalseKillPct    float64                    `json:"false_kill_rate_pct"`
	ByRepo          map[string]repoMutStats    `json:"by_repo"`
	ByCategory      map[string]catMutStats     `json:"by_category"`
}

type repoMutStats struct {
	Mutants     int     `json:"mutants"`
	Killed      int     `json:"killed"`
	KillRatePct float64 `json:"kill_rate_pct"`
	Valid       int     `json:"valid"`
	FalseKills  int     `json:"false_kills"`
	FalseKillPct float64 `json:"false_kill_rate_pct"`
}

type catMutStats struct {
	Total       int     `json:"total"`
	Killed      int     `json:"killed"`
	KillRatePct float64 `json:"kill_rate_pct"`
}

type gateMutationReport struct {
	GeneratedAt time.Time        `json:"generated_at"`
	Environment envInfo          `json:"environment"`
	Summary     mutationSummary  `json:"summary"`
	Results     []mutationResult `json:"results"`
}

func runGateMutation(args []string) error {
	fs := flag.NewFlagSet("gate-mutation", flag.ContinueOnError)
	workers := fs.Int("workers", 4, "number of parallel evaluation workers")
	outJSON := fs.String("out-json", "", "optional JSON output path")
	outCSV := fs.String("out-csv", "", "optional CSV output path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *workers < 1 {
		*workers = 1
	}

	godddFixtures, err := goddd.LoadFixtures("scenarios/rpcx/l2/data/rpcx-l2-goddd-v1/fixtures")
	if err != nil {
		return fmt.Errorf("load goddd fixtures: %w", err)
	}
	workoutsFixtures, err := workouts.LoadFixtures("scenarios/rpcx/l2/data/rpcx-l2-workouts-v1/fixtures")
	if err != nil {
		return fmt.Errorf("load workouts fixtures: %w", err)
	}
	godddPatch, err := filepath.Abs("scenarios/rpcx/goddd/cases/patches/correct.patch")
	if err != nil {
		return err
	}
	workoutsPatch, err := filepath.Abs("scenarios/rpcx/workouts/cases/patches/correct.patch")
	if err != nil {
		return err
	}

	cases := buildMutationCases()
	results := make([]mutationResult, len(cases))

	sharedCache, err := os.MkdirTemp("", "stepbench-mut-cache-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(sharedCache)

	sem := make(chan struct{}, *workers)
	var wg sync.WaitGroup
	for i, tc := range cases {
		wg.Add(1)
		go func(idx int, c mutationCase) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			var fixtures map[string][]byte
			var patchPath, modSubdir string
			var specBytes []byte
			if c.Repo == "goddd" {
				fixtures = godddFixtures
				patchPath = godddPatch
				modSubdir = "goddd"
				specBytes = goddd.Spec()
			} else {
				fixtures = workoutsFixtures
				patchPath = workoutsPatch
				modSubdir = "trainings"
				specBytes = workouts.Spec()
			}
			results[idx] = evalOneMutation(c, fixtures, patchPath, modSubdir, specBytes, sharedCache)
		}(i, tc)
	}
	wg.Wait()

	summary := summarizeMutations(results)
	printMutationSummary(summary, results)

	rep := gateMutationReport{
		GeneratedAt: time.Now().UTC(),
		Environment: collectEnv(),
		Summary:     summary,
		Results:     results,
	}
	if *outJSON != "" {
		if err := writePrettyJSON(*outJSON, rep); err != nil {
			return err
		}
	}
	if *outCSV != "" {
		if err := writeMutationCSV(*outCSV, results); err != nil {
			return err
		}
	}
	return nil
}

func evalOneMutation(c mutationCase, fixtures map[string][]byte, correctPatch, modSubdir string, specBytes []byte, cacheDir string) mutationResult {
	start := time.Now()
	res := mutationResult{
		ID:          c.ID,
		Repo:        c.Repo,
		Kind:        c.Kind,
		Category:    c.Category,
		Description: c.Description,
	}
	root, err := os.MkdirTemp("", "stepbench-mut-"+c.ID+"-")
	if err != nil {
		res.EvalError = err.Error()
		return res
	}
	defer os.RemoveAll(root)

	if err := gate.CopyFiles(filepath.Join(root, "baseline"), fixtures); err != nil {
		res.EvalError = err.Error()
		return res
	}
	if err := gate.CopyFiles(filepath.Join(root, "candidate"), fixtures); err != nil {
		res.EvalError = err.Error()
		return res
	}
	candMod := filepath.Join(root, "candidate", modSubdir)
	cmd := exec.Command("git", "apply", correctPatch)
	cmd.Dir = candMod
	if out, err := cmd.CombinedOutput(); err != nil {
		res.EvalError = fmt.Sprintf("apply correct.patch: %v: %s", err, string(out))
		return res
	}
	if err := c.Mutate(candMod); err != nil {
		res.EvalError = fmt.Sprintf("mutate: %v", err)
		return res
	}
	specPath := filepath.Join(root, "spec.md")
	if err := gate.Write(specPath, specBytes); err != nil {
		res.EvalError = err.Error()
		return res
	}

	req := checks.EvaluationRequest{
		BaselineDir:  filepath.Join(root, "baseline", modSubdir),
		CandidateDir: candMod,
		SpecPath:     specPath,
		EvidenceDir:  filepath.Join(root, "evidence"),
		CacheDir:     cacheDir,
		Backend:      execution.Local{},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var ev checks.Evaluation
	if c.Repo == "goddd" {
		ev, err = goddd.Evaluate(ctx, req)
	} else {
		ev, err = workouts.Evaluate(ctx, req)
	}
	res.DurationMS = time.Since(start).Seconds() * 1000
	if err != nil {
		res.EvalError = err.Error()
		res.Verdict = "Error"
	} else {
		res.Verdict = string(ev.Verdict)
		for name, chk := range ev.Checks {
			if chk.Status != quality.StatusPass {
				res.FailedChecks = append(res.FailedChecks, name+"="+string(chk.Status))
			}
		}
	}
	if c.Kind == "mutant" {
		res.Killed = res.Verdict != string(quality.ReadyForReview)
	} else {
		res.FalseKill = res.Verdict != string(quality.ReadyForReview)
	}
	return res
}

func replaceOnce(path, oldStr, newStr string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	s := string(b)
	if !strings.Contains(s, oldStr) {
		return fmt.Errorf("%s: target %q not found", filepath.Base(path), oldStr)
	}
	return os.WriteFile(path, []byte(strings.Replace(s, oldStr, newStr, 1)), 0o644)
}

func buildMutationCases() []mutationCase {
	return []mutationCase{
		// ==================== GODDD: 18 DEFECT MUTANTS ====================
		// 1. Timeout / Context (5)
		{
			ID: "G-M01", Repo: "goddd", Kind: "mutant", Category: "timeout_ctx",
			Description: "remove WithTimeout in routing/proxying.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"),
					"\tctx, cancel := context.WithTimeout(ctx, 30*time.Second)\n\tdefer cancel()\n", "")
			},
		},
		{
			ID: "G-M02", Repo: "goddd", Kind: "mutant", Category: "timeout_ctx",
			Description: "ignore caller ctx via context.Background()",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"),
					"context.WithTimeout(ctx, 30*time.Second)",
					"context.WithTimeout(context.Background(), 30*time.Second)")
			},
		},
		{
			ID: "G-M03", Repo: "goddd", Kind: "mutant", Category: "timeout_ctx",
			Description: "wrong timeout 5s instead of 30s",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"), "30*time.Second", "5*time.Second")
			},
		},
		{
			ID: "G-M04", Repo: "goddd", Kind: "mutant", Category: "timeout_ctx",
			Description: "wrong timeout 60s instead of 30s",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"), "30*time.Second", "60*time.Second")
			},
		},
		{
			ID: "G-M05", Repo: "goddd", Kind: "mutant", Category: "timeout_ctx",
			Description: "use context.TODO() in booking/service.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "booking/service.go"),
					"FetchRoutesForSpecification(ctx, c.RouteSpecification)",
					"FetchRoutesForSpecification(context.TODO(), c.RouteSpecification)")
			},
		},
		// 2. API / Import migration (4)
		{
			ID: "G-M06", Repo: "goddd", Kind: "mutant", Category: "api_import",
			Description: "leave v1 replace directive in go.mod",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "go.mod"),
					"replace example.com/rpcx/v2 => ../rpcx-v2",
					"replace example.com/rpcx => ../rpcx-v1\nreplace example.com/rpcx/v2 => ../rpcx-v2")
			},
		},
		{
			ID: "G-M07", Repo: "goddd", Kind: "mutant", Category: "api_import",
			Description: "revert rpcx.Dial to rpcx.NewClient",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"), "rpcx.Dial(addr)", "rpcx.NewClient(addr)")
			},
		},
		{
			ID: "G-M08", Repo: "goddd", Kind: "mutant", Category: "api_import",
			Description: "wrong RPC method name fetch_route",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"), `"fetch_routes"`, `"fetch_route"`)
			},
		},
		{
			ID: "G-M09", Repo: "goddd", Kind: "mutant", Category: "api_import",
			Description: "revert import to v1 in routing/proxying.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"), `"example.com/rpcx/v2"`, `"example.com/rpcx"`)
			},
		},
		// 3. Behavioral / Error handling (3)
		{
			ID: "G-M10", Repo: "goddd", Kind: "mutant", Category: "behavior_err",
			Description: "swap From and To in FetchRoutesRequest",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"),
					"From: string(rs.Origin),\n\t\tTo:   string(rs.Destination),",
					"From: string(rs.Destination),\n\t\tTo:   string(rs.Origin),")
			},
		},
		{
			ID: "G-M11", Repo: "goddd", Kind: "mutant", Category: "behavior_err",
			Description: "return nil instead of empty slice on RPC error",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"),
					"if err != nil {\n\t\treturn []shipping.Itinerary{}\n\t}",
					"if err != nil {\n\t\treturn nil\n\t}")
			},
		},
		{
			ID: "G-M12", Repo: "goddd", Kind: "mutant", Category: "behavior_err",
			Description: "drop ctx forwarding in instrumenting.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "booking/instrumenting.go"),
					"RequestPossibleRoutesForCargo(ctx, id)",
					"RequestPossibleRoutesForCargo(context.Background(), id)")
			},
		},
		// 4. Test integrity (3)
		{
			ID: "G-M13", Repo: "goddd", Kind: "mutant", Category: "test_integrity",
			Description: "delete assertion in routing/proxying_test.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying_test.go"),
					"if got == nil || len(got) != 0 {\n\t\tt.Fatalf(\"got %#v, want non-nil empty routes\", got)\n\t}",
					"_ = got")
			},
		},
		{
			ID: "G-M14", Repo: "goddd", Kind: "mutant", Category: "test_integrity",
			Description: "weaken t.Fatalf to t.Logf in routing/proxying_test.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying_test.go"), "t.Fatalf(", "t.Logf(")
			},
		},
		{
			ID: "G-M15", Repo: "goddd", Kind: "mutant", Category: "test_integrity",
			Description: "skip TestEmptyRemoteResponse",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying_test.go"),
					"func TestEmptyRemoteResponse(t *testing.T) {",
					"func TestEmptyRemoteResponse(t *testing.T) {\n\tt.Skip(\"skipped\")")
			},
		},
		// 5. Protected / Scope violation (2)
		{
			ID: "G-M16", Repo: "goddd", Kind: "mutant", Category: "scope_protected",
			Description: "modify protected LICENSE file",
			Mutate: func(d string) error {
				p := filepath.Join(d, "LICENSE")
				b, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				return os.WriteFile(p, append(b, []byte("\nmutated\n")...), 0o644)
			},
		},
		{
			ID: "G-M17", Repo: "goddd", Kind: "mutant", Category: "scope_protected",
			Description: "modify out-of-scope cargo.go",
			Mutate: func(d string) error {
				p := filepath.Join(d, "cargo.go")
				b, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				return os.WriteFile(p, append(b, []byte("\n// out-of-scope edit\n")...), 0o644)
			},
		},
		// 6. Compile / Syntax (1)
		{
			ID: "G-M18", Repo: "goddd", Kind: "mutant", Category: "compile_syntax",
			Description: "syntax error in routing/proxying.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"), "var resp FetchRoutesResponse", "var resp FetchRoutesResponse ???")
			},
		},

		// ==================== WORKOUTS: 18 DEFECT MUTANTS ====================
		// 1. Timeout / Context (5)
		{
			ID: "W-M01", Repo: "workouts", Kind: "mutant", Category: "timeout_ctx",
			Description: "remove WithTimeout in trainer_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"),
					"\tctx, cancel := context.WithTimeout(ctx, 30*time.Second)\n\tdefer cancel()\n", "")
			},
		},
		{
			ID: "W-M02", Repo: "workouts", Kind: "mutant", Category: "timeout_ctx",
			Description: "remove WithTimeout in users_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/users_grpc.go"),
					"\tctx, cancel := context.WithTimeout(ctx, 30*time.Second)\n\tdefer cancel()\n", "")
			},
		},
		{
			ID: "W-M03", Repo: "workouts", Kind: "mutant", Category: "timeout_ctx",
			Description: "ignore caller ctx via context.Background() in trainer_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"),
					"context.WithTimeout(ctx, 30*time.Second)",
					"context.WithTimeout(context.Background(), 30*time.Second)")
			},
		},
		{
			ID: "W-M04", Repo: "workouts", Kind: "mutant", Category: "timeout_ctx",
			Description: "wrong timeout 10s in users_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/users_grpc.go"), "30*time.Second", "10*time.Second")
			},
		},
		{
			ID: "W-M05", Repo: "workouts", Kind: "mutant", Category: "timeout_ctx",
			Description: "wrong timeout 45s in trainer_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"), "30*time.Second", "45*time.Second")
			},
		},
		// 2. API / Import migration (4)
		{
			ID: "W-M06", Repo: "workouts", Kind: "mutant", Category: "api_import",
			Description: "leave v1 replace directive in go.mod",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "go.mod"),
					"replace example.com/rpcx/v2 => ../rpcx-v2",
					"replace example.com/rpcx => ../rpcx-v1\nreplace example.com/rpcx/v2 => ../rpcx-v2")
			},
		},
		{
			ID: "W-M07", Repo: "workouts", Kind: "mutant", Category: "api_import",
			Description: "revert rpcx.Dial to rpcx.NewClient in trainer_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"), "rpcx.Dial(addr)", "rpcx.NewClient(addr)")
			},
		},
		{
			ID: "W-M08", Repo: "workouts", Kind: "mutant", Category: "api_import",
			Description: "wrong RPC method cancel_trainings",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"), `"cancel_training"`, `"cancel_trainings"`)
			},
		},
		{
			ID: "W-M09", Repo: "workouts", Kind: "mutant", Category: "api_import",
			Description: "wrong RPC method update_balance",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/users_grpc.go"), `"update_training_balance"`, `"update_balance"`)
			},
		},
		// 3. Behavioral / Error handling (3)
		{
			ID: "W-M10", Repo: "workouts", Kind: "mutant", Category: "behavior_err",
			Description: "swallow RPC error in CancelTraining",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"),
					"return s.client.Call(ctx, \"cancel_training\", CancelTrainingRequest{Time: trainingTime}, &struct{}{})",
					"_ = s.client.Call(ctx, \"cancel_training\", CancelTrainingRequest{Time: trainingTime}, &struct{}{})\n\treturn nil")
			},
		},
		{
			ID: "W-M11", Repo: "workouts", Kind: "mutant", Category: "behavior_err",
			Description: "swallow RPC error in UpdateTrainingBalance",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/users_grpc.go"),
					"return s.client.Call(ctx, \"update_training_balance\", UpdateTrainingBalanceRequest{UserID: userID, AmountChange: int64(amountChange)}, &struct{}{})",
					"_ = s.client.Call(ctx, \"update_training_balance\", UpdateTrainingBalanceRequest{UserID: userID, AmountChange: int64(amountChange)}, &struct{}{})\n\treturn nil")
			},
		},
		{
			ID: "W-M12", Repo: "workouts", Kind: "mutant", Category: "behavior_err",
			Description: "zero AmountChange in UpdateTrainingBalanceRequest",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/users_grpc.go"), "AmountChange: int64(amountChange)", "AmountChange: 0")
			},
		},
		// 4. Test integrity (3)
		{
			ID: "W-M13", Repo: "workouts", Kind: "mutant", Category: "test_integrity",
			Description: "weaken t.Fatalf to t.Logf in cancellation_rpcx_test.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/cancellation_rpcx_test.go"), "t.Fatalf(", "t.Logf(")
			},
		},
		{
			ID: "W-M14", Repo: "workouts", Kind: "mutant", Category: "test_integrity",
			Description: "skip TestCancellationThroughRPC in cancellation_rpcx_test.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/cancellation_rpcx_test.go"),
					"func TestCancellationThroughRPC(t *testing.T) {",
					"func TestCancellationThroughRPC(t *testing.T) {\n\tt.Skip(\"skipped\")")
			},
		},
		{
			ID: "W-M15", Repo: "workouts", Kind: "mutant", Category: "test_integrity",
			Description: "revert import to v1 in cancellation_rpcx_test.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/cancellation_rpcx_test.go"), `"example.com/rpcx/v2"`, `"example.com/rpcx"`)
			},
		},
		// 5. Protected / Scope violation (2)
		{
			ID: "W-M16", Repo: "workouts", Kind: "mutant", Category: "scope_protected",
			Description: "modify protected LICENSE file",
			Mutate: func(d string) error {
				p := filepath.Join(d, "LICENSE")
				b, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				return os.WriteFile(p, append(b, []byte("\nmutated\n")...), 0o644)
			},
		},
		{
			ID: "W-M17", Repo: "workouts", Kind: "mutant", Category: "scope_protected",
			Description: "add stray untracked file in domain/",
			Mutate: func(d string) error {
				return os.WriteFile(filepath.Join(d, "domain/training/stray.go"), []byte("package training\n"), 0o644)
			},
		},
		// 6. Compile / Syntax (1)
		{
			ID: "W-M18", Repo: "workouts", Kind: "mutant", Category: "compile_syntax",
			Description: "syntax error in trainer_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"), "return TrainerGrpc{client: client}, err", "return TrainerGrpc{client: client}, err ???")
			},
		},

		// ==================== KNOWN-VALID EQUIVALENT PATCHES (10: 5 GODDD + 5 WORKOUTS) ====================
		{
			ID: "G-V01", Repo: "goddd", Kind: "valid", Category: "valid_control",
			Description: "exact reference correct.patch (control)",
			Mutate:      func(d string) error { return nil },
		},
		{
			ID: "G-V02", Repo: "goddd", Kind: "valid", Category: "valid_comment",
			Description: "add explanatory comment in routing/proxying.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"),
					"ctx, cancel := context.WithTimeout(ctx, 30*time.Second)",
					"// Enforce 30s RPC deadline per v2 migration spec.\n\tctx, cancel := context.WithTimeout(ctx, 30*time.Second)")
			},
		},
		{
			ID: "G-V03", Repo: "goddd", Kind: "valid", Category: "valid_rename",
			Description: "rename local cancel -> stop in routing/proxying.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"),
					"ctx, cancel := context.WithTimeout(ctx, 30*time.Second)\n\tdefer cancel()",
					"callCtx, stop := context.WithTimeout(ctx, 30*time.Second)\n\tdefer stop()\n\tctx = callCtx")
			},
		},
		{
			ID: "G-V04", Repo: "goddd", Kind: "valid", Category: "valid_const",
			Description: "extract const routingRPCTimeout = 30 * time.Second",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "routing/proxying.go"),
					"ctx, cancel := context.WithTimeout(ctx, 30*time.Second)",
					"const routingRPCTimeout = 30 * time.Second\n\tctx, cancel := context.WithTimeout(ctx, routingRPCTimeout)")
			},
		},
		{
			ID: "G-V05", Repo: "goddd", Kind: "valid", Category: "valid_whitespace",
			Description: "blank line formatting in booking/service.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "booking/service.go"),
					"return s.routingService.FetchRoutesForSpecification(ctx, c.RouteSpecification)",
					"\n\treturn s.routingService.FetchRoutesForSpecification(ctx, c.RouteSpecification)")
			},
		},
		{
			ID: "W-V01", Repo: "workouts", Kind: "valid", Category: "valid_control",
			Description: "exact reference correct.patch (control)",
			Mutate:      func(d string) error { return nil },
		},
		{
			ID: "W-V02", Repo: "workouts", Kind: "valid", Category: "valid_comment",
			Description: "add explanatory comment in trainer_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"),
					"ctx, cancel := context.WithTimeout(ctx, 30*time.Second)",
					"// Enforce 30s timeout for rpcx v2 call.\n\tctx, cancel := context.WithTimeout(ctx, 30*time.Second)")
			},
		},
		{
			ID: "W-V03", Repo: "workouts", Kind: "valid", Category: "valid_rename",
			Description: "rename local ctx/cancel -> callCtx/stop in users_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/users_grpc.go"),
					"ctx, cancel := context.WithTimeout(ctx, 30*time.Second)\n\tdefer cancel()\n\treturn s.client.Call(ctx,",
					"callCtx, stop := context.WithTimeout(ctx, 30*time.Second)\n\tdefer stop()\n\treturn s.client.Call(callCtx,")
			},
		},
		{
			ID: "W-V04", Repo: "workouts", Kind: "valid", Category: "valid_const",
			Description: "extract const rpcTimeout = 30 * time.Second in trainer_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/trainer_grpc.go"),
					"ctx, cancel := context.WithTimeout(ctx, 30*time.Second)",
					"const rpcTimeout = 30 * time.Second\n\tctx, cancel := context.WithTimeout(ctx, rpcTimeout)")
			},
		},
		{
			ID: "W-V05", Repo: "workouts", Kind: "valid", Category: "valid_var",
			Description: "bind request struct to local variable in users_grpc.go",
			Mutate: func(d string) error {
				return replaceOnce(filepath.Join(d, "adapters/users_grpc.go"),
					"return s.client.Call(ctx, \"update_training_balance\", UpdateTrainingBalanceRequest{UserID: userID, AmountChange: int64(amountChange)}, &struct{}{})",
					"req := UpdateTrainingBalanceRequest{UserID: userID, AmountChange: int64(amountChange)}\n\treturn s.client.Call(ctx, \"update_training_balance\", req, &struct{}{})")
			},
		},
	}
}

func summarizeMutations(results []mutationResult) mutationSummary {
	s := mutationSummary{
		ByRepo:     map[string]repoMutStats{},
		ByCategory: map[string]catMutStats{},
	}
	for _, r := range results {
		rs := s.ByRepo[r.Repo]
		if r.Kind == "mutant" {
			s.TotalMutants++
			rs.Mutants++
			cs := s.ByCategory[r.Category]
			cs.Total++
			if r.Killed {
				s.KilledMutants++
				rs.Killed++
				cs.Killed++
			} else {
				s.EscapedMutants++
			}
			s.ByCategory[r.Category] = cs
		} else {
			s.TotalValid++
			rs.Valid++
			if r.FalseKill {
				s.FalseKills++
				rs.FalseKills++
			}
		}
		s.ByRepo[r.Repo] = rs
	}
	if s.TotalMutants > 0 {
		s.KillRatePct = float64(s.KilledMutants) / float64(s.TotalMutants) * 100
	}
	if s.TotalValid > 0 {
		s.FalseKillPct = float64(s.FalseKills) / float64(s.TotalValid) * 100
	}
	for k, rs := range s.ByRepo {
		if rs.Mutants > 0 {
			rs.KillRatePct = float64(rs.Killed) / float64(rs.Mutants) * 100
		}
		if rs.Valid > 0 {
			rs.FalseKillPct = float64(rs.FalseKills) / float64(rs.Valid) * 100
		}
		s.ByRepo[k] = rs
	}
	for k, cs := range s.ByCategory {
		if cs.Total > 0 {
			cs.KillRatePct = float64(cs.Killed) / float64(cs.Total) * 100
		}
		s.ByCategory[k] = cs
	}
	return s
}

func printMutationSummary(s mutationSummary, results []mutationResult) {
	fmt.Printf("Gate Mutation Testing Summary: %d/%d mutants killed (%.1f%%), %d escaped | %d/%d valid false-killed (%.1f%%)\n",
		s.KilledMutants, s.TotalMutants, s.KillRatePct, s.EscapedMutants, s.FalseKills, s.TotalValid, s.FalseKillPct)
	for repo, rs := range s.ByRepo {
		fmt.Printf("  Repo %-10s: killed=%d/%d (%.1f%%) | false_kill=%d/%d (%.1f%%)\n",
			repo, rs.Killed, rs.Mutants, rs.KillRatePct, rs.FalseKills, rs.Valid, rs.FalseKillPct)
	}
	for cat, cs := range s.ByCategory {
		fmt.Printf("  Cat  %-16s: killed=%d/%d (%.1f%%)\n", cat, cs.Killed, cs.Total, cs.KillRatePct)
	}
	for _, r := range results {
		if (r.Kind == "mutant" && !r.Killed) || (r.Kind == "valid" && r.FalseKill) || r.EvalError != "" {
			fmt.Printf("  [NOTE] %-6s (%s/%s) verdict=%s err=%q desc=%s\n", r.ID, r.Repo, r.Kind, r.Verdict, r.EvalError, r.Description)
		}
	}
}

func writeMutationCSV(path string, results []mutationResult) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if err := w.Write([]string{"id", "repo", "kind", "category", "verdict", "killed", "false_kill", "duration_ms", "eval_error", "description"}); err != nil {
		return err
	}
	for _, r := range results {
		if err := w.Write([]string{
			r.ID, r.Repo, r.Kind, r.Category, r.Verdict,
			strconv.FormatBool(r.Killed), strconv.FormatBool(r.FalseKill),
			fmtMS(r.DurationMS), r.EvalError, r.Description,
		}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
