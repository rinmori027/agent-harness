// Operator-only first-reference supplement. No generation or retry entry point.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/scenarios/rpcx/gate"
	"github.com/secacy/agent-harness/scenarios/rpcx/l2/ablation"
	"github.com/secacy/agent-harness/scenarios/rpcx/l2/evaluation"
	"github.com/secacy/agent-harness/scenarios/rpcx/runner"
)

type selection struct {
	Kind                 string          `json:"kind"`
	CreatedAt            string          `json:"created_at"`
	State                string          `json:"state"`
	OriginalRoot         string          `json:"original_root"`
	OriginalPhaseSHA256  string          `json:"original_phase_sha256"`
	ProtocolSHA256       string          `json:"protocol_sha256"`
	SelectedSlots        []ablation.Slot `json:"selected_slots"`
	ExcludedStartedSlots []struct {
		Slot  ablation.Slot `json:"slot"`
		State string        `json:"state"`
	} `json:"excluded_started_slots"`
	ReferenceTimeout int64    `json:"reference_timeout_ns"`
	FixedMethods     string   `json:"fixed_reference_methods"`
	Constraints      []string `json:"constraints"`
}
type receipt struct {
	Kind                string                      `json:"kind"`
	StartedAt           time.Time                   `json:"started_at"`
	FinishedAt          *time.Time                  `json:"finished_at,omitempty"`
	Error               string                      `json:"error,omitempty"`
	PlanSHA256          string                      `json:"plan_sha256"`
	OriginalPhaseSHA256 string                      `json:"original_phase_sha256"`
	SourcePins          map[string]string           `json:"original_source_sha256"`
	Outcomes            []ablation.ReferenceOutcome `json:"outcomes"`
}

func read(path string, value any) ([]byte, error) {
	b, e := os.ReadFile(path)
	if e != nil {
		return nil, e
	}
	return b, ablation.Decode(b, value)
}
func selected(plan selection, phase ablation.ReferenceExecution) error {
	var want []ablation.Slot
	for _, o := range phase.Outcomes {
		if o.State == "not_started" {
			want = append(want, o.Slot)
		}
	}
	if len(want) != 18 || len(plan.SelectedSlots) != len(want) {
		return errors.New("selection must contain exactly all 18 originally unstarted slots")
	}
	for i, s := range want {
		if plan.SelectedSlots[i] != s {
			return errors.New("selection changed order or included an already started slot")
		}
	}
	return nil
}
func unchanged(root string, pins map[string]string) error {
	for p, sha := range pins {
		b, e := os.ReadFile(filepath.Join(root, p))
		if e != nil {
			return e
		}
		if gate.Digest(b) != sha {
			return fmt.Errorf("original source changed: %s", p)
		}
	}
	return nil
}
func resourcesClear(root string, registry execution.ResourceRegistry) error {
	entries, err := execution.ReadResources(root, registry)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Dispatch != nil && entry.Removed == nil {
			return execution.ErrResourcesUnknown
		}
	}
	return nil
}
func evaluate(ctx context.Context, task string, req evaluation.Request) (evaluation.Report, error) {
	switch task {
	case "goddd":
		return evaluation.Evaluate(ctx, req)
	case "translation":
		return evaluation.EvaluateTranslation(ctx, req)
	case "workouts":
		return evaluation.EvaluateWorkouts(ctx, req)
	case "ghcli":
		return evaluation.EvaluateGHCLI(ctx, req)
	}
	return evaluation.Report{}, errors.New("unsupported task")
}
func run(ctx context.Context, args []string) (err error) {
	if len(args) != 5 {
		return errors.New("usage: supplement PLAN NEW_OUTPUT FROZEN_PROJECT FREEZE FROZEN_BINARY")
	}
	var plan selection
	planRaw, e := read(args[0], &plan)
	if e != nil {
		return e
	}
	original := plan.OriginalRoot
	if plan.Kind != "first-reference-only-supplement-plan" || plan.State != "authorized-first-reference-only" || !filepath.IsAbs(original) {
		return errors.New("explicit authorized supplement selection required")
	}
	var phase ablation.ReferenceExecution
	phaseRaw, e := read(filepath.Join(original, "references-execution.json"), &phase)
	if e != nil {
		return e
	}
	if gate.Digest(phaseRaw) != plan.OriginalPhaseSHA256 {
		return errors.New("original phase differs from predeclared selection")
	}
	if e = selected(plan, phase); e != nil {
		return e
	}
	var p ablation.Protocol
	protocolRaw, e := read(filepath.Join(original, "protocol.json"), &p)
	if e != nil {
		return e
	}
	if e = p.Validate(); e != nil {
		return e
	}
	if gate.Digest(protocolRaw) != plan.ProtocolSHA256 || int64(p.ReferenceTimeout) != plan.ReferenceTimeout {
		return errors.New("protocol/timeout drift")
	}
	// This checks the original compiled binary and complete frozen source, not this new wrapper.
	frozen, e := ablation.CheckFreeze(ctx, args[3], args[2], args[4])
	if e != nil {
		return e
	}
	if frozen.ProtocolSHA256 != plan.ProtocolSHA256 {
		return errors.New("freeze mismatch")
	}
	if _, e = ablation.Collect(ctx, original); e != nil {
		return fmt.Errorf("original evidence: %w", e)
	}
	var generation ablation.Execution
	_, e = read(filepath.Join(original, "execution.json"), &generation)
	if e != nil {
		return e
	}
	if generation.FinishedAt == nil || len(generation.Slots) != 36 {
		return errors.New("generation not complete")
	}
	pins := map[string]string{}
	for _, name := range []string{"protocol.json", "execution.json", "budget/budget.json", "references-execution.json"} {
		b, e := os.ReadFile(filepath.Join(original, name))
		if e != nil {
			return e
		}
		pins[name] = gate.Digest(b)
	}
	backend, e := execution.NewDocker(ctx, execution.DockerConfig{Image: p.Execution.Image, CPUs: p.Execution.CPUs, MemoryBytes: p.Execution.MemoryBytes, Pids: p.Execution.Pids})
	if e != nil {
		return e
	}
	policy, e := backend.ResourcePolicy(ctx)
	if e != nil {
		return e
	}
	if policy != p.Resources || backend.Info() != p.Execution {
		return errors.New("backend drift")
	}
	var originalRegistry execution.ResourceRegistry
	_, e = read(filepath.Join(original, "resources/registry.json"), &originalRegistry)
	if e != nil {
		return e
	}
	if _, e = backend.ReconcileResources(ctx, original, originalRegistry, false); e != nil {
		return fmt.Errorf("original resources not absent: %w", e)
	}
	output, e := filepath.Abs(args[1])
	if e != nil {
		return e
	}
	if gate.Overlap(output, original) {
		return errors.New("supplement must be outside original root")
	}
	if e = os.Mkdir(output, 0700); e != nil {
		return e
	} // irreversible reservation: no same-root restart
	if e = gate.Write(filepath.Join(output, "selection.json"), planRaw); e != nil {
		return e
	}
	if e = gate.Write(filepath.Join(output, "original-references-execution.json"), phaseRaw); e != nil {
		return e
	}
	registry := execution.ResourceRegistry{SchemaVersion: 1, CampaignID: "p1-reference-supplement-v0_2_1", PlanSHA256: gate.Digest(planRaw), Policy: p.Resources}
	if e = execution.CreateResourceRegistry(output, registry); e != nil {
		return e
	}
	state := receipt{Kind: "supplement-first-reference-only-not-original-continuation", StartedAt: time.Now().UTC(), PlanSHA256: gate.Digest(planRaw), OriginalPhaseSHA256: gate.Digest(phaseRaw), SourcePins: pins}
	for _, s := range plan.SelectedSlots {
		state.Outcomes = append(state.Outcomes, ablation.ReferenceOutcome{Slot: s, State: "not_started", Automatic: evaluation.Inconclusive})
	}
	publish := func() error { return gate.WriteJSON(filepath.Join(output, "supplement-execution.json"), state) }
	defer func() {
		now := time.Now().UTC()
		state.FinishedAt = &now
		if err != nil {
			state.Error = err.Error()
		}
		err = errors.Join(err, publish())
	}()
	if e = publish(); e != nil {
		return e
	}
	if e = os.Mkdir(filepath.Join(output, "references"), 0700); e != nil {
		return e
	}
	guard := execution.NewResourceGuard(backend)
	for i, slot := range plan.SelectedSlots {
		if e = ctx.Err(); e != nil {
			return e
		}
		if e = unchanged(original, pins); e != nil {
			return e
		}
		if e = resourcesClear(output, registry); e != nil {
			return e
		}
		dir := ablation.AttemptDirectory(original, slot.ID)
		if _, e = runner.ReplayExperiment(ctx, dir, filepath.Join(original, "budget/budget.json")); e != nil {
			return e
		}
		var attempt runner.ExperimentAttempt
		_, e = read(filepath.Join(dir, "experiment-attempt.json"), &attempt)
		if e != nil {
			return e
		}
		if attempt.Record.CandidateSHA256 == "" {
			return errors.New("selected slot has no fixed candidate")
		}
		// Ensure no first-reference output appeared elsewhere after selection.
		if _, e = os.Lstat(filepath.Join(original, "references", slot.ID)); !errors.Is(e, os.ErrNotExist) {
			return fmt.Errorf("selected original reference directory unexpectedly exists: %s", slot.ID)
		}
		owner := execution.ResourceOwner{Root: output, Registry: registry, TargetID: slot.ID, RunID: attempt.Record.ID, RunDirectory: filepath.ToSlash(filepath.Join("targets", slot.ID, "runs", attempt.Record.ID))}
		owned, e := execution.WithResourceOwner(guard, owner)
		if e != nil {
			return e
		}
		state.Outcomes[i].State = "running"
		if e = publish(); e != nil {
			return e
		}
		req := evaluation.Request{TargetID: slot.ID, RunID: attempt.Record.ID, FixturesDir: filepath.Join(dir, "baseline"), CandidateDir: filepath.Join(dir, attempt.CandidatePath), CandidateSHA256: attempt.Record.CandidateSHA256, SpecPath: filepath.Join(dir, "inputs/spec/spec.md"), EvidenceDir: filepath.Join(output, "references", slot.ID), Backend: owned}
		child, cancel := context.WithTimeout(ctx, p.ReferenceTimeout)
		report, localErr := evaluate(child, slot.TaskID, req)
		cancel()
		o := &state.Outcomes[i]
		o.State = "finished"
		o.Automatic = report.Automatic
		if o.Automatic == "" {
			o.Automatic = evaluation.Inconclusive
		}
		if localErr != nil {
			o.State = "failed"
			o.Error = localErr.Error()
		}
		if b, e := os.ReadFile(filepath.Join(req.EvidenceDir, "reference.json")); e == nil {
			o.ReferenceSHA256 = gate.Digest(b)
		} else {
			return e
		}
		if e = publish(); e != nil {
			return e
		}
		if e = unchanged(original, pins); e != nil {
			return e
		}
		if e = resourcesClear(output, registry); e != nil {
			return e
		}
		if errors.Is(localErr, execution.ErrResourcesUnknown) {
			return localErr
		}
		if e = ctx.Err(); e != nil {
			return e
		}
		if !report.InputsUnchanged && !(errors.Is(localErr, context.DeadlineExceeded) && report.ProductionSHA256 == "") {
			return fmt.Errorf("reference input integrity unconfirmed: %s: %w", slot.ID, localErr)
		}
		if _, e = runner.ReplayExperiment(ctx, dir, filepath.Join(original, "budget/budget.json")); e != nil {
			return e
		}
		fmt.Println(slot.ID, o.State, o.Automatic)
	}
	if e = unchanged(original, pins); e != nil {
		return e
	}
	_, e = backend.ReconcileResources(ctx, output, registry, false)
	return e
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
