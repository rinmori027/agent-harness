package gate

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/secacy/agent-harness/internal/changespec"
)

const GateSpec = "spec"

// SpecGate runs an approved ChangeSpec's executable Go module against the
// candidate workspace.
//
//   - In PhaseRepair ("repair" mode): executes only resampleable clauses using a
//     deterministic feedback seed and surfaces concrete counterexamples in
//     Outcome.FeedbackDiags.
//   - In PhaseJudge ("judge" mode): generates a fresh independent random seed
//     (never exposed in repair feedback), runs all clauses, logs the seed and
//     sample pass rates in CAS evidence, and rejects any failing clause.
type SpecGate struct {
	RecordExchanges bool
	Manifest        changespec.Manifest
	BaselineRepos   map[string]string
	CandidateRepos  map[string]string
	Services        map[string]ServiceRuntimeConfig
	ClauseIDs       []string
	RepoScope       string
	Seed            int64 // 0 => auto (feedback seed in repair, crypto-random in judge)
	Samples         int   // default 10
	// LastResult optionally captures the parsed SpecRunResult for callers that
	// compute generalization gap or generator coverage evidence.
	OnResult func(changespec.SpecRunResult)
}

func (SpecGate) Name() string { return GateSpec }

func (g SpecGate) Run(ctx context.Context, in Input) (Outcome, error) {
	mode := "judge"
	if in.Phase == PhaseRepair {
		mode = "repair"
	}

	candRepos := make(map[string]string, len(g.CandidateRepos)+1)
	for k, v := range g.CandidateRepos {
		candRepos[k] = v
	}
	if in.TargetRepoID != "" && in.CandidateDir != "" {
		candRepos[in.TargetRepoID] = in.CandidateDir
	}
	for k, v := range in.UpstreamDirs {
		if _, exists := candRepos[k]; !exists {
			candRepos[k] = v
		}
	}

	baseRepos := make(map[string]string, len(g.BaselineRepos)+1)
	for k, v := range g.BaselineRepos {
		baseRepos[k] = v
	}
	if in.TargetRepoID != "" && in.BaselineDir != "" {
		if _, exists := baseRepos[in.TargetRepoID]; !exists {
			baseRepos[in.TargetRepoID] = in.BaselineDir
		}
	}

	svcs := make(map[string]changespec.ServiceConfig, len(g.Services))
	for k, s := range g.Services {
		svcs[k] = changespec.ServiceConfig{
			MainPkg:   s.MainPkg,
			Args:      s.Args,
			Env:       s.Env,
			Port:      s.Port,
			ReadyHTTP: s.ReadyHTTP,
		}
	}

	res, rawOut, err := changespec.RunSpecModule(ctx, changespec.RunRequest{
		RecordExchanges: g.RecordExchanges,
		Backend:         in.Backend,
		Manifest:        g.Manifest,
		Mode:            mode,
		Seed:            g.Seed,
		Samples:         g.Samples,
		ClauseIDs:       g.ClauseIDs,
		RepoScope:       g.RepoScope,
		BaselineRepos:   baseRepos,
		CandidateRepos:  candRepos,
		Services:        svcs,
		GoCacheSeedDir:  in.GoCacheSeedDir,
	})
	if err != nil {
		evRef, _ := storeEvidence(ctx, in.Blobs, rawOut)
		return Outcome{
			Gate:        GateSpec,
			Status:      StatusFail,
			Detail:      fmt.Sprintf("spec execution error: %v", err),
			Diagnostics: []Diagnostic{{Stage: GateSpec, Message: err.Error()}},
			EvidenceRef: evRef,
		}, nil
	}

	if g.OnResult != nil {
		g.OnResult(res)
	}

	evPayload, _ := json.MarshalIndent(res, "", "  ")
	evRef, err := storeEvidence(ctx, in.Blobs, evPayload)
	if err != nil {
		return Outcome{}, err
	}

	if res.Passed {
		return Outcome{
			Gate:        GateSpec,
			Status:      StatusPass,
			Detail:      fmt.Sprintf("spec %s passed (%d clause(s), %d/%d samples, mode=%s, seed=%d)", res.SpecID, len(res.Clauses), res.SamplesPassed, res.SamplesRun, res.Mode, res.Seed),
			EvidenceRef: evRef,
		}, nil
	}

	var diags []Diagnostic
	var fbDiags []Diagnostic
	for _, cr := range res.Clauses {
		if cr.Passed {
			continue
		}
		msg := fmt.Sprintf("clause %s (%s) failed: %s", cr.ClauseID, cr.Kind, cr.Detail)
		if cr.Counterexample != nil {
			inp, _ := json.Marshal(cr.Counterexample.Input)
			msg = fmt.Sprintf("clause %s (%s) counterexample: input=%s expected=%s actual=%s",
				cr.ClauseID, cr.Kind, string(inp), cr.Counterexample.Expected, cr.Counterexample.Actual)
			if cr.Counterexample.ObservedDownstream != nil {
				obs, _ := json.Marshal(cr.Counterexample.ObservedDownstream)
				msg += fmt.Sprintf(" observed_downstream=%s", string(obs))
			}
		}
		d := Diagnostic{
			Stage:    GateSpec,
			TestName: cr.ClauseID,
			Message:  strings.TrimSpace(msg),
		}
		diags = append(diags, d)
		// In repair mode, surface the concrete counterexample directly to the agent!
		// In judge mode, do not leak the fresh judge seed/input literals back if re-used.
		if mode == "repair" {
			fbDiags = append(fbDiags, d)
		} else {
			fbDiags = append(fbDiags, Diagnostic{
				Stage:    GateSpec,
				TestName: cr.ClauseID,
				Message:  fmt.Sprintf("final spec judgment failed on clause %s (%s)", cr.ClauseID, cr.Kind),
			})
		}
	}

	return Outcome{
		Gate:          GateSpec,
		Status:        StatusFail,
		Detail:        fmt.Sprintf("spec %s failed (%d/%d samples passed, mode=%s, seed=%d)", res.SpecID, res.SamplesPassed, res.SamplesRun, res.Mode, res.Seed),
		Diagnostics:   diags,
		FeedbackDiags: fbDiags,
		EvidenceRef:   evRef,
	}, nil
}
