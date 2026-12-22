package runtime

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/workflow"
)

type specRepairError struct{ reason string }

func (e *specRepairError) Error() string { return e.reason }

// Run cross-repository properties only after the release transaction has
// captured all final artifacts. Never substitute baseline downstreams.
func (c *Coordinator) judgeChangeSet(ctx context.Context, m changespec.Manifest, root string, attempt int) error {
	var ids []string
	scope := map[string][]string{}
	for _, cl := range m.Clauses {
		if cl.ExecutionLevel() == changespec.LevelChangeSet {
			ids = append(ids, cl.ID)
			scope[cl.ID] = cl.Scope
		}
	}
	if len(ids) == 0 {
		return nil
	}
	st := c.State()
	base, candidates := map[string]string{}, map[string]string{}
	for id, r := range c.repos {
		base[id] = r.BaselineDir
		dir := filepath.Join(root, "judge", id)
		if err := c.cas.RestoreToNewDir(ctx, st.Nodes[id].ActiveArtifactID, dir); err != nil {
			return err
		}
		candidates[id] = dir
	}
	var result changespec.SpecRunResult
	g := gate.SpecGate{Manifest: m, ClauseIDs: ids, BaselineRepos: base, CandidateRepos: candidates, Services: c.spec.Services, OnResult: func(r changespec.SpecRunResult) { result = r }}
	out, err := g.Run(ctx, gate.Input{Backend: c.backend, Blobs: c.cas, Phase: gate.PhaseJudge, GoCacheSeedDir: c.goCacheSeedDir})
	if err != nil {
		return err
	}
	if out.Status == gate.StatusPass {
		return nil
	}
	if len(result.Clauses) == 0 {
		// Execution failures cannot identify a responsible repository.
		result.Clauses = []changespec.ClauseResult{{ClauseID: ids[0]}}
	}
	if out.EvidenceRef == "" {
		out.EvidenceRef, err = c.cas.PutBlob(ctx, []byte(out.Detail))
		if err != nil {
			return err
		}
	}
	for _, cr := range result.Clauses {
		if cr.Passed {
			continue
		}
		target := cr.ResponsibleRepo
		manual := !slices.Contains(scope[cr.ClauseID], target) || st.Nodes[target] == nil || st.Nodes[target].Kind != workflow.KindAgentManaged
		if manual {
			target = ""
			for _, id := range st.TopoOrder {
				if st.Nodes[id].Kind == workflow.KindAgentManaged && (target == "" || slices.Contains(scope[cr.ClauseID], id)) {
					target = id
					if slices.Contains(scope[cr.ClauseID], id) {
						break
					}
				}
			}
		}
		reason := fmt.Sprintf("changeset clause %s failed; evidence %s", cr.ClauseID, out.EvidenceRef)
		if result.SpecID == "" {
			reason = fmt.Sprintf("changeset verification could not run; evidence %s", out.EvidenceRef)
		}
		if err := c.appendEvent(ctx, workflow.EventReleaseFailed, workflow.ReleaseFailedPayload{ReleaseAttempt: attempt, FailedRepoID: target, Reason: reason, ManualReview: manual, SpecEvidence: out.EvidenceRef}); err != nil {
			return err
		}
		if manual {
			return fmt.Errorf("manual review required: %s", reason)
		}
		return &specRepairError{reason}
	}
	return fmt.Errorf("changeset judgment failed: %s", out.Detail)
}
