package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/workflow"
)

// IngestChangeSpecRevision updates the frozen ChangeSpec upstream external node
// ("changespec") in the workflow DAG and applies graded invalidation so ONLY
// repositories whose scoped clauses changed are invalidated to reverify_required;
// unaffected verified repositories get an early cutoff (grade none) without
// re-running gates!
func (c *Coordinator) IngestChangeSpecRevision(ctx context.Context, newManifestPath string) ([]string, error) {
	if c.opts.ControlOnly {
		return nil, fmt.Errorf("%w: changespec ingest", ErrControlOnly)
	}
	st := c.State()
	specNode := st.Nodes[workflow.SpecNodeID]
	if specNode == nil {
		return nil, fmt.Errorf("ChangeSet %s does not have a %q upstream node (enable verification.changespec_path)", st.ChangeSetID, workflow.SpecNodeID)
	}
	newM, err := changespec.LoadManifest(newManifestPath)
	if err != nil {
		return nil, err
	}

	if !newM.Approved {
		return nil, fmt.Errorf("unapproved specification %s", newM.ID)
	}
	if err := newM.PinModule(); err != nil {
		return nil, err
	}
	newM.ModuleDir = newM.ResolvedModuleDir()
	var oldM changespec.Manifest
	if specNode.ActiveArtifactID != "" {
		if raw, err := c.cas.GetBlob(ctx, specNode.ActiveArtifactID); err == nil {
			_ = json.Unmarshal(raw, &oldM)
		}
	}

	newRaw, err := json.MarshalIndent(newM, "", "  ")
	if err != nil {
		return nil, err
	}
	newArt, err := c.cas.PutBlob(ctx, newRaw)
	if err != nil {
		return nil, fmt.Errorf("store changespec blob in CAS: %w", err)
	}

	changedRepos := changespec.ChangedScopeBetween(oldM, newM)
	changedSet := make(map[string]bool, len(changedRepos))
	for _, r := range changedRepos {
		changedSet[r] = true
	}

	impacts := make(map[string]*workflow.ImpactSummary)
	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if n == nil || n.Kind != workflow.KindAgentManaged {
			continue
		}
		if changedSet[id] {
			impacts[id] = &workflow.ImpactSummary{
				UpstreamRepoID:     workflow.SpecNodeID,
				UpstreamArtifactID: newArt,
				Grade:              workflow.GradeAPI,
				Summary:            fmt.Sprintf("changespec %s revised clauses affecting %s", newM.ID, id),
			}
		} else {
			// Early cutoff: clause revision does not touch this repo's scope!
			impacts[id] = &workflow.ImpactSummary{
				UpstreamRepoID:     workflow.SpecNodeID,
				UpstreamArtifactID: newArt,
				Grade:              workflow.GradeNone,
				Cutoff:             true,
				Summary:            fmt.Sprintf("changespec %s revision does not affect %s scope", newM.ID, id),
			}
		}
	}

	if err := c.appendEvent(ctx, workflow.EventUpstreamIngested, workflow.UpstreamIngestedPayload{
		RepoID:            workflow.SpecNodeID,
		ArtifactID:        newArt,
		DownstreamImpacts: impacts,
	}); err != nil {
		return nil, err
	}

	c.mu.Lock()
	c.changeSpec = &newM
	c.mu.Unlock()
	return changedRepos, nil
}

// ActiveChangeSpec returns the currently loaded ChangeSpec manifest, if any.
func (c *Coordinator) ActiveChangeSpec() *changespec.Manifest {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.changeSpec == nil {
		return nil
	}
	cp := *c.changeSpec
	cp.Clauses = slices.Clone(c.changeSpec.Clauses)
	return &cp
}
