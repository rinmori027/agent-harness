package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/secacy/agent-harness/internal/quality"
	"github.com/secacy/agent-harness/internal/verifier"
)

// ErrNotEligibleForPublish is returned when PublishChangeSet is invoked while
// one or more required nodes are not verified or I1 invariants are violated.
var ErrNotEligibleForPublish = errors.New("changeset not eligible for two-phase release publishing")

// PublishConfig configures Phase 2 (Release) delivery:
// upstream tag publish -> downstream go.mod/go.sum bump -> GOWORK=off offline
// re-verification -> cross-service GOWORK=off integration -> ready_to_merge.
type PublishConfig struct {
	// ReleaseVersions maps upstream repoID -> semantic version (e.g. "v0.2.0").
	ReleaseVersions map[string]string
	// GoModCacheDir is the shared module cache where published upstream modules
	// are written and then mounted read-only for downstream GOWORK=off builds.
	GoModCacheDir string
	// DeliveryProxy optionally pushes release-verified commits and marks PRs ready.
	DeliveryProxy *DeliveryProxy
	// VerifyCrossService enables final order-svc -> billing-svc cross-process
	// HTTP integration built strictly with GOWORK=off.
	VerifyCrossService bool
}

// PublishReport summarizes per-repo GOWORK=off verification and release artifacts.
type PublishReport struct {
	PublishedModules map[string]verifier.PublishedModule
	ReleaseArtifacts map[string]*RepoArtifact
	CrossService     *verifier.ServiceIntegrationResult
}

// PublishChangeSet executes Phase 2 of the two-phase delivery protocol (SPEC
// Section 4.2.E & I6):
//  1. Verifies every node is verified/pr_drafted and I1 has 0 violations.
//  2. Walks the DAG topologically: bumps downstream go.mod/go.sum to published
//     upstream versions (zero replace directives), re-verifies EVERY repo with
//     DisableGoWork=true (GOWORK=off, GOPROXY=off, -mod=readonly), and publishes
//     upstream modules into GoModCacheDir.
//  3. Runs optional cross-service integration built strictly with GOWORK=off.
//  4. Promotes all nodes + ChangeSet to ready_to_merge ONLY when 100% pass.
func (o *Orchestrator) PublishChangeSet(ctx context.Context, cfg PublishConfig) (PublishReport, error) {
	if cfg.GoModCacheDir == "" {
		return PublishReport{}, errors.New("GoModCacheDir is required for GOWORK=off release verification")
	}
	if err := os.MkdirAll(cfg.GoModCacheDir, 0o755); err != nil {
		return PublishReport{}, err
	}

	// 1. Pre-flight I1 & I4 readiness gate: NEVER publish with unverified/blocked/stale nodes.
	if violations := o.VerifyInvariantI1(); len(violations) > 0 {
		return PublishReport{}, fmt.Errorf("%w: I1 violations: %v", ErrNotEligibleForPublish, violations)
	}
	o.mu.Lock()
	for _, id := range o.dag.TopoOrder {
		n := o.nodes[id]
		switch n.State {
		case NodeVerified, NodePRDrafted:
		default:
			st := n.State
			o.mu.Unlock()
			return PublishReport{}, fmt.Errorf("%w: node %s is in state %s", ErrNotEligibleForPublish, id, st)
		}
	}
	o.status = ChangeSetPublishing
	for _, id := range o.dag.TopoOrder {
		o.nodes[id].State = NodePublishing
	}
	o.mu.Unlock()

	report := PublishReport{
		PublishedModules: make(map[string]verifier.PublishedModule),
		ReleaseArtifacts: make(map[string]*RepoArtifact),
	}

	releaseRoot, err := os.MkdirTemp(o.cfg.WorkRoot, "release-publish-*")
	if err != nil {
		return report, err
	}
	defer os.RemoveAll(releaseRoot)

	// 2. Topological GOWORK=off release verification & module publication.
	for _, id := range o.dag.TopoOrder {
		n, _ := o.NodeSnapshot(id)
		art, ok := o.Artifact(n.ActiveArtifactID)
		if !ok {
			return report, fmt.Errorf("missing active artifact for %s", id)
		}

		relDir := filepath.Join(releaseRoot, id)
		if err := o.cfg.CAS.RestoreToNewDir(ctx, art.TreeSnapshotSHA, relDir); err != nil {
			return report, fmt.Errorf("restore %s for release: %w", id, err)
		}

		// Bump go.mod + go.sum for all transitive compile dependencies published so far.
		var depMods []verifier.PublishedModule
		for _, depID := range o.dag.TransitiveCompileDeps(id) {
			if pm, ok := report.PublishedModules[depID]; ok {
				depMods = append(depMods, pm)
			}
		}
		if len(depMods) > 0 {
			if err := verifier.BumpGoModRequires(relDir, depMods); err != nil {
				return report, fmt.Errorf("bump go.mod/go.sum for %s: %w", id, err)
			}
		}

		// Re-verify strictly with GOWORK=off + GOPROXY=off + ReadOnlyGoModCacheDir!
		verRep, err := verifier.VerifyRepo(ctx, verifier.VerifyConfig{
			Backend:                   o.cfg.Backend,
			SpecSHA256:                o.specSHA256,
			TargetRepoID:              id,
			BaselineDir:               n.BaseDir,
			CandidateDir:              relDir,
			BaselinePassedTests:       n.BaselinePassedTests,
			SkipBaselineCapture:       true,
			ProtectedPaths:            n.ProtectedPaths,
			FrozenTests:               n.FrozenTests,
			DisableGoWork:             true,
			ReadOnlyGoModCacheDir:     cfg.GoModCacheDir,
			PersistentGoCacheDir:      o.cfg.AcceptanceReadOnlyGoCache,
			PersistentGoCacheReadOnly: o.cfg.AcceptanceReadOnlyGoCache != "",
		})
		if err != nil {
			return report, fmt.Errorf("GOWORK=off verify %s: %w", id, err)
		}
		if verRep.Decision.Verdict != quality.ReadyForReview {
			return report, fmt.Errorf("GOWORK=off release verification rejected %s: %s", id, verRep.Feedback)
		}

		// Publish upstream module into GoModCacheDir if assigned a release version.
		if verTag := cfg.ReleaseVersions[id]; verTag != "" {
			pm, err := verifier.PublishModuleToCache(cfg.GoModCacheDir, relDir, verTag)
			if err != nil {
				return report, fmt.Errorf("publish %s@%s: %w", id, verTag, err)
			}
			report.PublishedModules[id] = pm
		}

		// Persist release-verified snapshot in CAS!
		snapHash, err := o.cfg.CAS.PutWorkspace(ctx, relDir)
		if err != nil {
			return report, fmt.Errorf("cas PutWorkspace release %s: %w", id, err)
		}
		o.mu.Lock()
		o.artifactSeq++
		artID := fmt.Sprintf("%s-rel-%04d-%s", id, o.artifactSeq, snapHash[:8])
		o.mu.Unlock()

		matDir := filepath.Join(o.cfg.WorkRoot, "artifacts", artID)
		if err := o.cfg.CAS.RestoreToNewDir(ctx, snapHash, matDir); err != nil {
			return report, err
		}
		relArt := &RepoArtifact{
			ID:               artID,
			RepoID:           id,
			BaseCommit:       n.BaseCommit,
			TreeSnapshotSHA:  snapHash,
			ExportedAPI:      art.ExportedAPI,
			VerificationMode: "gowork_off_release",
			MaterializedDir:  matDir,
		}
		report.ReleaseArtifacts[id] = relArt
	}

	// 3. Optional final cross-service HTTP integration check built strictly with GOWORK=off!
	if cfg.VerifyCrossService {
		orderArt := report.ReleaseArtifacts["order-svc"]
		billingArt := report.ReleaseArtifacts["billing-svc"]
		if orderArt != nil && billingArt != nil {
			integ := verifier.VerifyOrderBillingIntegration(ctx, "release_gowork_off_order->billing", verifier.ServiceIntegrationSpec{
				Backend:       o.cfg.Backend,
				OrderDir:      orderArt.MaterializedDir,
				BillingDir:    billingArt.MaterializedDir,
				DisableGoWork: true,
				GoModCacheDir: cfg.GoModCacheDir,
				GoCacheDir:    o.cfg.AcceptanceReadOnlyGoCache,
			})
			report.CrossService = &integ
			if !integ.Passed {
				return report, fmt.Errorf("GOWORK=off cross-service integration failed: %s", integ.Error)
			}
		}
	}

	// 4. Push release commits via DeliveryProxy (if configured) and promote to ready_to_merge!
	if cfg.DeliveryProxy != nil {
		for _, id := range o.dag.TopoOrder {
			n, _ := o.NodeSnapshot(id)
			relArt := report.ReleaseArtifacts[id]
			if _, err := cfg.DeliveryProxy.PushAndSyncPR(ctx, DeliveryRequest{
				ChangeSetID:  o.cfg.ChangeSetID,
				RepoID:       id,
				Epoch:        n.Epoch,
				ArtifactID:   relArt.ID,
				SnapshotSHA:  relArt.TreeSnapshotSHA,
				BaseCommit:   n.BaseCommit,
				Title:        fmt.Sprintf("[%s] release %s (GOWORK=off verified)", o.cfg.ChangeSetID, id),
				TargetStatus: "ready",
			}); err != nil {
				return report, fmt.Errorf("delivery proxy release push %s: %w", id, err)
			}
		}
	}

	o.mu.Lock()
	for _, id := range o.dag.TopoOrder {
		relArt := report.ReleaseArtifacts[id]
		o.artifacts[relArt.ID] = relArt
		o.liveSnapshots[relArt.TreeSnapshotSHA] = true
		n := o.nodes[id]
		n.ActiveArtifactID = relArt.ID
		n.State = NodeReadyToMerge
	}
	// Refresh bound_upstreams to point to the newly published release artifacts so I1 stays 100% consistent!
	for _, id := range o.dag.TopoOrder {
		o.nodes[id].BoundUpstreams = o.currentUpstreamActiveMapLocked(id)
	}
	o.status = ChangeSetReadyToMerge
	o.mu.Unlock()

	if o.cfg.Store != nil {
		for _, id := range o.dag.TopoOrder {
			relArt := report.ReleaseArtifacts[id]
			_ = o.saveArtifactToMySQL(ctx, relArt)
			n, _ := o.NodeSnapshot(id)
			_ = o.cfg.Store.RecordUpstreamActivated(ctx, o.cfg.ChangeSetID, id, relArt.ID, n.BaseCommit, string(NodeReadyToMerge), nil, false)
		}
		_ = o.cfg.Store.UpdateChangeSetStatus(ctx, o.cfg.ChangeSetID, string(ChangeSetReadyToMerge))
	}
	return report, nil
}
