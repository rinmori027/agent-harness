package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/workflow"
)

// ReleaseOptions controls predictive GOWORK=off release verification and
// cross-service compatibility enforcement.
type ReleaseOptions struct {
	// AllowRollingIncompatibility permits completing release when a contract
	// edge flags NeedsAttention (e.g. old->new fails under forward_only policy
	// after an operator explicitly approved deployment ordering).
	AllowRollingIncompatibility bool
}

// Release runs VerifyPredictiveRelease with default (fail-closed) compatibility checks.
func (c *Coordinator) Release(ctx context.Context) error {
	return c.VerifyPredictiveRelease(ctx, ReleaseOptions{})
}

// VerifyPredictiveRelease executes transactional predictive GOWORK=off release
// verification and cross-service compatibility matrix checks:
//
//  1. Reads each repository's ACTUAL required baseline module versions from
//     go.mod (never hardcoding "v0.1.0") and seeds a local offline GOMODCACHE.
//  2. Uses per-module TargetVersion / PublishedTag (validating SemVer
//     monotonicity & major-version path rules) rather than blindly stamping a
//     single version across all modules.
//  3. Verifies every AgentManaged node strictly with GOWORK=off + GOPROXY=off.
//  4. Strips locally synthesized predictive go.sum hashes before snapshotting
//     the delivered artifact so PR branches NEVER commit fabricated local zip
//     hashes that diverge once real upstream tags are cut.
//  5. Enforces every declared ContractEdge's CompatibilityPolicy (failing closed
//     on empty ProbeDir and routing rolling-upgrade incompatibilities to
//     NeedsAttention or rollback instead of silently passing).
func (c *Coordinator) VerifyPredictiveRelease(ctx context.Context, opts ReleaseOptions) error {
	if !workflow.AllReadyForRelease(c.State()) {
		return errors.New("cannot start release: not all nodes are verified")
	}
	if err := c.appendEvent(ctx, workflow.EventReleaseStarted, workflow.ReleaseStartedPayload{
		Version: c.spec.ReleaseVersion,
	}); err != nil {
		return err
	}
	relAttempt := c.State().Release.Attempt

	failRelease := func(failedRepo, reason string) error {
		_ = c.appendEvent(context.WithoutCancel(ctx), workflow.EventReleaseFailed, workflow.ReleaseFailedPayload{
			ReleaseAttempt: relAttempt,
			FailedRepoID:   failedRepo,
			Reason:         reason,
		})
		return fmt.Errorf("release failed (%s): %s", failedRepo, reason)
	}

	relTmp, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), fmt.Sprintf("release-%d-*", relAttempt))
	if err != nil {
		return failRelease("", err.Error())
	}
	defer func() { _ = os.RemoveAll(relTmp) }()

	modCacheDir := filepath.Join(relTmp, "gomodcache")
	if err := os.MkdirAll(modCacheDir, 0o755); err != nil {
		return failRelease("", err.Error())
	}

	// 1. Discover ACTUAL baseline module versions referenced in workspace go.mod files!
	modPathByRepo := make(map[string]string, len(c.dag.TopoOrder))
	requiredVersionsByMod := make(map[string]map[string]bool)
	for _, id := range c.dag.TopoOrder {
		modPath, reqs, err := gate.ParseGoModRequires(c.repos[id].BaselineDir)
		if err != nil {
			return failRelease(id, fmt.Sprintf("parse baseline go.mod: %v", err))
		}
		modPathByRepo[id] = modPath
		for reqMod, reqVer := range reqs {
			if requiredVersionsByMod[reqMod] == nil {
				requiredVersionsByMod[reqMod] = make(map[string]bool)
			}
			requiredVersionsByMod[reqMod][reqVer] = true
		}
	}
	// Seed baseline versions actually required by downstream go.mod files into offline GOMODCACHE.
	for _, id := range c.dag.TopoOrder {
		modPath := modPathByRepo[id]
		for ver := range requiredVersionsByMod[modPath] {
			if _, err := gate.PublishModuleToCache(modCacheDir, c.repos[id].BaselineDir, ver); err != nil {
				return failRelease(id, fmt.Sprintf("seed baseline module %s@%s: %v", modPath, ver, err))
			}
		}
	}

	published := make(map[string]gate.PublishedModule)
	syntheticModules := make([]gate.PublishedModule, 0, len(c.dag.TopoOrder))
	releasedDirs := make(map[string]string, len(c.dag.TopoOrder))
	baselineDirs := make(map[string]string, len(c.dag.TopoOrder))

	curState := c.State()
	for _, id := range c.dag.TopoOrder {
		baselineDirs[id] = c.repos[id].BaselineDir
		n := curState.Nodes[id]
		mr := c.repos[id]
		nodeDir := filepath.Join(relTmp, "repos", id)
		if err := c.cas.RestoreToNewDir(ctx, n.ActiveArtifactID, nodeDir); err != nil {
			return failRelease(id, fmt.Sprintf("restore artifact %s: %v", n.ActiveArtifactID, err))
		}

		// Determine per-module version for predictive offline verification:
		// - If External node has a real PublishedTag, use it (non-synthetic).
		// - Otherwise use per-repo TargetVersion, or spec.ReleaseVersion (synthetic predictive).
		targetVer := strings.TrimSpace(mr.Source.PublishedTag)
		isSynthetic := targetVer == ""
		if targetVer == "" {
			targetVer = strings.TrimSpace(mr.Source.TargetVersion)
		}
		if targetVer == "" {
			// If unchanged External node already matches baseline, keep its baseline required version!
			if n.Kind == workflow.KindExternal && n.ActiveArtifactID == n.BaselineArtifact {
				for v := range requiredVersionsByMod[modPathByRepo[id]] {
					targetVer = v
					isSynthetic = false
					break
				}
			}
		}
		if targetVer == "" {
			targetVer = c.spec.ReleaseVersion
		}
		// Validate SemVer monotonicity & major-version path suffix rule against any existing required version.
		for baseVer := range requiredVersionsByMod[modPathByRepo[id]] {
			if err := gate.ValidateModuleVersionBump(modPathByRepo[id], baseVer, targetVer); err != nil {
				return failRelease(id, err.Error())
			}
		}

		// Bump go.mod (+ temporary go.sum for offline GOWORK=off check) using published compile deps.
		dagNode := c.dag.Nodes[id]
		var toBump []gate.PublishedModule
		for _, depID := range dagNode.CompileDeps {
			if pm, ok := published[depID]; ok {
				toBump = append(toBump, pm)
			}
		}
		if len(toBump) > 0 {
			if err := gate.BumpGoModRequires(nodeDir, toBump); err != nil {
				return failRelease(id, fmt.Sprintf("bump go.mod requires: %v", err))
			}
		}

		// Verify AgentManaged nodes strictly under GOWORK=off + GOPROXY=off!
		if n.Kind == workflow.KindAgentManaged {
			rep, err := gate.RunPipeline(ctx, gate.Input{
				Backend:               c.backend,
				Blobs:                 c.cas,
				TargetRepoID:          id,
				BaselineDir:           mr.BaselineDir,
				CandidateDir:          nodeDir,
				ProtectedPaths:        mr.Source.ProtectedPaths,
				FrozenTests:           mr.Source.FrozenTests,
				FrozenFeedback:        c.spec.FrozenFeedback,
				BaselinePassed:        parseTestKeys(n.BaselinePassed),
				DisableGoWork:         true,
				ReadOnlyGoModCacheDir: modCacheDir,
				GoCacheSeedDir:        c.goCacheSeedDir,
			}, nil)
			if err != nil {
				return failRelease(id, fmt.Sprintf("GOWORK=off gate error: %v", err))
			}
			if !rep.Passed {
				return failRelease(id, fmt.Sprintf("GOWORK=off verification failed:\n%s", rep.Feedback))
			}

			// Snapshot deliverable tree WITHOUT synthetic local go.sum hashes
			// (keep a separate copy with go.sum for local downstream contract builds).
			deliverDir := filepath.Join(relTmp, "deliver", id)
			if err := copyDirTree(nodeDir, deliverDir); err != nil {
				return failRelease(id, fmt.Sprintf("stage deliverable tree: %v", err))
			}
			if len(syntheticModules) > 0 {
				if err := gate.StripSyntheticGoSumEntries(deliverDir, syntheticModules); err != nil {
					return failRelease(id, fmt.Sprintf("strip synthetic go.sum entries: %v", err))
				}
			}
			relArtID, err := c.cas.PutWorkspace(ctx, deliverDir)
			if err != nil {
				return failRelease(id, fmt.Sprintf("snapshot released tree: %v", err))
			}
			if err := c.appendEvent(ctx, workflow.EventReleaseNodePassed, workflow.ReleaseNodePassedPayload{
				RepoID:           id,
				ReleaseAttempt:   relAttempt,
				ArtifactID:       relArtID,
				PublishedVersion: targetVer,
				EvidenceRef:      firstEvidenceRef(rep.EvidenceRefs),
			}); err != nil {
				return failRelease(id, err.Error())
			}
		}

		// Publish into temporary offline GOMODCACHE ONLY for predictive compilation of downstream modules.
		pm, err := gate.PublishModuleToCache(modCacheDir, nodeDir, targetVer)
		if err != nil {
			return failRelease(id, fmt.Sprintf("predictive cache publish %s@%s: %v", id, targetVer, err))
		}
		published[id] = pm
		if isSynthetic {
			syntheticModules = append(syntheticModules, pm)
		}
		releasedDirs[id] = nodeDir
	}

	// 2. Enforce generic black-box mixed-version contract verification & CompatibilityPolicy!
	var contractSummary *workflow.ContractSummary
	if len(c.spec.ContractEdges) > 0 {
		details := make(map[string]string, len(c.spec.ContractEdges))
		for _, edge := range c.spec.ContractEdges {
			if strings.TrimSpace(edge.ProbeDir) == "" {
				return failRelease(edge.From, fmt.Sprintf("contract edge %s->%s missing probe_dir (fail-closed)", edge.From, edge.To))
			}
			callerCfg, ok1 := c.spec.Services[edge.From]
			calleeCfg, ok2 := c.spec.Services[edge.To]
			if !ok1 || !ok2 {
				return failRelease(edge.From, fmt.Sprintf("missing service runtime config for edge %s->%s", edge.From, edge.To))
			}
			matrix := gate.RunMixedVersionMatrix(ctx, c.backend, edge, callerCfg, calleeCfg, baselineDirs, releasedDirs, c.goCacheSeedDir)
			edgeKey := edge.From + "->" + edge.To
			details[edgeKey] = fmt.Sprintf("policy=%s new->new=%v new->old=%v old->new=%v",
				defaultCompatPolicy(edge.CompatibilityPolicy), matrix.NewToNew.Passed, matrix.NewToOld.Passed, matrix.OldToNew.Passed)

			blocked, needsAttention, reason := gate.EvaluateCompatibility(edge.CompatibilityPolicy, matrix)
			if blocked {
				return failRelease(edge.From, reason)
			}
			if needsAttention && !opts.AllowRollingIncompatibility {
				// Fail closed: roll back release so operators explicitly review rolling-upgrade incompatibility!
				return failRelease(edge.From, reason)
			}
		}
		contractSummary = &workflow.ContractSummary{
			Passed:  true,
			Details: details,
		}
	}

	if err := c.appendEvent(ctx, workflow.EventReleaseCompleted, workflow.ReleaseCompletedPayload{
		ReleaseAttempt: relAttempt,
		ContractMatrix: contractSummary,
	}); err != nil {
		return err
	}
	return c.SyncDelivery(ctx)
}

func defaultCompatPolicy(p gate.CompatibilityPolicy) gate.CompatibilityPolicy {
	if p == "" {
		return gate.CompatForwardOnly
	}
	return p
}
