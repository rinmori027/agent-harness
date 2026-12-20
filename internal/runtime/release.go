package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/workflow"
	"golang.org/x/mod/semver"
)

// RollingOverrideApproval explicitly authorizes completing release despite a
// rolling-upgrade incompatibility on specific contract edges, leaving a
// durable audit record in EventReleaseCompleted.
type RollingOverrideApproval struct {
	ApprovedBy   string   // operator identity (required when overriding)
	Reason       string   // justification (required when overriding)
	AllowedEdges []string // specific "from->to" edges authorized (or ["*"] for eval/explicit wildcard)
}

func (a *RollingOverrideApproval) allows(edge string) bool {
	if a == nil || strings.TrimSpace(a.ApprovedBy) == "" || strings.TrimSpace(a.Reason) == "" {
		return false
	}
	for _, e := range a.AllowedEdges {
		if e == "*" || e == edge {
			return true
		}
	}
	return false
}

// ReleaseOptions controls predictive GOWORK=off release verification and
// cross-service compatibility enforcement.
type ReleaseOptions struct {
	// StrictBaselineTags fails closed if a historical baseline version required
	// by go.mod does not exist as a real git tag in the baseline repository
	// (disabling the unverified_head_fallback mode).
	StrictBaselineTags bool
	// RollingOverride provides an explicit, auditable human override for
	// rolling-upgrade incompatibility on named contract edges.
	RollingOverride *RollingOverrideApproval
}

// Release runs VerifyPredictiveRelease with strict default (fail-closed) compatibility checks.
func (c *Coordinator) Release(ctx context.Context) error {
	return c.VerifyPredictiveRelease(ctx, ReleaseOptions{})
}

// VerifyPredictiveRelease executes transactional predictive GOWORK=off release
// verification and cross-service compatibility matrix checks:
//
//  1. Resolves each required baseline version deterministically from real git
//     tags (`refs/tags/<ver>`) when present; if missing, either fails closed
//     (StrictBaselineTags=true) or explicitly records `unverified_head_fallback`.
//  2. Selects External unchanged versions deterministically (highest SemVer)
//     and strictly requires version bump (`newVer > baseVer`) for every modified
//     module.
//  3. Verifies every AgentManaged node strictly with GOWORK=off + GOPROXY=off.
//  4. Strips locally synthesized predictive go.sum hashes before snapshotting
//     the delivered artifact so PR branches NEVER commit fabricated zip hashes.
//  5. Enforces every ContractEdge's CompatibilityPolicy; human overrides require
//     explicit ApprovedBy + Reason + AllowedEdges and are durably audited in
//     EventReleaseCompleted alongside required RolloutOrder.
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

	// 1. Discover ACTUAL baseline module versions referenced in workspace go.mod files.
	modPathByRepo := make(map[string]string, len(c.dag.TopoOrder))
	requiredVersionsByMod := make(map[string][]string)
	seenReqVer := make(map[string]map[string]bool)
	for _, id := range c.dag.TopoOrder {
		modPath, reqs, err := gate.ParseGoModRequires(c.repos[id].BaselineDir)
		if err != nil {
			return failRelease(id, fmt.Sprintf("parse baseline go.mod: %v", err))
		}
		modPathByRepo[id] = modPath
		for reqMod, reqVer := range reqs {
			if seenReqVer[reqMod] == nil {
				seenReqVer[reqMod] = make(map[string]bool)
			}
			if !seenReqVer[reqMod][reqVer] {
				seenReqVer[reqMod][reqVer] = true
				requiredVersionsByMod[reqMod] = append(requiredVersionsByMod[reqMod], reqVer)
			}
		}
	}
	for modPath := range requiredVersionsByMod {
		semver.Sort(requiredVersionsByMod[modPath])
	}

	// Seed baseline versions using real git tags when available; never silently
	// pretend HEAD is an exact historical tag!
	baselineResMode := make(map[string]string, len(c.dag.TopoOrder))
	for _, id := range c.dag.TopoOrder {
		modPath := modPathByRepo[id]
		vers := requiredVersionsByMod[modPath]
		if len(vers) == 0 {
			baselineResMode[id] = "no_baseline_dependents"
			continue
		}
		allTagged := true
		for _, ver := range vers {
			srcDir, fromTag, err := resolveBaselineVersionDir(c.repos[id].BaselineDir, ver, filepath.Join(relTmp, "tags", id, ver))
			if err != nil {
				return failRelease(id, fmt.Sprintf("resolve baseline tag %s@%s: %v", modPath, ver, err))
			}
			if !fromTag {
				allTagged = false
				if opts.StrictBaselineTags {
					return failRelease(id, fmt.Sprintf("baseline version %s@%s has no real git tag in %s (strict_baseline_tags enabled)", modPath, ver, c.repos[id].BaselineDir))
				}
			}
			if _, err := gate.PublishModuleToCache(modCacheDir, srcDir, ver); err != nil {
				return failRelease(id, fmt.Sprintf("seed baseline module %s@%s: %v", modPath, ver, err))
			}
		}
		if allTagged {
			baselineResMode[id] = "git_tag"
		} else {
			baselineResMode[id] = "unverified_head_fallback"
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

		modified := n.ActiveArtifactID != n.BaselineArtifact
		sortedBaseVers := requiredVersionsByMod[modPathByRepo[id]]

		// Deterministic per-module version selection:
		targetVer := strings.TrimSpace(mr.Source.PublishedTag)
		isSynthetic := targetVer == ""
		if targetVer == "" {
			targetVer = strings.TrimSpace(mr.Source.TargetVersion)
		}
		if targetVer == "" {
			if n.Kind == workflow.KindExternal && !modified && len(sortedBaseVers) > 0 {
				// Deterministic: pick the highest SemVer among required baseline versions.
				targetVer = sortedBaseVers[len(sortedBaseVers)-1]
				isSynthetic = false
			}
		}
		if targetVer == "" {
			targetVer = c.spec.ReleaseVersion
		}

		// Strictly require version > baseVer for modified modules; never downgrade.
		for _, baseVer := range sortedBaseVers {
			if err := gate.ValidateModuleVersionBump(modPathByRepo[id], baseVer, targetVer, modified); err != nil {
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
			// Aggregate baseline resolution status of compile deps for transparency.
			resMode := "git_tag"
			for _, depID := range dagNode.CompileDeps {
				if baselineResMode[depID] == "unverified_head_fallback" {
					resMode = "unverified_head_fallback"
					break
				}
			}
			if err := c.appendEvent(ctx, workflow.EventReleaseNodePassed, workflow.ReleaseNodePassedPayload{
				RepoID:             id,
				ReleaseAttempt:     relAttempt,
				ArtifactID:         relArtID,
				PublishedVersion:   targetVer,
				BaselineResolution: resMode,
				EvidenceRef:        firstEvidenceRef(rep.EvidenceRefs),
			}); err != nil {
				return failRelease(id, err.Error())
			}
		}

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

	// 2. Enforce generic black-box mixed-version contract verification & auditable overrides!
	var contractSummary *workflow.ContractSummary
	if len(c.spec.ContractEdges) > 0 {
		details := make(map[string]string, len(c.spec.ContractEdges))
		compatStatus := "all_compatible"
		var overrides []workflow.RollingOverrideAudit
		var rolloutOrder []string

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
			if needsAttention {
				if !opts.RollingOverride.allows(edgeKey) {
					return failRelease(edge.From, reason)
				}
				compatStatus = "approved_with_override"
				edgeOrder := []string{edge.From, edge.To}
				if !matrix.NewToOld.Passed && matrix.OldToNew.Passed {
					edgeOrder = []string{edge.To, edge.From}
				}
				for _, svc := range edgeOrder {
					if !slices.Contains(rolloutOrder, svc) {
						rolloutOrder = append(rolloutOrder, svc)
					}
				}
				overrides = append(overrides, workflow.RollingOverrideAudit{
					Edge:         edgeKey,
					ApprovedBy:   opts.RollingOverride.ApprovedBy,
					Reason:       opts.RollingOverride.Reason,
					RolloutOrder: edgeOrder,
					ApprovedAt:   time.Now().UTC(),
				})
			}
		}
		contractSummary = &workflow.ContractSummary{
			Passed:              true,
			CompatibilityStatus: compatStatus,
			Details:             details,
			RolloutOrder:        rolloutOrder,
			Overrides:           overrides,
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

// resolveBaselineVersionDir extracts the exact git tag tree if refs/tags/<ver>
// exists in repoDir; otherwise falls back to repoDir and reports fromTag=false.
func resolveBaselineVersionDir(repoDir, ver, dstDir string) (dir string, fromTag bool, err error) {
	check := exec.Command("git", "rev-parse", "--verify", "--quiet", "refs/tags/"+ver)
	check.Dir = repoDir
	if err := check.Run(); err != nil {
		return repoDir, false, nil
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return "", false, err
	}
	archive := exec.Command("git", "archive", "--format=tar", "refs/tags/"+ver)
	archive.Dir = repoDir
	extract := exec.Command("tar", "-x", "-C", dstDir)
	pipe, err := archive.StdoutPipe()
	if err != nil {
		return "", false, err
	}
	extract.Stdin = pipe
	if err := archive.Start(); err != nil {
		return "", false, err
	}
	if err := extract.Run(); err != nil {
		_ = archive.Wait()
		return "", false, fmt.Errorf("extract tag %s: %w", ver, err)
	}
	if err := archive.Wait(); err != nil {
		return "", false, fmt.Errorf("git archive %s: %w", ver, err)
	}
	return dstDir, true, nil
}

func defaultCompatPolicy(p gate.CompatibilityPolicy) gate.CompatibilityPolicy {
	if p == "" {
		return gate.CompatForwardOnly
	}
	return p
}
