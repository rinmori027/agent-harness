package runtime

import (
	"bytes"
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

// ContractFailureError is returned by VerifyPredictiveRelease when a new->new
// cross-service black-box contract probe fails, allowing the coordinator to
// feed sanitized diagnostics back into the caller node for automatic repair.
type ContractFailureError struct {
	FromRepo string
	ToRepo   string
	Edge     string
	Reason   string
}

func (e *ContractFailureError) Error() string {
	return fmt.Sprintf("release failed (%s): %s", e.FromRepo, e.Reason)
}

// RollingOverrideApproval explicitly authorizes completing release despite a
// rolling-upgrade incompatibility on specific contract edges, leaving a
// durable record in EventReleaseCompleted. Note: ApprovedBy is a self-asserted
// local CLI operator identity (not cryptographically authenticated).
type RollingOverrideApproval struct {
	ApprovedBy   string   // self-asserted operator identity (required when overriding)
	Reason       string   // justification (required when overriding)
	AllowedEdges []string // specific "from->to" edges authorized (or ["*"] for explicit wildcard)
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
	// by go.mod does not exist as a real git tag (root or <subdir>/<ver>) in
	// the baseline repository.
	StrictBaselineTags bool
	// RollingOverride provides an explicit operator override for
	// rolling-upgrade incompatibility on named contract edges.
	RollingOverride *RollingOverrideApproval
}

// Release runs VerifyPredictiveRelease with strict default (fail-closed) compatibility checks.
func (c *Coordinator) Release(ctx context.Context) error {
	return c.VerifyPredictiveRelease(ctx, ReleaseOptions{})
}

// VerifyPredictiveRelease executes transactional predictive GOWORK=off release
// verification and cross-service compatibility matrix checks purely within the
// local kernel (zero external Forge mutations):
//
//  1. Resolves each required baseline version deterministically from real git
//     tags (supporting both `refs/tags/<ver>` and subdirectory module tags
//     `refs/tags/<subdir>/<ver>`); if missing, either fails closed
//     (StrictBaselineTags=true) or explicitly records `unverified_head_fallback`.
//  2. Applies upstream go.mod bumps BEFORE checking whether a module was
//     modified, ensuring even go.mod-only bumps strictly increment SemVer.
//  3. Verifies every AgentManaged node strictly with GOWORK=off + GOPROXY=off.
//  4. Strips locally synthesized predictive go.sum hashes before snapshotting
//     the deliverable artifact.
//  5. Enforces every ContractEdge's CompatibilityPolicy; directed rollout
//     constraints are topologically sorted (failing closed on cycles), while
//     bidirectional incompatibilities are explicitly recorded as simultaneous
//     cutover groups rather than misleading directional sequences.
func (c *Coordinator) VerifyPredictiveRelease(ctx context.Context, opts ReleaseOptions) error {
	if c.opts.ControlOnly {
		return fmt.Errorf("%w: release", ErrControlOnly)
	}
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

	if m := c.ActiveChangeSpec(); m != nil {
		if err := c.judgeChangeSet(ctx, *m, relTmp, relAttempt); err != nil {
			if st := c.State(); st.Release.InFlight && st.Release.Attempt == relAttempt {
				return failRelease("", err.Error())
			}
			return err
		}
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

		// Bump go.mod (+ temporary go.sum for offline GOWORK=off check) across
		// the full transitive compile closure BEFORE checking whether this
		// module was modified, so indirect dependencies have valid go.sum
		// entries under Go 1.17+ lazy loading and go.mod-only bumps strictly
		// increment SemVer.
		transitiveDeps := c.dag.TransitiveCompileDeps(id)
		var toBump []gate.PublishedModule
		for _, depID := range transitiveDeps {
			if pm, ok := published[depID]; ok {
				toBump = append(toBump, pm)
			}
		}
		goModBefore, _ := os.ReadFile(filepath.Join(nodeDir, "go.mod"))
		if len(toBump) > 0 {
			if err := gate.BumpGoModRequires(nodeDir, toBump); err != nil {
				return failRelease(id, fmt.Sprintf("bump go.mod requires: %v", err))
			}
		}
		goModAfter, _ := os.ReadFile(filepath.Join(nodeDir, "go.mod"))
		goModChanged := !bytes.Equal(goModBefore, goModAfter)

		modified := (n.ActiveArtifactID != n.BaselineArtifact) || goModChanged
		sortedBaseVers := requiredVersionsByMod[modPathByRepo[id]]

		// Deterministic per-module version selection:
		targetVer := strings.TrimSpace(mr.Source.PublishedTag)
		isSynthetic := targetVer == ""
		if targetVer == "" {
			targetVer = strings.TrimSpace(mr.Source.TargetVersion)
		}
		if targetVer == "" {
			if n.Kind == workflow.KindExternal && !modified && len(sortedBaseVers) > 0 {
				targetVer = sortedBaseVers[len(sortedBaseVers)-1]
				isSynthetic = false
			}
		}
		if targetVer == "" {
			targetVer = c.spec.ReleaseVersion
		}

		// Strictly require version > baseVer for modified modules (including go.mod-only bumps).
		for _, baseVer := range sortedBaseVers {
			if err := gate.ValidateModuleVersionBump(modPathByRepo[id], baseVer, targetVer, modified); err != nil {
				return failRelease(id, err.Error())
			}
		}

		// Verify AgentManaged nodes strictly under GOWORK=off + GOPROXY=off!
		if n.Kind == workflow.KindAgentManaged {
			frozen := mr.Source.FrozenTests
			if vc := c.spec.Verification; vc != nil && vc.JudgeOnlyFrozenTests {
				frozen = nil
			}
			rep, err := gate.RunPipeline(ctx, gate.Input{
				Backend:               c.backend,
				Blobs:                 c.cas,
				TargetRepoID:          id,
				BaselineDir:           mr.BaselineDir,
				CandidateDir:          nodeDir,
				ProtectedPaths:        mr.Source.ProtectedPaths,
				FrozenTests:           frozen,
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
			resMode := "git_tag"
			for _, depID := range transitiveDeps {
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

	// 2. Enforce generic black-box mixed-version contract verification,
	// topologically sorted rollout constraints, and simultaneous cutover groups!
	var contractSummary *workflow.ContractSummary
	if len(c.spec.ContractEdges) > 0 {
		details := make(map[string]string, len(c.spec.ContractEdges))
		compatStatus := "all_compatible"
		var overrides []workflow.RollingOverrideAudit
		var directedConstraints [][2]string
		var simultaneousGroups [][]string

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
				_ = failRelease(edge.From, reason)
				if !matrix.NewToNew.Passed {
					return &ContractFailureError{
						FromRepo: edge.From,
						ToRepo:   edge.To,
						Edge:     edgeKey,
						Reason:   reason,
					}
				}
				return fmt.Errorf("release failed (%s): %s", edge.From, reason)
			}
			if needsAttention {
				if !opts.RollingOverride.allows(edgeKey) {
					return failRelease(edge.From, reason)
				}
				compatStatus = "approved_with_override"
				ov := workflow.RollingOverrideAudit{
					Edge:       edgeKey,
					ApprovedBy: opts.RollingOverride.ApprovedBy,
					Reason:     opts.RollingOverride.Reason,
					ApprovedAt: time.Now().UTC(),
				}
				switch {
				case !matrix.NewToOld.Passed && !matrix.OldToNew.Passed:
					// Bidirectional incompatibility: NO safe sequential rolling order exists!
					pair := []string{edge.From, edge.To}
					ov.SimultaneousPair = pair
					simultaneousGroups = append(simultaneousGroups, pair)
				case matrix.NewToOld.Passed && !matrix.OldToNew.Passed:
					// New caller works with old callee -> deploy caller first, then callee.
					ov.RolloutOrder = []string{edge.From, edge.To}
					directedConstraints = append(directedConstraints, [2]string{edge.From, edge.To})
				case !matrix.NewToOld.Passed && matrix.OldToNew.Passed:
					// Old caller works with new callee -> deploy callee first, then caller.
					ov.RolloutOrder = []string{edge.To, edge.From}
					directedConstraints = append(directedConstraints, [2]string{edge.To, edge.From})
				}
				overrides = append(overrides, ov)
			}
		}

		rolloutOrder, err := ComputeRolloutOrder(directedConstraints)
		if err != nil {
			return failRelease("", err.Error())
		}
		contractSummary = &workflow.ContractSummary{
			Passed:              true,
			CompatibilityStatus: compatStatus,
			Details:             details,
			RolloutOrder:        rolloutOrder,
			SimultaneousGroups:  simultaneousGroups,
			Overrides:           overrides,
		}
	}

	return c.appendEvent(ctx, workflow.EventReleaseCompleted, workflow.ReleaseCompletedPayload{
		ReleaseAttempt: relAttempt,
		ContractMatrix: contractSummary,
	})
}

// ComputeRolloutOrder computes a deterministic topological ordering of services
// satisfying every directed deployment constraint [before, after]. If the
// constraints form a cycle, no safe rolling deployment order exists and an
// error is returned (fail-closed).
func ComputeRolloutOrder(constraints [][2]string) ([]string, error) {
	if len(constraints) == 0 {
		return nil, nil
	}
	inDeg := make(map[string]int)
	adj := make(map[string][]string)
	seenEdge := make(map[[2]string]bool)

	for _, c := range constraints {
		from, to := c[0], c[1]
		if _, ok := inDeg[from]; !ok {
			inDeg[from] = 0
		}
		if _, ok := inDeg[to]; !ok {
			inDeg[to] = 0
		}
		if from == to {
			return nil, fmt.Errorf("conflicting rolling deployment constraints contain a self-cycle on %q", from)
		}
		if seenEdge[c] {
			continue
		}
		seenEdge[c] = true
		adj[from] = append(adj[from], to)
		inDeg[to]++
	}

	var ready []string
	for node, deg := range inDeg {
		if deg == 0 {
			ready = append(ready, node)
		}
	}
	slices.Sort(ready)

	var order []string
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		order = append(order, cur)
		for _, nxt := range adj[cur] {
			inDeg[nxt]--
			if inDeg[nxt] == 0 {
				ready = append(ready, nxt)
				slices.Sort(ready)
			}
		}
	}
	if len(order) != len(inDeg) {
		return nil, fmt.Errorf("conflicting rolling deployment constraints contain a cycle (resolved %d/%d services); simultaneous cutover required", len(order), len(inDeg))
	}
	return order, nil
}

// resolveBaselineVersionDir extracts the exact git tag tree if a matching git
// tag exists for repoDir. For subdirectory modules (where git rev-parse
// --show-prefix is non-empty, e.g. "sdk/"), it checks refs/tags/sdk/<ver>
// before falling back to refs/tags/<ver> and extracts only that module subtree.
func resolveBaselineVersionDir(repoDir, ver, dstDir string) (dir string, fromTag bool, err error) {
	prefixCmd := exec.Command("git", "rev-parse", "--show-prefix")
	prefixCmd.Dir = repoDir
	prefixOut, _ := prefixCmd.Output()
	prefix := strings.TrimSpace(string(prefixOut)) // "" for root, "sdk/" for subdir module

	var candidates []string
	if prefix != "" {
		candidates = append(candidates, prefix+ver)
	}
	candidates = append(candidates, ver)

	matchedTag := ""
	for _, tag := range candidates {
		check := exec.Command("git", "rev-parse", "--verify", "--quiet", "refs/tags/"+tag)
		check.Dir = repoDir
		if err := check.Run(); err == nil {
			matchedTag = tag
			break
		}
	}
	if matchedTag == "" {
		return repoDir, false, nil
	}

	topCmd := exec.Command("git", "rev-parse", "--show-toplevel")
	topCmd.Dir = repoDir
	topOut, _ := topCmd.Output()
	gitRoot := strings.TrimSpace(string(topOut))
	if gitRoot == "" {
		gitRoot = repoDir
	}

	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return "", false, err
	}
	treeish := "refs/tags/" + matchedTag
	if sub := strings.TrimSuffix(prefix, "/"); sub != "" {
		treeish = treeish + ":" + sub
	}
	archive := exec.Command("git", "archive", "--format=tar", treeish)
	archive.Dir = gitRoot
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
		return "", false, fmt.Errorf("extract tag %s: %w", matchedTag, err)
	}
	if err := archive.Wait(); err != nil {
		return "", false, fmt.Errorf("git archive %s: %w", matchedTag, err)
	}
	return dstDir, true, nil
}

func defaultCompatPolicy(p gate.CompatibilityPolicy) gate.CompatibilityPolicy {
	if p == "" {
		return gate.CompatForwardOnly
	}
	return p
}
