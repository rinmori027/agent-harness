package workflow

import (
	"fmt"
	"maps"
)

// Work units.
//
// A work unit is the scope of ONE agent session: a set of agent-managed repos
// that are edited together. Verification, artifacts, pins, release and
// delivery stay per repo (each repo keeps its own go.mod, tests, gates and PR);
// only the agent's editing scope and the scheduling granularity change.
//
// Kernel rules for a multi-member unit U:
//   - membership is fixed between explicit idle-unit merges; every member is agent-managed
//     and U is convex (no agent-managed node outside U lies on a dependency path
//     between two members), so the unit-level graph stays acyclic;
//   - members start together (unit_started) under one shared attempt number and
//     leave running together (unit_completed): I7 "unit atomicity";
//   - a unit is ready when no member is running or waiting on a human, at least
//     one member needs work, and every dependency OUTSIDE U is verified;
//   - intra-unit dependencies are co-edited, so they are not readiness
//     preconditions; they are re-pinned to the siblings' new artifacts when the
//     unit completes.

// UnitOf returns the work unit ID of n (its own repo ID for singleton units).
func UnitOf(n *NodeState) string {
	if n == nil {
		return ""
	}
	if n.Unit != "" {
		return n.Unit
	}
	return n.RepoID
}

// UnitMembers returns the members of unitID in topological order. For a
// singleton unit (unitID == repo ID of a node without Unit) it returns that node.
func UnitMembers(s State, unitID string) []string {
	var out []string
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		if UnitOf(n) == unitID {
			out = append(out, id)
		}
	}
	return out
}

// UnitLead returns the first member (in topological order) of unitID; it is the
// node that carries the unit's checkpoints and model-call admissions.
func UnitLead(s State, unitID string) string {
	if m := UnitMembers(s, unitID); len(m) > 0 {
		return m[0]
	}
	return ""
}

func unitSiblings(s State, n *NodeState) []*NodeState {
	if n == nil || n.Unit == "" {
		return nil
	}
	var out []*NodeState
	for _, id := range UnitMembers(s, n.Unit) {
		if id != n.RepoID {
			out = append(out, s.Nodes[id])
		}
	}
	return out
}

func validateUnits(s State) error {
	units := map[string][]string{}
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil {
			return fmt.Errorf("%w: missing work unit node %s", ErrInvalidTransition, id)
		}
		if n.Unit == "" {
			continue
		}
		if n.Kind != KindAgentManaged {
			return fmt.Errorf("%w: external node %s cannot belong to work unit %s", ErrInvalidTransition, id, n.Unit)
		}
		if _, clash := s.Nodes[n.Unit]; clash {
			return fmt.Errorf("%w: work unit id %s collides with a repo id", ErrInvalidTransition, n.Unit)
		}
		units[n.Unit] = append(units[n.Unit], id)
	}
	for uid, members := range units {
		if len(members) < 2 {
			return fmt.Errorf("%w: work unit %s has a single member; leave unit empty instead", ErrInvalidTransition, uid)
		}
		in := map[string]bool{}
		for _, m := range members {
			in[m] = true
		}
		// Convexity: no agent-managed outsider x with member -> ... -> x -> ... -> member.
		for _, m := range members {
			for _, x := range s.Nodes[m].TransitiveDeps {
				xn := s.Nodes[x]
				if in[x] || xn == nil || xn.Kind != KindAgentManaged {
					continue
				}
				for _, y := range xn.TransitiveDeps {
					if in[y] {
						return fmt.Errorf("%w: work unit %s is not convex: %s lies between members %s and %s", ErrInvalidTransition, uid, x, y, m)
					}
				}
			}
		}
	}
	return nil
}

func isStartable(st NodeStatus) bool {
	return st == StatusPending || st == StatusStale || st == StatusReverifyRequired
}

// UnitReady reports whether a multi-member unit can start a new attempt.
func UnitReady(s State, unitID string) bool {
	if s.Status != ChangeSetActive {
		return false
	}
	members := UnitMembers(s, unitID)
	if len(members) < 2 {
		return false
	}
	in := map[string]bool{}
	for _, m := range members {
		in[m] = true
	}
	needsWork := false
	for _, m := range members {
		n := s.Nodes[m]
		switch {
		case isStartable(n.Status):
			needsWork = true
		case n.Status == StatusVerified || n.Status == StatusReadyToMerge:
			// Re-run together with siblings that need work.
		default:
			// running, blocked, failed, needs_attention, releasing: not now.
			return false
		}
		for _, depID := range n.Deps {
			if in[depID] {
				continue
			}
			dep := s.Nodes[depID]
			if dep == nil || (dep.Status != StatusVerified && dep.Status != StatusReadyToMerge) || dep.ActiveArtifactID == "" {
				return false
			}
		}
	}
	return needsWork
}

// UnitReverifyOnly reports whether a ready unit's next attempt only needs
// re-verification (no member is pending or stale).
func UnitReverifyOnly(s State, unitID string) bool {
	for _, m := range UnitMembers(s, unitID) {
		if st := s.Nodes[m].Status; st == StatusPending || st == StatusStale {
			return false
		}
	}
	return true
}

// ReadyUnits returns the IDs of all work units that can start now, in
// topological order of their lead member. Singleton units are reported by
// their repo ID (exactly ReadyNodes).
func ReadyUnits(s State) []string {
	if s.Status != ChangeSetActive {
		return nil
	}
	singles := map[string]bool{}
	for _, id := range ReadyNodes(s) {
		singles[id] = true
	}
	var out []string
	seen := map[string]bool{}
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		if n.Unit == "" {
			if singles[id] {
				out = append(out, id)
			}
			continue
		}
		if seen[n.Unit] {
			continue
		}
		seen[n.Unit] = true
		if UnitReady(s, n.Unit) {
			out = append(out, n.Unit)
		}
	}
	return out
}

func applyUnitStarted(next *State, p UnitStartedPayload) error {
	members := UnitMembers(*next, p.UnitID)
	if len(members) < 2 || next.Nodes[members[0]].Unit != p.UnitID {
		return fmt.Errorf("%w: unknown work unit %s", ErrUnknownNode, p.UnitID)
	}
	if p.Speculative {
		if p.ReverifyOnly || !UnitSpeculativeReady(*next, p.UnitID) {
			return fmt.Errorf("%w: work unit %s cannot start speculatively", ErrInvalidTransition, p.UnitID)
		}
	} else if !UnitReady(*next, p.UnitID) {
		return fmt.Errorf("%w: work unit %s is not ready", ErrInvalidTransition, p.UnitID)
	}
	if want := next.Nodes[members[0]].Attempt + 1; p.Attempt != want {
		return fmt.Errorf("%w: unit %s start attempt %d expected %d", ErrStaleAttempt, p.UnitID, p.Attempt, want)
	}
	if p.ReverifyOnly && !UnitReverifyOnly(*next, p.UnitID) {
		return fmt.Errorf("%w: unit %s has members needing repair; reverify_only not allowed", ErrInvalidTransition, p.UnitID)
	}
	in := map[string]bool{}
	for _, m := range members {
		in[m] = true
	}
	planned := map[string]map[string]string{}
	bases := map[string]map[string]SpecPin{}
	for _, m := range members {
		node := next.Nodes[m]
		pinned := currentUpstreamPins(*next, node)
		if p.Speculative {
			outside, basis, _ := startPins(*next, node, in, true)
			for dep, art := range outside {
				pinned[dep] = art
			}
			bases[m] = basis
		}
		for dep, art := range p.PinnedUpstreams[m] {
			if !in[dep] && pinned[dep] != art {
				return fmt.Errorf("%w: unit %s member %s pinned %s=%s does not match active %s", ErrInvalidTransition, p.UnitID, m, dep, art, pinned[dep])
			}
		}
		planned[m] = pinned
	}
	if p.Speculative {
		speculationStats(next).SpeculativeStarts++
	}
	for _, m := range members {
		node := next.Nodes[m]
		node.ReverifyOnly = p.ReverifyOnly
		node.Attempt = p.Attempt
		node.Status = StatusRunning
		node.CutoffPending = false
		node.PinnedUpstreams = planned[m]
		node.Interface = nil
		node.SpecBasis = nil
		if len(bases[m]) > 0 {
			node.SpecBasis = bases[m]
		}
		node.LastCheckpoint = nil
		node.FailReason = ""
		node.GapReason = ""
		node.AttentionReason = ""
	}
	return nil
}

func applyUnitCompleted(next *State, p UnitCompletedPayload) error {
	members := UnitMembers(*next, p.UnitID)
	if len(members) < 2 || next.Nodes[members[0]].Unit != p.UnitID {
		return fmt.Errorf("%w: unknown work unit %s", ErrUnknownNode, p.UnitID)
	}
	outcomes := make(map[string]UnitMemberOutcome, len(p.Members))
	for _, o := range p.Members {
		if _, dup := outcomes[o.RepoID]; dup {
			return fmt.Errorf("%w: duplicate outcome for %s in unit %s", ErrInvalidTransition, o.RepoID, p.UnitID)
		}
		outcomes[o.RepoID] = o
	}
	if len(outcomes) != len(members) {
		return fmt.Errorf("%w: unit %s completion must report all %d members, got %d", ErrInvalidTransition, p.UnitID, len(members), len(outcomes))
	}
	in := map[string]bool{}
	for _, m := range members {
		if _, ok := outcomes[m]; !ok {
			return fmt.Errorf("%w: unit %s completion is missing member %s", ErrInvalidTransition, p.UnitID, m)
		}
		n := next.Nodes[m]
		if n.Status != StatusRunning || n.Attempt != p.Attempt {
			return fmt.Errorf("%w: unit %s completion for attempt %d but %s is %s at attempt %d", ErrStaleAttempt, p.UnitID, p.Attempt, m, n.Status, n.Attempt)
		}
		in[m] = true
	}
	// A member may only be verified if every intra-unit dependency is verified
	// in the same completion (otherwise I1 would be violated).
	for _, m := range members {
		if outcomes[m].Status != StatusVerified {
			continue
		}
		for _, dep := range nodePinDeps(next.Nodes[m]) {
			if in[dep] && outcomes[dep].Status != StatusVerified {
				return fmt.Errorf("%w: unit %s member %s verified while intra-unit dependency %s is %s", ErrInvalidTransition, p.UnitID, m, dep, outcomes[dep].Status)
			}
		}
	}
	// Apply in topological order so siblings' new artifacts are active before
	// their dependents are re-pinned.
	for _, m := range members {
		o := outcomes[m]
		node := next.Nodes[m]
		switch o.Status {
		case StatusVerified:
			for _, dep := range nodePinDeps(node) {
				if in[dep] {
					node.PinnedUpstreams[dep] = next.Nodes[dep].ActiveArtifactID
				}
			}
			if err := recordConfirmationImpacts(next, node, o.ConfirmationImpacts); err != nil {
				return err
			}
			if err := applyVerified(next, node, o.ArtifactID, o.APIDigest, o.DownstreamImpacts, o.FixedExamples, o.RiskTier, o.EvidenceBundleRef); err != nil {
				return err
			}
			if o.EvidenceCovered {
				invalidationStats(next).EvidenceCovered++
			}
		case StatusNeedsAttention:
			applyNeedsAttention(node, o.ArtifactID, o.Reason, o.RiskTier, o.EvidenceBundleRef)
			if o.EvidenceMissing {
				invalidationStats(next).EvidenceMissing++
			}
		case StatusStale:
			applyReverifyFailed(node, o.Feedback)
		case StatusBlocked:
			applyBlocked(node, o.Reason, o.GapKind)
		case StatusFailed:
			applyFailed(node, o.Reason)
		default:
			return fmt.Errorf("%w: unit %s member %s cannot complete as %s", ErrInvalidTransition, p.UnitID, m, o.Status)
		}
	}
	return nil
}

// checkUnitInvariants enforces I7 (unit atomicity): members of a multi-member
// unit always share one attempt number, and are either all running or none.
func checkUnitInvariants(s State) []string {
	var violations []string
	if err := validateUnits(s); err != nil {
		violations = append(violations, "I7: "+err.Error())
	}
	seen := map[string]bool{}
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Unit == "" || seen[n.Unit] {
			continue
		}
		seen[n.Unit] = true
		members := UnitMembers(s, n.Unit)
		running := 0
		for _, m := range members {
			mn := s.Nodes[m]
			if mn.Attempt != n.Attempt {
				violations = append(violations, fmt.Sprintf("I7: unit %s members %s and %s have attempts %d and %d", n.Unit, id, m, n.Attempt, mn.Attempt))
			}
			if mn.Status == StatusRunning {
				running++
			}
		}
		if running != 0 && running != len(members) {
			violations = append(violations, fmt.Sprintf("I7: unit %s has %d of %d members running", n.Unit, running, len(members)))
		}
	}
	return violations
}

// checkNodeTerminal validates a per-node terminal event.
func checkNodeTerminal(node *NodeState, attempt int, what string) error {
	if node.Unit != "" {
		return fmt.Errorf("%w: node %s belongs to work unit %s; report %s through unit_completed", ErrInvalidTransition, node.RepoID, node.Unit, what)
	}
	if node.Status != StatusRunning || node.Attempt != attempt {
		return fmt.Errorf("%w: %s for %s attempt %d (current status=%s attempt=%d)", ErrStaleAttempt, what, node.RepoID, attempt, node.Status, node.Attempt)
	}
	return nil
}

func applyVerified(next *State, node *NodeState, artifactID, apiDigest string, impacts map[string]*ImpactSummary, fixedExamples []string, riskTier, evidenceBundleRef string) error {
	if artifactID == "" {
		return fmt.Errorf("%w: verified event requires non-empty artifact_id", ErrInvalidTransition)
	}
	// Invariant I10: a verdict cannot count as verified evidence if any fixed
	// example it relies on was previously exposed in this node's lineage.
	if exposed, has := HasExposedFixedExample(*next, node.RepoID, fixedExamples); has {
		return fmt.Errorf("%w: I10: node %s cannot verify using exposed fixed example(s) %v; route to needs_attention", ErrInvalidTransition, node.RepoID, exposed)
	}
	if artifactID != node.ActiveArtifactID || apiDigest != "" {
		node.APIDigest = apiDigest
	}
	if len(node.SpecBasis) > 0 {
		// Gates passed against a speculative basis: provisional, never verified.
		node.ActiveArtifactID = artifactID
		node.Status = StatusProvisional
		node.ReverifyOnly = false
		node.ResumeWorkspaceCAS = ""
		node.ReviewFeedback = ""
		node.GapReason = ""
		node.FailReason = ""
		node.AttentionReason = ""
		node.VerifiedFixedExamples = nil
		speculationStats(next).Provisional++
		return nil
	}
	if upstreamsDrifted(*next, node) {
		node.ActiveArtifactID = artifactID
		node.Status = StatusReverifyRequired
		node.ReverifyOnly = false
		node.VerifiedFixedExamples = nil
		return nil
	}
	prevArt := node.ActiveArtifactID
	node.ActiveArtifactID = artifactID
	node.ResumeWorkspaceCAS = ""
	node.Status = StatusVerified
	node.ReverifyOnly = false
	node.PendingImpact = nil
	node.ReviewFeedback = ""
	node.AttentionReason = ""
	node.GapReason = ""
	node.FailReason = ""
	node.SpecMisses = nil
	node.VerifiedPins = maps.Clone(node.PinnedUpstreams)
	node.Cutoffs = nil
	node.VerifiedFixedExamples = cloneSortedUnique(fixedExamples)
	node.RiskTier = riskTier
	if evidenceBundleRef != "" {
		node.EvidenceBundleRef = evidenceBundleRef
	}
	if prevArt != "" && prevArt != artifactID {
		abortInFlightRelease(next, fmt.Sprintf("node %s produced new artifact %s", node.RepoID, artifactID))
		propagateUpstreamChange(next, node.RepoID, prevArt, artifactID, impacts)
	} else if prevArt != artifactID {
		applySpeculativeImpacts(next, node.RepoID, impacts)
	}
	return nil
}

func applyNeedsAttention(node *NodeState, artifactID, reason, riskTier, evidenceBundleRef string) {
	if artifactID != "" {
		node.ActiveArtifactID = artifactID
	}
	node.Status = StatusNeedsAttention
	node.ReverifyOnly = false
	node.SpecBasis = nil
	node.AttentionReason = reason
	if riskTier != "" {
		node.RiskTier = riskTier
	}
	if evidenceBundleRef != "" {
		node.EvidenceBundleRef = evidenceBundleRef
	}
}

// HasExposedFixedExample reports which of examples have non-zero exposure in
// repoID's lineage leakage ledger.
func HasExposedFixedExample(s State, repoID string, examples []string) ([]string, bool) {
	ledger := s.FeedbackExposure[repoID]
	if len(ledger) == 0 || len(examples) == 0 {
		return nil, false
	}
	var exposed []string
	seen := make(map[string]bool)
	for _, ex := range examples {
		if ex == "" || seen[ex] {
			continue
		}
		seen[ex] = true
		if ledger[ex] > 0 {
			exposed = append(exposed, ex)
		}
	}
	return exposed, len(exposed) > 0
}

// checkLeakageLedgerInvariants enforces I10: every fixed example relied upon by
// a verified or ready_to_merge node must have 0 exposures in that node's lineage.
func checkLeakageLedgerInvariants(s State) []string {
	var violations []string
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		if n.Status != StatusVerified && n.Status != StatusReadyToMerge {
			continue
		}
		if exposed, has := HasExposedFixedExample(s, id, n.VerifiedFixedExamples); has {
			violations = append(violations, fmt.Sprintf("I10: %s node %s relies on exposed fixed example(s) %v", n.Status, id, exposed))
		}
	}
	return violations
}

func cloneSortedUnique(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func applyReverifyFailed(node *NodeState, feedback string) {
	node.Status = StatusStale
	node.ReverifyOnly = false
	if feedback != "" {
		node.ReviewFeedback = feedback
	}
}

func applyBlocked(node *NodeState, reason, gapKind string) {
	node.Status = StatusBlocked
	node.ReverifyOnly = false
	node.GapReason = reason
	node.GapKind = gapKind
	if node.LastCheckpoint != nil && node.LastCheckpoint.WorkspaceCAS != "" {
		node.ResumeWorkspaceCAS = node.LastCheckpoint.WorkspaceCAS
	}
}

func applyFailed(node *NodeState, reason string) {
	node.Status = StatusFailed
	node.ReverifyOnly = false
	node.FailReason = reason
	if node.LastCheckpoint != nil && node.LastCheckpoint.WorkspaceCAS != "" {
		node.ResumeWorkspaceCAS = node.LastCheckpoint.WorkspaceCAS
	}
}
