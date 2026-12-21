package workflow

import (
	"fmt"
	"slices"
)

// Interface-first speculative parallelism.
//
// Without speculation a downstream work unit starts only when every upstream
// it depends on is final (verified), so the critical path is the SUM of every
// layer's full implement-and-verify time. With speculation:
//
//   - a running upstream attempt may PUBLISH ITS INTERFACE (interface_published):
//     a snapshot of its workspace that compiles, plus that snapshot's exported
//     API digest. Interfaces are withdrawn as soon as the attempt leaves running.
//   - a downstream may START SPECULATIVELY (node_started / unit_started with
//     speculative=true) when every upstream it pins is either final or has a
//     speculation source (a published interface, or a provisional artifact) AND
//     the pins form a CONSISTENT CUT: every pinned upstream was itself built
//     against exactly the versions the downstream pins for ITS upstreams.
//     The speculative basis (artifact + API digest per speculative pin) is
//     recorded on the node.
//   - a speculative attempt that passes its gates becomes PROVISIONAL, never
//     verified: provisional nodes are never releasable and never satisfy a
//     downstream's normal readiness.
//   - once every upstream of a provisional unit is final, the unit is SETTLED
//     (deterministically, inside Apply): each provisional member becomes
//     reverify_required. If every basis digest equals the final upstream's API
//     digest the speculation is "confirmed"; otherwise it is "mismatched" and
//     the changed upstreams are recorded in SpecMisses (the runtime turns them
//     into an interface diff if the re-verification fails).
//
// Speculation therefore never relaxes verification: a node only reaches
// verified through a non-speculative attempt whose pins are final artifacts
// (I1), and invariant I8 forbids verified nodes from carrying a speculative
// basis.

func isFinal(n *NodeState) bool {
	return n != nil && (n.Status == StatusVerified || n.Status == StatusReadyToMerge) && n.ActiveArtifactID != ""
}

// specSource returns the artifact (and its API digest) a downstream may
// speculatively pin for dep.
func specSource(dep *NodeState) (string, string, bool) {
	if dep == nil || dep.Kind != KindAgentManaged {
		return "", "", false
	}
	switch {
	case dep.Status == StatusRunning && dep.Interface != nil && dep.Interface.Attempt == dep.Attempt && dep.Interface.ArtifactID != "":
		return dep.Interface.ArtifactID, dep.Interface.APIDigest, true
	case dep.Status == StatusProvisional && dep.ActiveArtifactID != "":
		return dep.ActiveArtifactID, dep.APIDigest, true
	}
	return "", "", false
}

func speculationStats(s *State) *SpeculationStats {
	if s.Speculation == nil {
		s.Speculation = &SpeculationStats{}
	}
	return s.Speculation
}

// startPins computes the upstream pins a (possibly speculative) start of n
// would record, skipping co-edited deps in inUnit. For a speculative start it
// also returns the speculative basis; ok is false when some pinned upstream is
// neither final nor a speculation source, or the pins are not a consistent cut.
func startPins(s State, n *NodeState, inUnit map[string]bool, speculative bool) (map[string]string, map[string]SpecPin, bool) {
	deps := nodePinDeps(n)
	pins := make(map[string]string, len(deps))
	if !speculative {
		for _, depID := range deps {
			if dep, ok := s.Nodes[depID]; ok && !inUnit[depID] {
				pins[depID] = dep.ActiveArtifactID
			}
		}
		return pins, nil, true
	}
	basis := map[string]SpecPin{}
	for _, depID := range deps {
		if inUnit[depID] {
			continue
		}
		dep := s.Nodes[depID]
		if dep == nil {
			return nil, nil, false
		}
		if isFinal(dep) {
			pins[depID] = dep.ActiveArtifactID
			continue
		}
		art, digest, ok := specSource(dep)
		if !ok {
			return nil, nil, false
		}
		pins[depID] = art
		basis[depID] = SpecPin{ArtifactID: art, APIDigest: digest}
	}
	// Consistent cut: an upstream's pinned artifact was built against its own
	// pins, so the downstream must see exactly those versions too.
	for depID := range pins {
		dep := s.Nodes[depID]
		if dep.Kind != KindAgentManaged {
			continue
		}
		for t, tArt := range dep.PinnedUpstreams {
			if dep.Unit != "" && s.Nodes[t] != nil && s.Nodes[t].Unit == dep.Unit && dep.Status == StatusRunning {
				// Co-edited live in the same running unit: its interface snapshot
				// was taken together with dep's.
				continue
			}
			if p, ok := pins[t]; ok && p != tArt {
				return nil, nil, false
			}
		}
	}
	return pins, basis, true
}

// StartPins returns, per member of unitID, the upstream pins its next start
// would record (excluding co-edited intra-unit deps), and whether such a start
// is currently possible in the requested mode.
func StartPins(s State, unitID string, speculative bool) (map[string]map[string]string, bool) {
	members := UnitMembers(s, unitID)
	if len(members) == 0 {
		return nil, false
	}
	in := map[string]bool{}
	if s.Nodes[members[0]].Unit != "" {
		for _, m := range members {
			in[m] = true
		}
	}
	out := make(map[string]map[string]string, len(members))
	for _, m := range members {
		pins, _, ok := startPins(s, s.Nodes[m], in, speculative)
		if !ok {
			return nil, false
		}
		out[m] = pins
	}
	return out, true
}

// speculativeStartable reports whether n may start a speculative (repair)
// attempt: pending/stale, normal readiness not met, and a valid speculative
// basis exists.
func speculativeStartable(s State, n *NodeState, inUnit map[string]bool) (map[string]string, map[string]SpecPin, bool) {
	if n.Status != StatusPending && n.Status != StatusStale {
		return nil, nil, false
	}
	pins, basis, ok := startPins(s, n, inUnit, true)
	if !ok {
		return nil, nil, false
	}
	return pins, basis, true
}

// UnitSpeculativeReady reports whether unitID (singleton repo ID or multi-member
// unit) can start a speculative attempt now and is not normally ready.
func UnitSpeculativeReady(s State, unitID string) bool {
	if s.Status != ChangeSetActive {
		return false
	}
	members := UnitMembers(s, unitID)
	if len(members) == 0 {
		return false
	}
	if s.Nodes[members[0]].Unit == "" {
		n := s.Nodes[members[0]]
		if n.RepoID != unitID || depsReady(s, n) {
			return false
		}
		_, basis, ok := speculativeStartable(s, n, nil)
		return ok && len(basis) > 0
	}
	if UnitReady(s, unitID) {
		return false
	}
	in := map[string]bool{}
	for _, m := range members {
		in[m] = true
	}
	needsWork, anyBasis := false, false
	for _, m := range members {
		n := s.Nodes[m]
		switch n.Status {
		case StatusPending, StatusStale:
			needsWork = true
		case StatusVerified, StatusReadyToMerge, StatusReverifyRequired:
		default:
			return false
		}
		_, basis, ok := startPins(s, n, in, true)
		if !ok {
			return false
		}
		anyBasis = anyBasis || len(basis) > 0
	}
	return needsWork && anyBasis
}

// SpeculativeReadyUnits returns the work units (singleton repo IDs or unit IDs)
// that can start speculatively now, in topological order of their lead.
func SpeculativeReadyUnits(s State) []string {
	if s.Status != ChangeSetActive {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		uid := UnitOf(n)
		if seen[uid] {
			continue
		}
		seen[uid] = true
		if UnitSpeculativeReady(s, uid) {
			out = append(out, uid)
		}
	}
	return out
}

func applyInterfacePublished(next *State, p InterfacePublishedPayload) error {
	node, ok := next.Nodes[p.RepoID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
	}
	if node.Kind != KindAgentManaged || node.Status != StatusRunning || node.Attempt != p.Attempt {
		return fmt.Errorf("%w: interface for %s attempt %d (current status=%s attempt=%d)", ErrStaleAttempt, p.RepoID, p.Attempt, node.Status, node.Attempt)
	}
	if node.ReverifyOnly {
		return fmt.Errorf("%w: reverify-only attempt of %s cannot publish an interface", ErrInvalidTransition, p.RepoID)
	}
	if p.ArtifactID == "" {
		return fmt.Errorf("%w: interface_published requires artifact_id", ErrInvalidTransition)
	}
	rev := 1
	if node.Interface != nil && node.Interface.Attempt == p.Attempt {
		rev = node.Interface.Revision + 1
	}
	node.Interface = &InterfaceRef{Attempt: p.Attempt, ArtifactID: p.ArtifactID, APIDigest: p.APIDigest, Revision: rev}
	speculationStats(next).InterfacesPublished++
	return nil
}

// unitSettleable reports whether the provisional members of unitID can be
// settled: no member is running and every out-of-unit upstream is final.
func unitSettleable(s State, unitID string) bool {
	members := UnitMembers(s, unitID)
	in := map[string]bool{}
	for _, m := range members {
		in[m] = true
	}
	anyProvisional := false
	for _, m := range members {
		n := s.Nodes[m]
		if n.Status == StatusRunning {
			return false
		}
		if n.Status == StatusProvisional {
			anyProvisional = true
		}
		for _, dep := range nodePinDeps(n) {
			if !in[dep] && !isFinal(s.Nodes[dep]) {
				return false
			}
		}
	}
	return anyProvisional
}

// settleSpeculation is Apply's deterministic post-step: it withdraws interfaces
// of attempts that are no longer running and settles every provisional unit
// whose upstreams are all final.
func settleSpeculation(s *State) {
	for _, n := range s.Nodes {
		if n.Interface != nil && (n.Status != StatusRunning || n.Interface.Attempt != n.Attempt) {
			n.Interface = nil
		}
	}
	if s.Status != ChangeSetActive {
		return
	}
	seen := map[string]bool{}
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Status != StatusProvisional {
			continue
		}
		uid := UnitOf(n)
		if seen[uid] {
			continue
		}
		seen[uid] = true
		if !unitSettleable(*s, uid) {
			continue
		}
		for _, m := range UnitMembers(*s, uid) {
			mn := s.Nodes[m]
			if mn.Status != StatusProvisional {
				continue
			}
			misses := map[string]SpecPin{}
			for dep, pin := range mn.SpecBasis {
				final := s.Nodes[dep]
				if pin.APIDigest == "" || final == nil || final.APIDigest == "" || pin.APIDigest != final.APIDigest {
					misses[dep] = pin
				}
			}
			mn.Status = StatusReverifyRequired
			mn.ReverifyOnly = false
			mn.SpecBasis = nil
			if len(misses) > 0 {
				mn.SpecMisses = misses
				speculationStats(s).Mismatched++
			} else {
				mn.SpecMisses = nil
				speculationStats(s).Confirmed++
			}
		}
	}
}

// checkSpeculationInvariants enforces I8 "speculation never leaks":
//   - an interface is only held by the running attempt that published it;
//   - a provisional node has an artifact and a non-empty speculative basis, and
//     is settled as soon as its unit's upstreams are all final;
//   - verified / ready_to_merge / needs_attention nodes carry no speculative basis;
//   - a running speculative node's basis matches its pins.
func checkSpeculationInvariants(s State) []string {
	var violations []string
	seen := map[string]bool{}
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil {
			continue
		}
		if n.Interface != nil && (n.Kind != KindAgentManaged || n.Status != StatusRunning || n.Interface.Attempt != n.Attempt) {
			violations = append(violations, fmt.Sprintf("I8: node %s holds an interface while %s at attempt %d", id, n.Status, n.Attempt))
		}
		switch n.Status {
		case StatusProvisional:
			if len(n.SpecBasis) == 0 || n.ActiveArtifactID == "" {
				violations = append(violations, fmt.Sprintf("I8: provisional node %s without speculative basis or artifact", id))
			}
			if uid := UnitOf(n); !seen[uid] {
				seen[uid] = true
				if s.Status == ChangeSetActive && unitSettleable(s, uid) {
					violations = append(violations, fmt.Sprintf("I8: provisional unit %s has only final upstreams but was not settled", uid))
				}
			}
		case StatusVerified, StatusReadyToMerge, StatusNeedsAttention:
			if len(n.SpecBasis) > 0 {
				violations = append(violations, fmt.Sprintf("I8: %s node %s carries a speculative basis %v", n.Status, id, sortedPinKeys(n.SpecBasis)))
			}
		case StatusRunning:
			for dep, pin := range n.SpecBasis {
				if n.PinnedUpstreams[dep] != pin.ArtifactID {
					violations = append(violations, fmt.Sprintf("I8: running node %s speculative basis %s=%s differs from pin %s", id, dep, pin.ArtifactID, n.PinnedUpstreams[dep]))
				}
			}
		}
	}
	return violations
}

func sortedPinKeys(m map[string]SpecPin) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
