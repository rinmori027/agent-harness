package workflow

import (
	"fmt"
	"slices"
	"strings"
)

// UnitsMergedPayload consumes two complete, idle units at an attempt boundary.
// Previous identities fence delayed decisions made against an older partition.
type UnitsMergedPayload struct {
	Upstream   string `json:"upstream"`
	Downstream string `json:"downstream"`
	PriorUp    string `json:"prior_up"`
	PriorDown  string `json:"prior_down"`
	UnitID     string `json:"unit_id"`
	Reason     string `json:"reason"`
}

const EventUnitsMerged EventType = "units_merged"

// MergeSignal returns a reason only for a specific dependency edge.
func MergeSignal(s State, up, down string) string {
	n, u := s.Nodes[down], s.Nodes[up]
	if n == nil || u == nil || n.Kind != KindAgentManaged || u.Kind != KindAgentManaged || UnitOf(n) == UnitOf(u) || !slices.Contains(n.Deps, up) {
		return ""
	}
	if _, ok := n.SpecMisses[up]; ok && (n.Status == StatusReverifyRequired || n.Status == StatusStale) {
		return "interface_mismatch"
	}
	if n.Status == StatusBlocked && n.GapKind == "upstream_gap" && strings.HasPrefix(n.GapReason, "["+up+"] ") {
		return "upstream_gap"
	}
	if g := n.LastGate; n.Status == StatusStale && g != nil && g.Attempt == n.Attempt && g.Round == 0 && !g.Passed {
		if n.PendingImpact != nil && n.PendingImpact.UpstreamRepoID == up || n.VerifiedPins[up] != n.PinnedUpstreams[up] {
			return "reverify_failed"
		}
	}
	return ""
}

func applyUnitsMerged(s *State, p UnitsMergedPayload) error {
	reject := func(reason string) error {
		return fmt.Errorf("%w: merge %s: %s", ErrInvalidTransition, p.UnitID, reason)
	}
	if s.Status != ChangeSetActive || p.UnitID == "" || p.Reason == "" || MergeSignal(*s, p.Upstream, p.Downstream) != p.Reason {
		return reject("no matching coupling signal")
	}
	if UnitOf(s.Nodes[p.Upstream]) != p.PriorUp || UnitOf(s.Nodes[p.Downstream]) != p.PriorDown || len(UnitMembers(*s, p.UnitID)) != 0 {
		return reject("stale or colliding unit identity")
	}
	members := append(UnitMembers(*s, p.PriorUp), UnitMembers(*s, p.PriorDown)...)
	attempt := 0
	for _, id := range members {
		n := s.Nodes[id]
		switch n.Status {
		case StatusVerified, StatusReverifyRequired, StatusStale, StatusPending:
		case StatusBlocked:
			if p.Reason != "upstream_gap" || n.GapKind != "upstream_gap" || n.GapReason != s.Nodes[p.Downstream].GapReason {
				return reject("unrelated blocker")
			}
		default:
			return reject("member is not available")
		}
		attempt = max(attempt, n.Attempt)
	}
	for _, id := range members {
		n := s.Nodes[id]
		n.Unit, n.Attempt = p.UnitID, attempt
		n.LastCheckpoint = nil
		if n.Status == StatusBlocked {
			n.Status = StatusStale
			n.ReviewFeedback = n.GapReason
			n.GapReason, n.GapKind = "", ""
		}
		if n.Status == StatusVerified {
			n.Status = StatusReverifyRequired
		}
		invalidateTransitiveReady(s, id)
	}
	if err := validateUnits(*s); err != nil {
		return err
	}
	// Immediate readiness also rules out cycles in the contracted graph.
	if !UnitReady(*s, p.UnitID) {
		return reject("external dependencies are not final")
	}
	return nil
}
