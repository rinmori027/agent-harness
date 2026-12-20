package workflow

// ReconcileActionKind identifies the exact external Forge operation needed to
// converge ObservedDelivery toward DesiredDelivery.
type ReconcileActionKind string

const (
	ReconcileNone        ReconcileActionKind = ""
	ReconcilePushDraft   ReconcileActionKind = "push_draft"
	ReconcilePushReady   ReconcileActionKind = "push_ready"
	ReconcileDemoteDraft ReconcileActionKind = "demote_draft"
	ReconcileClosePR     ReconcileActionKind = "close_pr"
)

// DesiredDeliveryState is purely derived from (ChangeSet.Status, Node.Status,
// Node.ActiveArtifactID, Node.ObservedDelivery). There is no mutable command
// queue that can drift out of sync with workflow state.
type DesiredDeliveryState struct {
	Phase      DeliveryPhase
	ArtifactID string
}

// ReconcileAction is one idempotent convergence step computed by
// PlanDeliveryReconciliation.
type ReconcileAction struct {
	RepoID     string
	Kind       ReconcileActionKind
	ArtifactID string
	Attempt    int
	Reason     string
}

// DesiredDelivery derives the authoritative target Forge state for repoID from
// current workflow state.
//
// Rules:
//   - ChangeSetCanceled -> DeliveryClosed (no push is ever permitted after cancel).
//   - External nodes -> DeliveryNone (harness never pushes external upstreams).
//   - StatusReadyToMerge -> DeliveryReady at ActiveArtifactID.
//   - StatusVerified -> DeliveryDraft at ActiveArtifactID.
//   - Any other non-verified/invalidated status (pending/running/stale/
//     reverify_required/needs_attention/blocked/failed/releasing):
//     if an open Ready PR currently exists on the Forge, desired phase is
//     DeliveryDraft (demote so reviewers cannot merge invalidated code);
//     otherwise DeliveryNone (no new push!).
func DesiredDelivery(s State, repoID string) DesiredDeliveryState {
	n := s.Nodes[repoID]
	if n == nil || n.Kind != KindAgentManaged {
		return DesiredDeliveryState{Phase: DeliveryNone}
	}
	if s.Status == ChangeSetCanceled {
		return DesiredDeliveryState{Phase: DeliveryClosed}
	}
	switch n.Status {
	case StatusReadyToMerge:
		if n.ActiveArtifactID == "" {
			return DesiredDeliveryState{Phase: DeliveryNone}
		}
		return DesiredDeliveryState{Phase: DeliveryReady, ArtifactID: n.ActiveArtifactID}
	case StatusVerified:
		if n.ActiveArtifactID == "" {
			return DesiredDeliveryState{Phase: DeliveryNone}
		}
		return DesiredDeliveryState{Phase: DeliveryDraft, ArtifactID: n.ActiveArtifactID}
	default:
		if n.ObservedDelivery != nil && n.ObservedDelivery.Phase == DeliveryReady {
			return DesiredDeliveryState{Phase: DeliveryDraft, ArtifactID: n.ObservedDelivery.ArtifactID}
		}
		return DesiredDeliveryState{Phase: DeliveryNone}
	}
}

// PlanDeliveryReconciliation computes the minimal ordered list of external
// Forge actions required to converge every repository from ObservedDelivery to
// DesiredDelivery.
func PlanDeliveryReconciliation(s State) []ReconcileAction {
	var actions []ReconcileAction
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		desired := DesiredDelivery(s, id)
		obs := n.ObservedDelivery
		obsPhase := DeliveryNone
		obsArt := ""
		if obs != nil {
			obsPhase = obs.Phase
			obsArt = obs.ArtifactID
		}

		switch desired.Phase {
		case DeliveryClosed:
			// Only close if an open PR/branch was previously delivered!
			if obsPhase == DeliveryDraft || obsPhase == DeliveryReady {
				actions = append(actions, ReconcileAction{
					RepoID: id,
					Kind:   ReconcileClosePR,
					Reason: s.CancelReason,
				})
			}
		case DeliveryReady:
			if obsPhase != DeliveryReady || obsArt != desired.ArtifactID {
				actions = append(actions, ReconcileAction{
					RepoID:     id,
					Kind:       ReconcilePushReady,
					ArtifactID: desired.ArtifactID,
					Attempt:    n.Attempt,
				})
			}
		case DeliveryDraft:
			if n.Status == StatusVerified {
				if obsPhase != DeliveryDraft || obsArt != desired.ArtifactID {
					actions = append(actions, ReconcileAction{
						RepoID:     id,
						Kind:       ReconcilePushDraft,
						ArtifactID: desired.ArtifactID,
						Attempt:    n.Attempt,
					})
				}
			} else if obsPhase == DeliveryReady {
				// Node was invalidated after a Ready PR was already pushed -> demote to draft!
				reason := string(n.Status)
				if n.ReviewFeedback != "" {
					reason = n.ReviewFeedback
				}
				actions = append(actions, ReconcileAction{
					RepoID:     id,
					Kind:       ReconcileDemoteDraft,
					ArtifactID: obsArt,
					Attempt:    n.Attempt,
					Reason:     reason,
				})
			}
		case DeliveryNone:
			// Desired is no delivery action; never push!
		}
	}
	return actions
}
