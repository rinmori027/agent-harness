package workflow

import (
	"errors"
	"fmt"
	"maps"
	"slices"
)

var (
	ErrInvalidTransition = errors.New("invalid workflow transition")
	ErrStaleAttempt      = errors.New("stale node attempt")
	ErrUnknownNode       = errors.New("unknown node")
)

// EffectKind identifies a side effect requested by Apply for the runtime to execute.
type EffectKind string

const (
	EffectRunNode       EffectKind = "run_node"
	EffectDeliverDraft  EffectKind = "deliver_draft"
	EffectDeliverReady  EffectKind = "deliver_ready"
	EffectStartRelease  EffectKind = "start_release"
	EffectNotifyBlocked EffectKind = "notify_blocked"
)

// Effect is a declarative command emitted by Apply and executed by the Coordinator.
type Effect struct {
	Kind       EffectKind `json:"kind"`
	RepoID     string     `json:"repo_id,omitempty"`
	Attempt    int        `json:"attempt,omitempty"`
	ArtifactID string     `json:"artifact_id,omitempty"`
	Reason     string     `json:"reason,omitempty"`
}

// Apply is the single pure state transition function for a ChangeSet.
// It never mutates prev, performs zero IO, and returns the next State along
// with any declarative Effects to execute.
func Apply(prev State, ev Event) (State, []Effect, error) {
	if ev.Seq != 0 && prev.LastSeq != 0 && ev.Seq != prev.LastSeq+1 {
		return prev, nil, fmt.Errorf("%w: event seq %d expected %d", ErrInvalidTransition, ev.Seq, prev.LastSeq+1)
	}
	if prev.Status == ChangeSetCanceled && ev.Type != EventChangeSetCanceled {
		return prev, nil, fmt.Errorf("%w: changeset is canceled", ErrInvalidTransition)
	}

	next := prev.Clone()
	if ev.Seq != 0 {
		next.LastSeq = ev.Seq
	} else {
		next.LastSeq = prev.LastSeq + 1
	}

	var effects []Effect

	switch ev.Type {
	case EventChangeSetCreated:
		if prev.ChangeSetID != "" {
			return prev, nil, fmt.Errorf("%w: changeset already created", ErrInvalidTransition)
		}
		var p ChangeSetCreatedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if p.ChangeSetID == "" || len(p.Nodes) == 0 {
			return prev, nil, fmt.Errorf("%w: changeset_id and nodes are required", ErrInvalidTransition)
		}
		next.Version = SchemaVersion
		next.ChangeSetID = p.ChangeSetID
		next.Status = ChangeSetActive
		next.SpecDigest = p.SpecDigest
		next.Nodes = make(map[string]*NodeState, len(p.Nodes))
		for _, n := range p.Nodes {
			if n.RepoID == "" {
				return prev, nil, fmt.Errorf("%w: empty repo_id", ErrInvalidTransition)
			}
			if _, dup := next.Nodes[n.RepoID]; dup {
				return prev, nil, fmt.Errorf("%w: duplicate repo_id %s", ErrInvalidTransition, n.RepoID)
			}
			kind := n.Kind
			if kind == "" {
				kind = KindAgentManaged
			}
			status := StatusPending
			if kind == KindExternal && n.InitialArtifact != "" {
				status = StatusVerified
			}
			next.Nodes[n.RepoID] = &NodeState{
				RepoID:           n.RepoID,
				Kind:             kind,
				Status:           status,
				Deps:             slices.Clone(n.Deps),
				RuntimeDeps:      slices.Clone(n.RuntimeDeps),
				BaselineCommit:   n.BaselineCommit,
				BaselineArtifact: n.BaselineArtifact,
				ActiveArtifactID: n.InitialArtifact,
				PinnedUpstreams:  map[string]string{},
			}
		}
		if len(p.TopoOrder) > 0 {
			next.TopoOrder = slices.Clone(p.TopoOrder)
		} else {
			for _, n := range p.Nodes {
				next.TopoOrder = append(next.TopoOrder, n.RepoID)
			}
		}
		for _, id := range next.TopoOrder {
			if _, ok := next.Nodes[id]; !ok {
				return prev, nil, fmt.Errorf("%w: topo_order references unknown node %s", ErrInvalidTransition, id)
			}
		}

	case EventBaselineCaptured:
		var p BaselineCapturedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if p.BaselineCommit != "" {
			node.BaselineCommit = p.BaselineCommit
		}
		node.BaselineArtifact = p.BaselineArtifact
		node.BaselinePassed = slices.Clone(p.BaselinePassed)
		slices.Sort(node.BaselinePassed)
		if node.Kind == KindExternal && node.ActiveArtifactID == "" && p.BaselineArtifact != "" {
			node.ActiveArtifactID = p.BaselineArtifact
			node.Status = StatusVerified
		}

	case EventUpstreamIngested:
		var p UpstreamIngestedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Kind != KindExternal {
			return prev, nil, fmt.Errorf("%w: upstream_ingested requires external node, got %s", ErrInvalidTransition, node.Kind)
		}
		if p.ArtifactID == "" {
			return prev, nil, fmt.Errorf("%w: empty upstream artifact_id", ErrInvalidTransition)
		}
		changed := node.ActiveArtifactID != p.ArtifactID
		node.ActiveArtifactID = p.ArtifactID
		node.Status = StatusVerified
		if changed {
			abortInFlightRelease(&next, fmt.Sprintf("upstream %s updated to %s", p.RepoID, p.ArtifactID))
			propagateUpstreamChange(&next, p.RepoID, p.ArtifactID, p.DownstreamImpacts)
			if next.Status == ChangeSetCompleted {
				next.Status = ChangeSetActive
			}
		}

	case EventNodeStarted:
		var p NodeStartedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Kind != KindAgentManaged {
			return prev, nil, fmt.Errorf("%w: cannot start external node %s", ErrInvalidTransition, p.RepoID)
		}
		if node.Status != StatusPending && node.Status != StatusStale && node.Status != StatusReverifyRequired {
			return prev, nil, fmt.Errorf("%w: node %s cannot start from %s", ErrInvalidTransition, p.RepoID, node.Status)
		}
		if !depsReady(next, node) {
			return prev, nil, fmt.Errorf("%w: node %s has unready dependencies", ErrInvalidTransition, p.RepoID)
		}
		if p.Attempt != node.Attempt+1 {
			return prev, nil, fmt.Errorf("%w: node %s start attempt %d expected %d", ErrStaleAttempt, p.RepoID, p.Attempt, node.Attempt+1)
		}
		pinned := currentUpstreamPins(next, node)
		for dep, art := range p.PinnedUpstreams {
			if pinned[dep] != art {
				return prev, nil, fmt.Errorf("%w: node %s pinned %s=%s does not match active %s", ErrInvalidTransition, p.RepoID, dep, art, pinned[dep])
			}
		}
		node.ReverifyOnly = p.ReverifyOnly || node.Status == StatusReverifyRequired
		node.Attempt = p.Attempt
		node.Status = StatusRunning
		node.PinnedUpstreams = pinned
		node.FailReason = ""
		node.GapReason = ""
		node.AttentionReason = ""
		effects = append(effects, Effect{Kind: EffectRunNode, RepoID: node.RepoID, Attempt: node.Attempt})

	case EventNodeCheckpointed:
		var p NodeCheckpointedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: checkpoint for %s attempt %d (current status=%s attempt=%d)", ErrStaleAttempt, p.RepoID, p.Attempt, node.Status, node.Attempt)
		}
		node.LastCheckpoint = &CheckpointRef{
			Attempt:         p.Attempt,
			Round:           p.Round,
			Phase:           p.Phase,
			WorkspaceCAS:    p.WorkspaceCAS,
			ContinuationCAS: p.ContinuationCAS,
			CompactionCAS:   p.CompactionCAS,
			SavedAt:         ev.Timestamp,
		}

	case EventNodeGateReported:
		var p NodeGateReportedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: gate report for %s attempt %d (current status=%s attempt=%d)", ErrStaleAttempt, p.RepoID, p.Attempt, node.Status, node.Attempt)
		}
		node.LastGate = &GateSummary{
			Attempt:        p.Attempt,
			Round:          p.Round,
			Passed:         p.Passed,
			EvidenceRef:    p.EvidenceRef,
			Feedback:       p.Feedback,
			FailedGates:    slices.Clone(p.FailedGates),
			GoWorkDisabled: p.GoWorkDisabled,
		}

	case EventNodeVerified:
		var p NodeVerifiedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: verify for %s attempt %d (current status=%s attempt=%d)", ErrStaleAttempt, p.RepoID, p.Attempt, node.Status, node.Attempt)
		}
		if p.ArtifactID == "" {
			return prev, nil, fmt.Errorf("%w: verified event requires non-empty artifact_id", ErrInvalidTransition)
		}
		// Check whether any upstream drifted while this node was running!
		if upstreamsDrifted(next, node) {
			node.ActiveArtifactID = p.ArtifactID
			node.Status = StatusReverifyRequired
			node.ReverifyOnly = false
			break
		}
		prevArt := node.ActiveArtifactID
		node.ActiveArtifactID = p.ArtifactID
		node.Status = StatusVerified
		node.ReverifyOnly = false
		node.PendingImpact = nil
		node.ReviewFeedback = ""
		node.AttentionReason = ""
		node.GapReason = ""
		node.FailReason = ""
		effects = append(effects, Effect{
			Kind:       EffectDeliverDraft,
			RepoID:     node.RepoID,
			Attempt:    node.Attempt,
			ArtifactID: node.ActiveArtifactID,
		})
		// Propagate to downstreams when an AgentManaged node produces a NEW artifact.
		if prevArt != "" && prevArt != p.ArtifactID {
			abortInFlightRelease(&next, fmt.Sprintf("node %s produced new artifact %s", p.RepoID, p.ArtifactID))
			propagateUpstreamChange(&next, p.RepoID, p.ArtifactID, p.DownstreamImpacts)
		}

	case EventNodeNeedsAttention:
		var p NodeNeedsAttentionPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: needs_attention for %s attempt %d", ErrStaleAttempt, p.RepoID, p.Attempt)
		}
		if p.ArtifactID != "" {
			node.ActiveArtifactID = p.ArtifactID
		}
		node.Status = StatusNeedsAttention
		node.ReverifyOnly = false
		node.AttentionReason = p.Reason
		effects = append(effects, Effect{Kind: EffectNotifyBlocked, RepoID: node.RepoID, Reason: p.Reason})

	case EventNodeReverifyFailed:
		var p NodeReverifyFailedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: reverify_failed for %s attempt %d", ErrStaleAttempt, p.RepoID, p.Attempt)
		}
		node.Status = StatusStale
		node.ReverifyOnly = false
		if p.Feedback != "" {
			node.ReviewFeedback = p.Feedback
		}

	case EventNodeBlocked:
		var p NodeBlockedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: blocked for %s attempt %d", ErrStaleAttempt, p.RepoID, p.Attempt)
		}
		node.Status = StatusBlocked
		node.ReverifyOnly = false
		node.GapReason = p.Reason
		effects = append(effects, Effect{Kind: EffectNotifyBlocked, RepoID: node.RepoID, Reason: p.Reason})

	case EventNodeFailed:
		var p NodeFailedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: failed for %s attempt %d", ErrStaleAttempt, p.RepoID, p.Attempt)
		}
		node.Status = StatusFailed
		node.ReverifyOnly = false
		node.FailReason = p.Reason

	case EventReviewApproved:
		var p ReviewApprovedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusNeedsAttention {
			return prev, nil, fmt.Errorf("%w: review_approved requires needs_attention, got %s", ErrInvalidTransition, node.Status)
		}
		if node.ActiveArtifactID == "" {
			return prev, nil, fmt.Errorf("%w: cannot approve node %s without active artifact", ErrInvalidTransition, p.RepoID)
		}
		if upstreamsDrifted(next, node) {
			node.Status = StatusReverifyRequired
		} else {
			node.Status = StatusVerified
			node.PendingImpact = nil
			node.AttentionReason = ""
			effects = append(effects, Effect{
				Kind:       EffectDeliverDraft,
				RepoID:     node.RepoID,
				Attempt:    node.Attempt,
				ArtifactID: node.ActiveArtifactID,
			})
		}

	case EventReviewRejected:
		var p ReviewRejectedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusNeedsAttention && node.Status != StatusVerified && node.Status != StatusReadyToMerge && node.Status != StatusFailed {
			return prev, nil, fmt.Errorf("%w: cannot reject node %s in status %s", ErrInvalidTransition, p.RepoID, node.Status)
		}
		abortInFlightRelease(&next, fmt.Sprintf("review rejected on %s", p.RepoID))
		node.Status = StatusStale
		node.ReviewFeedback = p.Feedback
		node.AttentionReason = ""
		node.FailReason = ""
		invalidateTransitiveReady(&next, p.RepoID)
		if next.Status == ChangeSetCompleted || next.Status == ChangeSetFailed {
			next.Status = ChangeSetActive
		}

	case EventGapResolved:
		var p GapResolvedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Status != StatusBlocked {
			return prev, nil, fmt.Errorf("%w: gap_resolved requires blocked, got %s", ErrInvalidTransition, node.Status)
		}
		node.Status = StatusStale
		node.GapReason = ""
		if p.Note != "" {
			node.ReviewFeedback = p.Note
		}
		if next.Status == ChangeSetFailed {
			next.Status = ChangeSetActive
		}

	case EventMainAdvanced:
		var p MainAdvancedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if p.NewBaseCommit == "" {
			return prev, nil, fmt.Errorf("%w: main_advanced requires new_base_commit", ErrInvalidTransition)
		}
		node.BaselineCommit = p.NewBaseCommit
		abortInFlightRelease(&next, fmt.Sprintf("main advanced on %s to %s", p.RepoID, p.NewBaseCommit))
		if node.Kind == KindAgentManaged && (node.Status == StatusVerified || node.Status == StatusReadyToMerge || node.Status == StatusNeedsAttention) {
			node.Status = StatusStale
			node.ReviewFeedback = fmt.Sprintf("base branch advanced to %s; re-verify and rebase required", p.NewBaseCommit)
		}
		// Any downstream already ready_to_merge must also drop out of ready_to_merge
		// if an upstream base moved.
		invalidateTransitiveReady(&next, p.RepoID)
		if next.Status == ChangeSetCompleted {
			next.Status = ChangeSetActive
		}

	case EventReleaseStarted:
		var p ReleaseStartedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if next.Release != nil && next.Release.InFlight {
			return prev, nil, fmt.Errorf("%w: release already in flight", ErrInvalidTransition)
		}
		if !AllReadyForRelease(next) {
			return prev, nil, fmt.Errorf("%w: not all nodes are verified for release", ErrInvalidTransition)
		}
		attempt := 1
		if next.Release != nil {
			attempt = next.Release.Attempt + 1
		}
		prevStatus := make(map[string]NodeStatus, len(next.Nodes))
		prevArtifacts := make(map[string]string, len(next.Nodes))
		prevPins := make(map[string]map[string]string, len(next.Nodes))
		for id, n := range next.Nodes {
			if n.Kind == KindAgentManaged {
				prevStatus[id] = n.Status
				prevArtifacts[id] = n.ActiveArtifactID
				pinsCopy := make(map[string]string, len(n.PinnedUpstreams))
				maps.Copy(pinsCopy, n.PinnedUpstreams)
				prevPins[id] = pinsCopy
				n.Status = StatusReleasing
			}
		}
		next.Status = ChangeSetReleasing
		next.Release = &ReleaseState{
			Attempt:           attempt,
			InFlight:          true,
			Version:           p.Version,
			PassedNodes:       map[string]bool{},
			ReleasedArtifacts: map[string]string{},
			PublishedVersions: map[string]string{},
			PreviousStatus:    prevStatus,
			PreviousArtifacts: prevArtifacts,
			PreviousPins:      prevPins,
		}

	case EventReleaseNodePassed:
		var p ReleaseNodePassedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if next.Release == nil || !next.Release.InFlight || next.Release.Attempt != p.ReleaseAttempt {
			return prev, nil, fmt.Errorf("%w: release_node_passed for attempt %d with no matching in-flight release", ErrStaleAttempt, p.ReleaseAttempt)
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Kind == KindAgentManaged && node.Status != StatusReleasing {
			return prev, nil, fmt.Errorf("%w: node %s is not in releasing status", ErrInvalidTransition, p.RepoID)
		}
		if p.ArtifactID == "" {
			return prev, nil, fmt.Errorf("%w: release_node_passed requires artifact_id", ErrInvalidTransition)
		}
		next.Release.PassedNodes[p.RepoID] = true
		next.Release.ReleasedArtifacts[p.RepoID] = p.ArtifactID
		if p.PublishedVersion != "" {
			next.Release.PublishedVersions[p.RepoID] = p.PublishedVersion
		}
		node.ActiveArtifactID = p.ArtifactID
		// Keep pinned upstreams aligned with released upstream artifacts.
		if node.PinnedUpstreams == nil {
			node.PinnedUpstreams = map[string]string{}
		}
		for _, dep := range node.Deps {
			if relArt, ok := next.Release.ReleasedArtifacts[dep]; ok {
				node.PinnedUpstreams[dep] = relArt
			} else if depNode, ok := next.Nodes[dep]; ok {
				node.PinnedUpstreams[dep] = depNode.ActiveArtifactID
			}
		}

	case EventReleaseFailed:
		var p ReleaseFailedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if next.Release == nil || !next.Release.InFlight || next.Release.Attempt != p.ReleaseAttempt {
			return prev, nil, fmt.Errorf("%w: release_failed for attempt %d with no matching in-flight release", ErrStaleAttempt, p.ReleaseAttempt)
		}
		abortInFlightRelease(&next, p.Reason)

	case EventReleaseCompleted:
		var p ReleaseCompletedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if next.Release == nil || !next.Release.InFlight || next.Release.Attempt != p.ReleaseAttempt {
			return prev, nil, fmt.Errorf("%w: release_completed for attempt %d with no matching in-flight release", ErrStaleAttempt, p.ReleaseAttempt)
		}
		for _, id := range next.TopoOrder {
			n := next.Nodes[id]
			if n.Kind == KindAgentManaged && !next.Release.PassedNodes[id] {
				return prev, nil, fmt.Errorf("%w: release_completed missing passed node %s", ErrInvalidTransition, id)
			}
		}
		if p.ContractMatrix != nil && !p.ContractMatrix.Passed {
			return prev, nil, fmt.Errorf("%w: cannot complete release with failed contract matrix", ErrInvalidTransition)
		}
		next.Release.InFlight = false
		next.ContractMatrix = cloneContractSummary(p.ContractMatrix)
		for _, id := range next.TopoOrder {
			n := next.Nodes[id]
			if n.Kind == KindAgentManaged {
				n.Status = StatusReadyToMerge
				effects = append(effects, Effect{
					Kind:       EffectDeliverReady,
					RepoID:     n.RepoID,
					Attempt:    n.Attempt,
					ArtifactID: n.ActiveArtifactID,
				})
			}
		}
		next.Status = ChangeSetCompleted

	case EventDeliveryRecorded:
		var p DeliveryRecordedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		rec := &PRRecord{
			Phase:      p.Phase,
			ID:         p.PRID,
			URL:        p.PRURL,
			Branch:     p.Branch,
			HeadSHA:    p.HeadSHA,
			ArtifactID: p.ArtifactID,
			UpdatedAt:  ev.Timestamp,
		}
		switch p.Phase {
		case "draft":
			node.DraftPR = rec
		case "ready":
			node.ReadyPR = rec
		default:
			return prev, nil, fmt.Errorf("%w: invalid delivery phase %q", ErrInvalidTransition, p.Phase)
		}

	case EventChangeSetCanceled:
		var p ChangeSetCanceledPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		abortInFlightRelease(&next, "changeset canceled")
		next.Status = ChangeSetCanceled
		next.CancelReason = p.Reason

	default:
		return prev, nil, fmt.Errorf("%w: unknown event type %q", ErrInvalidTransition, ev.Type)
	}

	return next, effects, nil
}

// Fold replays an ordered event slice from the zero State.
func Fold(events []Event) (State, error) {
	var state State
	for i, ev := range events {
		var err error
		state, _, err = Apply(state, ev)
		if err != nil {
			return State{}, fmt.Errorf("fold event %d (%s): %w", i+1, ev.Type, err)
		}
	}
	return state, nil
}

// ReadyNodes returns all AgentManaged nodes whose dependencies are currently
// satisfied (verified or ready_to_merge), preserving deterministic TopoOrder.
// There is no wave barrier: a node becomes ready as soon as its own direct
// dependencies complete.
func ReadyNodes(s State) []string {
	if s.Status != ChangeSetActive {
		return nil
	}
	var ready []string
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		if n.Status != StatusPending && n.Status != StatusStale && n.Status != StatusReverifyRequired {
			continue
		}
		if depsReady(s, n) {
			ready = append(ready, id)
		}
	}
	return ready
}

// AllReadyForRelease reports whether every node in the DAG is verified (or
// already ready_to_merge) with up-to-date upstream pins and zero blockers.
func AllReadyForRelease(s State) bool {
	if len(s.Nodes) == 0 || s.Status != ChangeSetActive {
		return false
	}
	hasAgentNode := false
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil {
			return false
		}
		if n.Kind == KindExternal {
			if n.Status != StatusVerified || n.ActiveArtifactID == "" {
				return false
			}
			continue
		}
		hasAgentNode = true
		if n.Status != StatusVerified && n.Status != StatusReadyToMerge {
			return false
		}
		if n.ActiveArtifactID == "" || upstreamsDrifted(s, n) {
			return false
		}
	}
	return hasAgentNode
}

// CheckInvariants validates core workflow safety invariants on s and returns
// a slice of violation messages (empty when all invariants hold).
func CheckInvariants(s State) []string {
	if s.ChangeSetID == "" {
		return nil
	}
	var violations []string

	// I2: Release atomicity — no node stuck in releasing when release is not in flight.
	inFlightRelease := s.Release != nil && s.Release.InFlight
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil {
			violations = append(violations, fmt.Sprintf("topo_order references missing node %s", id))
			continue
		}
		if !inFlightRelease && n.Status == StatusReleasing {
			violations = append(violations, fmt.Sprintf("I2: node %s stuck in releasing while no release is in flight", id))
		}
		// I3: Verified / ready_to_merge nodes must have an active artifact and attempt > 0 (for AgentManaged).
		if n.Status == StatusVerified || n.Status == StatusReadyToMerge {
			if n.ActiveArtifactID == "" {
				violations = append(violations, fmt.Sprintf("I3: node %s is %s with empty active_artifact_id", id, n.Status))
			}
			if n.Kind == KindAgentManaged && n.Attempt <= 0 {
				violations = append(violations, fmt.Sprintf("I3: agent node %s is %s with attempt=%d", id, n.Status, n.Attempt))
			}
		}
		// I1: Dependency & pinning consistency for verified / ready_to_merge agent nodes.
		if n.Kind == KindAgentManaged && (n.Status == StatusVerified || n.Status == StatusReadyToMerge) {
			for _, depID := range n.Deps {
				dep := s.Nodes[depID]
				if dep == nil {
					violations = append(violations, fmt.Sprintf("I1: node %s references missing dep %s", id, depID))
					continue
				}
				if dep.Status != StatusVerified && dep.Status != StatusReadyToMerge {
					violations = append(violations, fmt.Sprintf("I1: %s node %s depends on non-verified %s (%s)", n.Status, id, depID, dep.Status))
				}
				if pinned := n.PinnedUpstreams[depID]; pinned != dep.ActiveArtifactID {
					violations = append(violations, fmt.Sprintf("I1: %s node %s pinned %s=%q != active %q", n.Status, id, depID, pinned, dep.ActiveArtifactID))
				}
			}
		}
		// I4: ready_to_merge must have passed release verification.
		if n.Status == StatusReadyToMerge {
			if s.Release == nil || !s.Release.PassedNodes[id] {
				violations = append(violations, fmt.Sprintf("I4: node %s is ready_to_merge without release pass record", id))
			}
		}
	}

	// I5: Terminal completed state requires all AgentManaged nodes ready_to_merge.
	if s.Status == ChangeSetCompleted {
		for _, id := range s.TopoOrder {
			n := s.Nodes[id]
			if n.Kind == KindAgentManaged && n.Status != StatusReadyToMerge {
				violations = append(violations, fmt.Sprintf("I5: changeset completed but node %s has status %s", id, n.Status))
			}
		}
	}

	return violations
}

func depsReady(s State, n *NodeState) bool {
	for _, depID := range n.Deps {
		dep := s.Nodes[depID]
		if dep == nil {
			return false
		}
		if dep.Status != StatusVerified && dep.Status != StatusReadyToMerge {
			return false
		}
		if dep.ActiveArtifactID == "" {
			return false
		}
	}
	return true
}

func currentUpstreamPins(s State, n *NodeState) map[string]string {
	pins := make(map[string]string, len(n.Deps))
	for _, depID := range n.Deps {
		if dep, ok := s.Nodes[depID]; ok {
			pins[depID] = dep.ActiveArtifactID
		}
	}
	return pins
}

func upstreamsDrifted(s State, n *NodeState) bool {
	for _, depID := range n.Deps {
		dep := s.Nodes[depID]
		if dep == nil {
			return true
		}
		if dep.Status != StatusVerified && dep.Status != StatusReadyToMerge {
			return true
		}
		if n.PinnedUpstreams[depID] != dep.ActiveArtifactID {
			return true
		}
	}
	return false
}

func propagateUpstreamChange(s *State, upstreamID, newArtID string, impacts map[string]*ImpactSummary) {
	// Mark direct dependents first, and cascade ready_to_merge / verified
	// invalidation downstream in topological order so I1 always holds.
	affected := map[string]bool{upstreamID: true}
	for _, id := range s.TopoOrder {
		if id == upstreamID {
			continue
		}
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		direct := slices.Contains(n.Deps, upstreamID)
		transitive := false
		for _, depID := range n.Deps {
			if affected[depID] {
				transitive = true
				break
			}
		}
		if !direct && !transitive {
			continue
		}
		if direct && impacts != nil {
			if imp, ok := impacts[id]; ok && imp != nil {
				n.PendingImpact = cloneImpact(imp)
			}
		}
		if direct && n.PendingImpact == nil {
			n.PendingImpact = &ImpactSummary{
				UpstreamRepoID:     upstreamID,
				UpstreamArtifactID: newArtID,
			}
		}
		switch n.Status {
		case StatusVerified, StatusReadyToMerge, StatusNeedsAttention:
			n.Status = StatusReverifyRequired
			n.AttentionReason = ""
			affected[id] = true
		case StatusReverifyRequired, StatusStale, StatusPending:
			affected[id] = true
		}
	}
}

func invalidateTransitiveReady(s *State, rootID string) {
	affected := map[string]bool{rootID: true}
	for _, id := range s.TopoOrder {
		if id == rootID {
			continue
		}
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged {
			continue
		}
		for _, depID := range n.Deps {
			if affected[depID] {
				if n.Status == StatusReadyToMerge || n.Status == StatusVerified {
					n.Status = StatusReverifyRequired
				}
				affected[id] = true
				break
			}
		}
	}
}

func abortInFlightRelease(s *State, reason string) {
	if s.Release == nil || !s.Release.InFlight {
		return
	}
	s.Release.InFlight = false
	s.Release.LastError = reason
	for id, prev := range s.Release.PreviousStatus {
		if n, ok := s.Nodes[id]; ok && n.Status == StatusReleasing {
			n.Status = prev
			if art, ok := s.Release.PreviousArtifacts[id]; ok {
				n.ActiveArtifactID = art
			}
			if pins, ok := s.Release.PreviousPins[id]; ok {
				restored := make(map[string]string, len(pins))
				maps.Copy(restored, pins)
				n.PinnedUpstreams = restored
			}
		}
	}
	if s.Status == ChangeSetReleasing {
		s.Status = ChangeSetActive
	}
	// Clear maps from aborted release so I4 never mistakes an aborted pass for a completed release.
	maps.DeleteFunc(s.Release.PassedNodes, func(string, bool) bool { return true })
	maps.DeleteFunc(s.Release.ReleasedArtifacts, func(string, string) bool { return true })
}
