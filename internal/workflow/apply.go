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

// EffectKind identifies an in-process scheduling hint returned by Apply.
type EffectKind string

const (
	EffectRunNode EffectKind = "run_node"
)

// Effect is a declarative scheduling hint emitted by Apply.
type Effect struct {
	Kind    EffectKind `json:"kind"`
	RepoID  string     `json:"repo_id,omitempty"`
	Attempt int        `json:"attempt,omitempty"`
}

// Apply is the single pure state transition function for a ChangeSet.
// It never mutates prev, performs zero IO, and returns the next State.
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
			tDeps := slices.Clone(n.TransitiveDeps)
			if len(tDeps) == 0 {
				tDeps = slices.Clone(n.Deps)
			}
			next.Nodes[n.RepoID] = &NodeState{
				RepoID:           n.RepoID,
				Kind:             kind,
				Status:           status,
				Deps:             slices.Clone(n.Deps),
				TransitiveDeps:   tDeps,
				RuntimeDeps:      slices.Clone(n.RuntimeDeps),
				BaselineCommit:   n.BaselineCommit,
				BaselineArtifact: n.BaselineArtifact,
				ActiveArtifactID: n.InitialArtifact,
				PinnedUpstreams:  map[string]string{},
				Unit:             n.Unit,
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
		for _, id := range next.TopoOrder {
			next.Nodes[id].TransitiveDeps = computeTransitiveDeps(next, id)
		}
		if err := validateUnits(next); err != nil {
			return prev, nil, err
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
		node.BaselineCaptured = true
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
		prevArt := node.ActiveArtifactID
		changed := prevArt != p.ArtifactID
		node.ActiveArtifactID = p.ArtifactID
		node.Status = StatusVerified
		if changed {
			abortInFlightRelease(&next, fmt.Sprintf("upstream %s updated to %s", p.RepoID, p.ArtifactID))
			propagateUpstreamChange(&next, p.RepoID, prevArt, p.ArtifactID, p.DownstreamImpacts)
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
		if node.Unit != "" {
			return prev, nil, fmt.Errorf("%w: node %s belongs to work unit %s; start it with unit_started", ErrInvalidTransition, p.RepoID, node.Unit)
		}
		if node.Status != StatusPending && node.Status != StatusStale && node.Status != StatusReverifyRequired {
			return prev, nil, fmt.Errorf("%w: node %s cannot start from %s", ErrInvalidTransition, p.RepoID, node.Status)
		}
		if p.Attempt != node.Attempt+1 {
			return prev, nil, fmt.Errorf("%w: node %s start attempt %d expected %d", ErrStaleAttempt, p.RepoID, p.Attempt, node.Attempt+1)
		}
		var pinned map[string]string
		var basis map[string]SpecPin
		if p.Speculative {
			if p.ReverifyOnly || !UnitSpeculativeReady(next, p.RepoID) {
				return prev, nil, fmt.Errorf("%w: node %s cannot start speculatively", ErrInvalidTransition, p.RepoID)
			}
			pinned, basis, _ = startPins(next, node, nil, true)
		} else {
			if !depsReady(next, node) {
				return prev, nil, fmt.Errorf("%w: node %s has unready dependencies", ErrInvalidTransition, p.RepoID)
			}
			pinned = currentUpstreamPins(next, node)
		}
		for dep, art := range p.PinnedUpstreams {
			if pinned[dep] != art {
				return prev, nil, fmt.Errorf("%w: node %s pinned %s=%s does not match active %s", ErrInvalidTransition, p.RepoID, dep, art, pinned[dep])
			}
		}
		node.ReverifyOnly = !p.Speculative && (p.ReverifyOnly || node.Status == StatusReverifyRequired)
		node.Attempt = p.Attempt
		node.Status = StatusRunning
		node.CutoffPending = false
		node.PinnedUpstreams = pinned
		node.SpecBasis = basis
		node.Interface = nil
		if p.Speculative {
			speculationStats(&next).SpeculativeStarts++
		}
		// A checkpoint belongs to exactly one attempt: a new attempt must never
		// resume from a previous attempt's workspace or continuation (which may be
		// bound to different upstream pins or superseded review feedback).
		node.LastCheckpoint = nil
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
		if len(p.FeedbackLiterals) > 0 {
			node.FeedbackLiterals = cloneSortedUnique(append(node.FeedbackLiterals, p.FeedbackLiterals...))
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
		if err := checkNodeTerminal(node, p.Attempt, "verify"); err != nil {
			return prev, nil, err
		}
		if err := recordConfirmationImpacts(&next, node, p.ConfirmationImpacts); err != nil {
			return prev, nil, err
		}
		if err := applyVerified(&next, node, p.ArtifactID, p.APIDigest, p.DownstreamImpacts, p.FixedExamples, p.RiskTier, p.EvidenceBundleRef); err != nil {
			return prev, nil, err
		}
		if p.EvidenceCovered {
			invalidationStats(&next).EvidenceCovered++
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
		if err := checkNodeTerminal(node, p.Attempt, "needs_attention"); err != nil {
			return prev, nil, err
		}
		applyNeedsAttention(node, p.ArtifactID, p.Reason, p.RiskTier, p.EvidenceBundleRef)
		if p.EvidenceMissing {
			invalidationStats(&next).EvidenceMissing++
		}

	case EventNodeReverifyFailed:
		var p NodeReverifyFailedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if err := checkNodeTerminal(node, p.Attempt, "reverify_failed"); err != nil {
			return prev, nil, err
		}
		applyReverifyFailed(node, p.Feedback)

	case EventNodeBlocked:
		var p NodeBlockedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if err := checkNodeTerminal(node, p.Attempt, "blocked"); err != nil {
			return prev, nil, err
		}
		applyBlocked(node, p.Reason, p.GapKind)

	case EventNodeFailed:
		var p NodeFailedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if err := checkNodeTerminal(node, p.Attempt, "failed"); err != nil {
			return prev, nil, err
		}
		applyFailed(node, p.Reason)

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
		node.VerifiedFixedExamples = nil // Human approval has its own evidence.
		if upstreamsDrifted(next, node) {
			node.Status = StatusReverifyRequired
		} else {
			node.Status = StatusVerified
			node.PendingImpact = nil
			node.AttentionReason = ""
			node.VerifiedPins = maps.Clone(node.PinnedUpstreams)
			node.Cutoffs = nil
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
		// A work unit fails as a whole, so a retry decision on one member
		// re-opens its failed siblings too.
		for _, sib := range unitSiblings(next, node) {
			if sib.Status == StatusFailed {
				sib.Status = StatusStale
				sib.FailReason = ""
				sib.ReviewFeedback = p.Feedback
			}
		}
		invalidateTransitiveReady(&next, p.RepoID)
		if next.Status == ChangeSetCompleted {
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
		node.GapKind = ""
		if p.Note != "" {
			node.ReviewFeedback = p.Note
		}
		for _, sib := range unitSiblings(next, node) {
			if sib.Status == StatusBlocked {
				sib.Status = StatusStale
				sib.GapReason = ""
				sib.GapKind = ""
				if p.Note != "" {
					sib.ReviewFeedback = p.Note
				}
			}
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
			node.Status = StatusReverifyRequired
			node.ReviewFeedback = fmt.Sprintf("base branch advanced to %s; re-verify required", p.NewBaseCommit)
		}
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
			Attempt:            attempt,
			InFlight:           true,
			Version:            p.Version,
			PassedNodes:        map[string]bool{},
			ReleasedArtifacts:  map[string]string{},
			PublishedVersions:  map[string]string{},
			BaselineResolution: map[string]string{},
			PreviousStatus:     prevStatus,
			PreviousArtifacts:  prevArtifacts,
			PreviousPins:       prevPins,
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
		if p.BaselineResolution != "" {
			if next.Release.BaselineResolution == nil {
				next.Release.BaselineResolution = map[string]string{}
			}
			next.Release.BaselineResolution[p.RepoID] = p.BaselineResolution
		}
		node.ActiveArtifactID = p.ArtifactID
		if node.PinnedUpstreams == nil {
			node.PinnedUpstreams = map[string]string{}
		}
		for _, dep := range nodePinDeps(node) {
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
		if p.SpecEvidence != "" {
			n := next.Nodes[p.FailedRepoID]
			if n == nil || n.Kind != KindAgentManaged {
				return prev, nil, fmt.Errorf("%w: missing spec review target", ErrInvalidTransition)
			}
			n.LastGate = &GateSummary{Attempt: n.Attempt, FailedGates: []string{"spec"}, EvidenceRef: p.SpecEvidence, Feedback: p.Reason}
			if p.ManualReview {
				applyNeedsAttention(n, n.ActiveArtifactID, p.Reason, "", "")
			} else {
				n.Status = StatusStale
				n.ReviewFeedback = p.Reason
				n.ResumeWorkspaceCAS = n.ActiveArtifactID
				n.LastCheckpoint = nil
			}
			invalidateTransitiveReady(&next, n.RepoID)
		}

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
			}
		}
		next.Status = ChangeSetCompleted

	case EventContractFeedback:
		var p ContractFeedbackPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Kind != KindAgentManaged {
			return prev, nil, fmt.Errorf("%w: cannot feed contract failure to non-agent node %s", ErrInvalidTransition, p.RepoID)
		}
		if node.Status != StatusVerified && node.Status != StatusReadyToMerge {
			return prev, nil, fmt.Errorf("%w: contract feedback requires verified/ready node %s (got %s)", ErrInvalidTransition, p.RepoID, node.Status)
		}
		abortInFlightRelease(&next, fmt.Sprintf("contract feedback on %s (%s)", p.RepoID, p.Edge))
		node.Status = StatusStale
		node.ReviewFeedback = p.Feedback
		node.FailReason = ""
		node.LastCheckpoint = nil
		if node.ActiveArtifactID != "" {
			node.ResumeWorkspaceCAS = node.ActiveArtifactID
		}
		invalidateTransitiveReady(&next, p.RepoID)
		if next.Status == ChangeSetCompleted {
			next.Status = ChangeSetActive
		}

	case EventUnitsMerged:
		var p UnitsMergedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if err := applyUnitsMerged(&next, p); err != nil {
			return prev, nil, err
		}
	case EventUnitStarted:
		var p UnitStartedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if err := applyUnitStarted(&next, p); err != nil {
			return prev, nil, err
		}
		for _, id := range UnitMembers(next, p.UnitID) {
			effects = append(effects, Effect{Kind: EffectRunNode, RepoID: id, Attempt: p.Attempt})
		}

	case EventUnitCompleted:
		var p UnitCompletedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if err := applyUnitCompleted(&next, p); err != nil {
			return prev, nil, err
		}

	case EventInterfacePublished:
		var p InterfacePublishedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if err := applyInterfacePublished(&next, p); err != nil {
			return prev, nil, err
		}

	case EventModelCallAdmitted:
		var p ModelCallAdmittedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Kind != KindAgentManaged || node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: model call for %s attempt %d (current status=%s attempt=%d)", ErrStaleAttempt, p.RepoID, p.Attempt, node.Status, node.Attempt)
		}
		if next.ModelCalls == nil {
			next.ModelCalls = map[string]int{}
		}
		next.ModelCalls[p.RepoID]++

	case EventFeedbackExposed:
		var p FeedbackExposedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		node, ok := next.Nodes[p.RepoID]
		if !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if node.Kind != KindAgentManaged || node.Status != StatusRunning || node.Attempt != p.Attempt {
			return prev, nil, fmt.Errorf("%w: feedback_exposed for %s attempt %d (current status=%s attempt=%d)", ErrStaleAttempt, p.RepoID, p.Attempt, node.Status, node.Attempt)
		}
		if len(p.Examples) == 0 {
			return prev, nil, fmt.Errorf("%w: feedback_exposed requires at least one example", ErrInvalidTransition)
		}
		if next.FeedbackExposure == nil {
			next.FeedbackExposure = map[string]map[string]int{}
		}
		if next.FeedbackExposure[p.RepoID] == nil {
			next.FeedbackExposure[p.RepoID] = map[string]int{}
		}
		seen := make(map[string]bool, len(p.Examples))
		for _, ex := range p.Examples {
			if ex == "" || seen[ex] {
				continue
			}
			seen[ex] = true
			next.FeedbackExposure[p.RepoID][ex]++
		}

	case EventAuditSampled:
		var p AuditSampledPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if _, ok := next.Nodes[p.RepoID]; !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		if p.ArtifactID == "" {
			return prev, nil, fmt.Errorf("%w: audit_sampled requires artifact_id", ErrInvalidTransition)
		}
		next.Audits = append(next.Audits, AuditRecord{
			RepoID:     p.RepoID,
			ArtifactID: p.ArtifactID,
			RiskTier:   p.RiskTier,
			SampleRate: p.SampleRate,
			SampledAt:  ev.Timestamp,
		})

	case EventAuditRecorded:
		var p AuditRecordedPayload
		if err := ev.DecodePayload(&p); err != nil {
			return prev, nil, err
		}
		if _, ok := next.Nodes[p.RepoID]; !ok {
			return prev, nil, fmt.Errorf("%w: %s", ErrUnknownNode, p.RepoID)
		}
		updated := false
		for i := len(next.Audits) - 1; i >= 0; i-- {
			a := &next.Audits[i]
			if a.RepoID == p.RepoID && (p.ArtifactID == "" || a.ArtifactID == p.ArtifactID) && !a.Completed {
				a.Completed = true
				a.Auditor = p.Auditor
				a.Passed = p.Passed
				a.Note = p.Note
				a.RecordedAt = ev.Timestamp
				updated = true
				break
			}
		}
		if !updated {
			// Allow recording an ad-hoc audit even if not previously sampled.
			next.Audits = append(next.Audits, AuditRecord{
				RepoID:     p.RepoID,
				ArtifactID: p.ArtifactID,
				Completed:  true,
				Auditor:    p.Auditor,
				Passed:     p.Passed,
				Note:       p.Note,
				SampledAt:  ev.Timestamp,
				RecordedAt: ev.Timestamp,
			})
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

	// Fixed examples belong to the current verdict, unlike the lineage ledger.
	for _, node := range next.Nodes {
		if node.Status != StatusVerified && node.Status != StatusReadyToMerge && node.Status != StatusReleasing {
			node.VerifiedFixedExamples = nil
		}
	}
	settleSpeculation(&next)
	settleCutoffs(&next)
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
func ReadyNodes(s State) []string {
	if s.Status != ChangeSetActive {
		return nil
	}
	var ready []string
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged || n.Unit != "" {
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
// already ready_to_merge) with up-to-date transitive upstream pins and zero blockers.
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

	inFlightRelease := s.Release != nil && s.Release.InFlight
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil {
			violations = append(violations, fmt.Sprintf("topo_order references missing node %s", id))
			continue
		}
		// I2: Release atomicity.
		if !inFlightRelease && n.Status == StatusReleasing {
			violations = append(violations, fmt.Sprintf("I2: node %s stuck in releasing while no release is in flight", id))
		}
		// I3: Active artifact and monotonic attempt.
		if n.Status == StatusVerified || n.Status == StatusReadyToMerge {
			if n.ActiveArtifactID == "" {
				violations = append(violations, fmt.Sprintf("I3: node %s is %s with empty active_artifact_id", id, n.Status))
			}
			if n.Kind == KindAgentManaged && n.Attempt <= 0 {
				violations = append(violations, fmt.Sprintf("I3: agent node %s is %s with attempt=%d", id, n.Status, n.Attempt))
			}
		}
		// I1: Transitive dependency & pinning consistency.
		if n.Kind == KindAgentManaged && (n.Status == StatusVerified || n.Status == StatusReadyToMerge) {
			for _, depID := range nodePinDeps(n) {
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

	violations = append(violations, checkUnitInvariants(s)...)
	violations = append(violations, checkSpeculationInvariants(s)...)
	violations = append(violations, checkCutoffInvariants(s)...)
	violations = append(violations, checkLeakageLedgerInvariants(s)...)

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

func nodePinDeps(n *NodeState) []string {
	if len(n.TransitiveDeps) > 0 {
		return n.TransitiveDeps
	}
	return n.Deps
}

func computeTransitiveDeps(s State, repoID string) []string {
	visited := make(map[string]bool)
	queue := append([]string(nil), s.Nodes[repoID].Deps...)
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		if depNode, ok := s.Nodes[cur]; ok {
			queue = append(queue, depNode.Deps...)
		}
	}
	var out []string
	for _, id := range s.TopoOrder {
		if visited[id] {
			out = append(out, id)
		}
	}
	return out
}

func currentUpstreamPins(s State, n *NodeState) map[string]string {
	deps := nodePinDeps(n)
	pins := make(map[string]string, len(deps))
	for _, depID := range deps {
		if dep, ok := s.Nodes[depID]; ok {
			pins[depID] = dep.ActiveArtifactID
		}
	}
	return pins
}

func upstreamsDrifted(s State, n *NodeState) bool {
	for _, depID := range nodePinDeps(n) {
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

func invalidationStats(s *State) *InvalidationStats {
	if s.Invalidation == nil {
		s.Invalidation = &InvalidationStats{}
	}
	return s.Invalidation
}

func countGrade(s *State, g ImpactGrade) {
	switch g {
	case GradeNone:
		invalidationStats(s).GradeNone++
	case GradeAPI:
		invalidationStats(s).GradeAPI++
	case GradeBehavior:
		invalidationStats(s).GradeBehavior++
	case GradeUnknown:
		invalidationStats(s).GradeUnknown++
	}
}

// cutoffEligible reports whether verified node n may be re-pinned from
// prevArt to newArt of upstreamID without re-verification: its pin on the
// upstream is exactly the previous artifact, the impact was computed for this
// exact new artifact with grade none, and every other upstream it pins is
// final and unchanged.
func cutoffEligible(n *NodeState, upstreamID, prevArt, newArt string, imp *ImpactSummary) bool {
	if imp == nil || !imp.Cutoff || imp.Grade != GradeNone || imp.HasSemanticRisk {
		return false
	}
	if n.Status != StatusVerified && (n.Status != StatusReverifyRequired || !n.CutoffPending) {
		return false
	}
	return prevArt != "" && imp.UpstreamArtifactID == newArt && n.PinnedUpstreams[upstreamID] == prevArt && n.PendingImpact == nil
}

// pinsCurrent reports whether every pin of n names the final, active artifact
// of its upstream: nothing n was verified (or cut off) against has moved since.
func pinsCurrent(s *State, n *NodeState) bool {
	for _, dep := range nodePinDeps(n) {
		d := s.Nodes[dep]
		if !isFinal(d) || n.PinnedUpstreams[dep] != d.ActiveArtifactID {
			return false
		}
	}
	return true
}

// settleCutoffs restores deferred cutoffs whose upstreams settled without a
// further artifact change (post-step of Apply, like settleSpeculation).
func settleCutoffs(s *State) {
	for changed := true; changed; {
		changed = false
		for _, id := range s.TopoOrder {
			n := s.Nodes[id]
			if n == nil || n.Status != StatusReverifyRequired || !n.CutoffPending || n.PendingImpact != nil || n.VerifiedPins == nil {
				continue
			}
			if pinsCurrent(s, n) {
				n.Status = StatusVerified
				n.CutoffPending = false
				invalidationStats(s).EarlyCutoffs++
				changed = true
			}
		}
	}
}

// propagateUpstreamChange invalidates every agent node that pins upstreamID
// (directly or transitively) after it moved from prevArt to newArtID. With a
// graded impact of grade none (and Cutoff requested) a verified node is
// re-pinned in place (early cutoff, recorded for I9) instead of re-verified.
func propagateUpstreamChange(s *State, upstreamID, prevArt, newArtID string, impacts map[string]*ImpactSummary) {
	affected := map[string]bool{upstreamID: true}
	for _, id := range s.TopoOrder {
		if id == upstreamID {
			continue
		}
		n := s.Nodes[id]
		if n == nil {
			continue
		}
		direct := slices.Contains(n.Deps, upstreamID)
		transitive := n.Kind == KindAgentManaged && slices.Contains(nodePinDeps(n), upstreamID)
		for _, depID := range n.Deps {
			if affected[depID] {
				transitive = true
				break
			}
		}
		if !direct && !transitive {
			continue
		}
		// Propagate affected marker through External intermediate nodes!
		if n.Kind != KindAgentManaged {
			affected[id] = true
			continue
		}
		imp := impacts[id]
		if imp != nil {
			countGrade(s, imp.Grade)
		}
		if cutoffEligible(n, upstreamID, prevArt, newArtID, imp) {
			n.PinnedUpstreams[upstreamID] = newArtID
			n.Cutoffs = append(n.Cutoffs, CutoffRecord{EvidenceKind: "reachability", Upstream: upstreamID, From: prevArt, To: newArtID})
			if pinsCurrent(s, n) {
				if n.Status != StatusVerified {
					n.Status = StatusVerified
				}
				n.CutoffPending = false
				invalidationStats(s).EarlyCutoffs++
				continue // not affected: its artifact and verification stand
			}
			// Another upstream is still moving: wait for it without gates.
			n.Status = StatusReverifyRequired
			n.CutoffPending = true
			affected[id] = true
			continue
		}
		n.CutoffPending = false
		if imp != nil {
			n.PendingImpact = mergeImpact(n.PendingImpact, imp)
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
		case StatusReverifyRequired, StatusStale, StatusPending, StatusProvisional:
			affected[id] = true
		}
	}
}

// applySpeculativeImpacts records the impact of an upstream's FIRST final
// artifact on downstreams that speculated on its interface (their basis is the
// interface, so the stub-to-implementation change must be graded too).
func applySpeculativeImpacts(s *State, upstreamID string, impacts map[string]*ImpactSummary) {
	for id, imp := range impacts {
		n := s.Nodes[id]
		if n == nil || imp == nil {
			continue
		}
		if _, ok := n.SpecBasis[upstreamID]; !ok {
			continue
		}
		countGrade(s, imp.Grade)
		n.PendingImpact = mergeImpact(n.PendingImpact, imp)
	}
}

// checkCutoffInvariants enforces I9 "no silent re-pin": every pin of a
// verified node is either the pin its last verification was gated against or
// reached from it through a recorded chain of early cutoffs.
func checkCutoffInvariants(s State) []string {
	var violations []string
	for _, id := range s.TopoOrder {
		n := s.Nodes[id]
		if n == nil || n.Kind != KindAgentManaged || n.Status != StatusVerified || n.VerifiedPins == nil {
			continue
		}
		for _, dep := range nodePinDeps(n) {
			cur := n.VerifiedPins[dep]
			for _, rec := range n.Cutoffs {
				if rec.Upstream != dep {
					continue
				}
				if rec.EvidenceKind != "" && rec.EvidenceKind != "reachability" {
					violations = append(violations, fmt.Sprintf("I9: node %s cutoff requires reachability evidence", id))
				}
				if rec.From != cur {
					violations = append(violations, fmt.Sprintf("I9: node %s cutoff on %s from %q breaks the chain at %q", id, dep, rec.From, cur))
				}
				cur = rec.To
			}
			if cur != n.PinnedUpstreams[dep] {
				violations = append(violations, fmt.Sprintf("I9: verified node %s pins %s=%q that was neither gated nor cut off (gated %q)", id, dep, n.PinnedUpstreams[dep], n.VerifiedPins[dep]))
			}
		}
	}
	return violations
}

func invalidateTransitiveReady(s *State, rootID string) {
	affected := map[string]bool{rootID: true}
	for _, id := range s.TopoOrder {
		if id == rootID {
			continue
		}
		n := s.Nodes[id]
		if n == nil {
			continue
		}
		for _, depID := range n.Deps {
			if affected[depID] {
				affected[id] = true
				if n.Kind == KindAgentManaged && (n.Status == StatusReadyToMerge || n.Status == StatusVerified) {
					n.Status = StatusReverifyRequired
				}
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
	maps.DeleteFunc(s.Release.PassedNodes, func(string, bool) bool { return true })
	maps.DeleteFunc(s.Release.ReleasedArtifacts, func(string, string) bool { return true })
}

func recordConfirmationImpacts(s *State, n *NodeState, impacts []*ImpactSummary) error {
	for _, imp := range impacts {
		if imp == nil {
			return fmt.Errorf("%w: missing confirmation impact", ErrInvalidTransition)
		}
		id := imp.UpstreamRepoID
		pin, ok := n.SpecBasis[id]
		up := s.Nodes[id]
		if !ok || !isFinal(up) || pin.ArtifactID == up.ActiveArtifactID || imp.UpstreamArtifactID != up.ActiveArtifactID {
			return fmt.Errorf("%w: invalid confirmation impact for %s", ErrInvalidTransition, id)
		}
		countGrade(s, imp.Grade)
		n.PendingImpact = mergeImpact(n.PendingImpact, imp)
	}
	return nil
}
