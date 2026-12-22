package eval

import (
	"slices"
	"time"

	"github.com/secacy/agent-harness/internal/runtime"
	"github.com/secacy/agent-harness/internal/workflow"
)

// TimelineMetrics aggregates execution timeline, gate, impact-analysis, and
// repair/handoff round metrics derived from a ChangeSet event journal.
type TimelineMetrics struct {
	GateRuns              int                `json:"gate_runs"`
	GateDurationSeconds   float64            `json:"gate_duration_seconds"`
	CriticalPathSeconds   float64            `json:"critical_path_seconds"`
	NodeActiveSeconds     map[string]float64 `json:"node_active_seconds,omitempty"`
	DownstreamStartDelays map[string]float64 `json:"downstream_start_delays_seconds,omitempty"`
	AvgDownstreamDelaySec float64            `json:"avg_downstream_start_delay_seconds"`
	TotalNodeIdleSeconds  float64            `json:"total_node_idle_seconds"`
	ImpactAnalysisCount   int                `json:"impact_analysis_count,omitempty"`
	ImpactAnalysisSeconds float64            `json:"impact_analysis_seconds,omitempty"`
	EvidenceCheckCount    int                `json:"evidence_check_count,omitempty"`
	EvidenceCheckSeconds  float64            `json:"evidence_check_seconds,omitempty"`
	RepairRoundsByNode    map[string]int     `json:"repair_rounds_by_node,omitempty"`
	TotalRepairRounds     int                `json:"total_repair_rounds"`
	HandoffRepairRounds   int                `json:"handoff_repair_rounds"`
}

// ComputeTimelineMetrics derives timeline, gate, and repair-round metrics from
// a ChangeSet's committed journal events, final state, and coordinator timing stats.
func ComputeTimelineMetrics(events []workflow.Event, st workflow.State, timing runtime.TimingStats) TimelineMetrics {
	tm := TimelineMetrics{
		NodeActiveSeconds:     make(map[string]float64),
		DownstreamStartDelays: make(map[string]float64),
		RepairRoundsByNode:    make(map[string]int),
		ImpactAnalysisCount:   timing.ImpactAnalysisCount,
		ImpactAnalysisSeconds: timing.ImpactAnalysisDuration.Seconds(),
		EvidenceCheckCount:    timing.EvidenceCheckCount,
		EvidenceCheckSeconds:  timing.EvidenceCheckDuration.Seconds(),
	}

	var runStart, runEnd time.Time
	firstStart := make(map[string]time.Time)
	lastEnd := make(map[string]time.Time)
	activeStart := make(map[string]time.Time)
	activeDur := make(map[string]time.Duration)
	failed := map[string]workflow.NodeGateReportedPayload{}
	handoff := map[string]bool{}

	recordStart := func(repoID string, ts time.Time) {
		if runStart.IsZero() || ts.Before(runStart) {
			runStart = ts
		}
		if _, ok := firstStart[repoID]; !ok {
			firstStart[repoID] = ts
		}
		if _, active := activeStart[repoID]; !active {
			activeStart[repoID] = ts
		}
	}
	recordEnd := func(repoID string, ts time.Time) {
		if ts.After(runEnd) {
			runEnd = ts
		}
		if ts.After(lastEnd[repoID]) {
			lastEnd[repoID] = ts
		}
		if stTime, active := activeStart[repoID]; active {
			if d := ts.Sub(stTime); d > 0 {
				activeDur[repoID] += d
			}
			delete(activeStart, repoID)
		}
	}

	for _, ev := range events {
		switch ev.Type {
		case workflow.EventNodeStarted:
			var p workflow.NodeStartedPayload
			if ev.DecodePayload(&p) == nil {
				recordStart(p.RepoID, ev.Timestamp)
			}
		case workflow.EventUnitStarted:
			var p workflow.UnitStartedPayload
			if ev.DecodePayload(&p) == nil {
				members := workflow.UnitMembers(st, p.UnitID)
				if len(p.PinnedUpstreams) > 0 {
					members = nil
					for id := range p.PinnedUpstreams {
						members = append(members, id)
					}
				}
				for _, id := range members {
					recordStart(id, ev.Timestamp)
				}
			}
		case workflow.EventNodeGateReported:
			var p workflow.NodeGateReportedPayload
			if ev.DecodePayload(&p) == nil {
				tm.GateRuns++
				tm.GateDurationSeconds += float64(p.DurationMs) / 1000.0
				// Confirmation runs in round zero. Judge and repair gates can
				// report the same round, and a sibling can force an extra run.
				prev, ok := failed[p.RepoID]
				retry := ok && prev.Attempt == p.Attempt && prev.Round > 0 && prev.Round < p.Round
				if p.Round > 0 && (retry || handoff[p.RepoID]) {
					tm.RepairRoundsByNode[p.RepoID]++
					tm.TotalRepairRounds++
					if handoff[p.RepoID] {
						tm.HandoffRepairRounds++
						delete(handoff, p.RepoID)
					}
				}
				if p.Passed {
					delete(failed, p.RepoID)
					delete(handoff, p.RepoID)
				} else {
					failed[p.RepoID] = p
				}
			}
		case workflow.EventNodeReverifyFailed:
			var p workflow.NodeReverifyFailedPayload
			if ev.DecodePayload(&p) == nil {
				handoff[p.RepoID] = true
				recordEnd(p.RepoID, ev.Timestamp)
			}
		case workflow.EventNodeVerified:
			var p workflow.NodeVerifiedPayload
			if ev.DecodePayload(&p) == nil {
				recordEnd(p.RepoID, ev.Timestamp)
			}
		case workflow.EventNodeNeedsAttention:
			var p workflow.NodeNeedsAttentionPayload
			if ev.DecodePayload(&p) == nil {
				recordEnd(p.RepoID, ev.Timestamp)
			}
		case workflow.EventNodeBlocked:
			var p workflow.NodeBlockedPayload
			if ev.DecodePayload(&p) == nil {
				recordEnd(p.RepoID, ev.Timestamp)
			}
		case workflow.EventNodeFailed:
			var p workflow.NodeFailedPayload
			if ev.DecodePayload(&p) == nil {
				recordEnd(p.RepoID, ev.Timestamp)
			}
		case workflow.EventUnitCompleted:
			var p workflow.UnitCompletedPayload
			if ev.DecodePayload(&p) == nil {
				for _, m := range p.Members {
					if _, ok := failed[m.RepoID]; ok && m.Status == workflow.StatusStale {
						handoff[m.RepoID] = true
					}
					recordEnd(m.RepoID, ev.Timestamp)
				}
			}
		}
	}

	if !runStart.IsZero() && runEnd.After(runStart) {
		tm.CriticalPathSeconds = runEnd.Sub(runStart).Seconds()
	}

	var delaySum float64
	delayCount := 0
	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if n == nil || n.Kind != workflow.KindAgentManaged {
			continue
		}
		if d, ok := activeDur[id]; ok {
			tm.NodeActiveSeconds[id] = d.Seconds()
		}
		// Compute idle time from runStart to node's final completion minus active time.
		if !runStart.IsZero() && lastEnd[id].After(runStart) {
			span := lastEnd[id].Sub(runStart)
			if idle := span - activeDur[id]; idle > 0 {
				tm.TotalNodeIdleSeconds += idle.Seconds()
			}
		}
		// Downstream start delay relative to the latest starting agent-managed dependency.
		nodeStart, hasStart := firstStart[id]
		if !hasStart {
			continue
		}
		var latestDepStart time.Time
		hasAgentDep := false
		for _, depID := range n.Deps {
			dep := st.Nodes[depID]
			if dep == nil || dep.Kind != workflow.KindAgentManaged {
				continue
			}
			if ds, ok := firstStart[depID]; ok {
				hasAgentDep = true
				if ds.After(latestDepStart) {
					latestDepStart = ds
				}
			}
		}
		if hasAgentDep {
			delay := nodeStart.Sub(latestDepStart).Seconds()
			if delay < 0 {
				delay = 0
			}
			tm.DownstreamStartDelays[id] = delay
			delaySum += delay
			delayCount++
		}
	}
	if delayCount > 0 {
		tm.AvgDownstreamDelaySec = delaySum / float64(delayCount)
	}
	if len(tm.NodeActiveSeconds) == 0 {
		tm.NodeActiveSeconds = nil
	}
	if len(tm.DownstreamStartDelays) == 0 {
		tm.DownstreamStartDelays = nil
	}
	if len(tm.RepairRoundsByNode) == 0 {
		tm.RepairRoundsByNode = nil
	}
	return tm
}

// ComputeTimelineFromStateDir reads the committed journal snapshot in stateDir
// and computes TimelineMetrics.
func ComputeTimelineFromStateDir(stateDir string, st workflow.State, timing runtime.TimingStats) *TimelineMetrics {
	events, err := workflow.ReadJournalSnapshot(stateDir)
	if err != nil {
		return nil
	}
	tm := ComputeTimelineMetrics(events, st, timing)
	return &tm
}

// MedianFloat64 returns the median of a slice of floats (0 if empty).
func MedianFloat64(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := slices.Clone(xs)
	slices.Sort(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[mid]
	}
	return (cp[mid-1] + cp[mid]) / 2.0
}
