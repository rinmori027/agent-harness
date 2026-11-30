package verify

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// InvariantID identifies each of the six invariants in docs/distributed/SPEC.md.
type InvariantID string

const (
	InvariantI1 InvariantID = "I1" // Single writer & monotonic epoch
	InvariantI2 InvariantID = "I2" // Atomic commit & snapshot integrity
	InvariantI3 InvariantID = "I3" // Bounded external side-effect calls
	InvariantI4 InvariantID = "I4" // Global RPM sliding-window quota bound
	InvariantI5 InvariantID = "I5" // Liveness: all accepted tasks reach terminal state
	InvariantI6 InvariantID = "I6" // Liveness: bounded takeover latency
)

// CheckConfig parameterizes offline invariant checking.
type CheckConfig struct {
	RPMLimit          int
	RPMWindow         time.Duration // defaults to 60s
	LeaseTTL          time.Duration
	ClaimPollInterval time.Duration
	TakeoverSlack     time.Duration
}

// Violation describes one concrete breach of an invariant.
type Violation struct {
	Invariant InvariantID `json:"invariant"`
	TaskID    string      `json:"task_id,omitempty"`
	Detail    string      `json:"detail"`
}

// CheckMetrics summarizes quantitative metrics collected during invariant checks.
type CheckMetrics struct {
	TaskCount           int           `json:"task_count"`
	StepCount           int           `json:"step_count"`
	IntentCount         int           `json:"intent_count"`
	LLMRequestCount     int           `json:"llm_request_count"`
	DuplicateLLMCalls   int           `json:"duplicate_llm_calls"`
	PRCount             int           `json:"pr_count"`
	MaxSlidingWindowRPM int           `json:"max_sliding_window_rpm"`
	TakeoverCount       int           `json:"takeover_count"`
	TakeoverP50         time.Duration `json:"takeover_p50_ns"`
	TakeoverP99         time.Duration `json:"takeover_p99_ns"`
	TakeoverMax         time.Duration `json:"takeover_max_ns"`
}

// CheckReport is the complete offline verification outcome for I1-I6.
type CheckReport struct {
	Passed     bool                  `json:"passed"`
	ByID       map[InvariantID]bool  `json:"by_id"`
	Violations []Violation           `json:"violations,omitempty"`
	Metrics    CheckMetrics          `json:"metrics"`
}

// CheckInvariants evaluates I1 through I6 offline against RunEvidence.
func CheckInvariants(ev RunEvidence, cfg CheckConfig) CheckReport {
	if cfg.RPMWindow <= 0 {
		cfg.RPMWindow = 60 * time.Second
	}
	report := CheckReport{
		Passed: true,
		ByID: map[InvariantID]bool{
			InvariantI1: true,
			InvariantI2: true,
			InvariantI3: true,
			InvariantI4: true,
			InvariantI5: true,
			InvariantI6: true,
		},
		Metrics: CheckMetrics{
			TaskCount:       len(ev.Tasks),
			StepCount:       len(ev.StepLogs),
			IntentCount:     len(ev.Intents),
			LLMRequestCount: len(ev.LLMRequests),
			PRCount:         len(ev.PRRecords),
			TakeoverCount:   len(ev.Takeovers),
		},
	}
	addViolation := func(id InvariantID, taskID, detail string) {
		report.Passed = false
		report.ByID[id] = false
		report.Violations = append(report.Violations, Violation{
			Invariant: id,
			TaskID:    taskID,
			Detail:    detail,
		})
	}

	taskMap := make(map[string]TaskRecord, len(ev.Tasks))
	for _, t := range ev.Tasks {
		if _, dup := taskMap[t.ID]; dup {
			addViolation(InvariantI5, t.ID, "duplicate task row in tasks snapshot")
		}
		taskMap[t.ID] = t
	}

	checkI1(ev, taskMap, addViolation)
	checkI2(ev, addViolation)
	report.Metrics.DuplicateLLMCalls = checkI3(ev, taskMap, addViolation)
	report.Metrics.MaxSlidingWindowRPM = checkI4(ev, cfg, addViolation)
	checkI5(ev, taskMap, addViolation)
	report.Metrics.TakeoverP50, report.Metrics.TakeoverP99, report.Metrics.TakeoverMax = checkI6(ev, cfg, addViolation)

	return report
}

func checkI1(ev RunEvidence, taskMap map[string]TaskRecord, fail func(InvariantID, string, string)) {
	byTask := make(map[string][]StepLogRecord)
	for _, s := range ev.StepLogs {
		byTask[s.TaskID] = append(byTask[s.TaskID], s)
	}

	for taskID, steps := range byTask {
		// Detect duplicate (task_id, seq) explicitly before ordering.
		seenSeq := make(map[int]StepLogRecord, len(steps))
		for _, s := range steps {
			if s.Seq < 1 {
				fail(InvariantI1, taskID, fmt.Sprintf("invalid step seq %d", s.Seq))
				continue
			}
			if s.Epoch < 1 {
				fail(InvariantI1, taskID, fmt.Sprintf("invalid epoch %d at seq %d", s.Epoch, s.Seq))
			}
			if prev, dup := seenSeq[s.Seq]; dup {
				fail(InvariantI1, taskID, fmt.Sprintf("duplicate commit for seq %d (epochs %d and %d)", s.Seq, prev.Epoch, s.Epoch))
				continue
			}
			seenSeq[s.Seq] = s
		}

		// Build sorted unique slice by seq to check contiguity, epoch monotonicity, and hash chain.
		ordered := make([]StepLogRecord, 0, len(seenSeq))
		for _, s := range seenSeq {
			ordered = append(ordered, s)
		}
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].Seq < ordered[j].Seq })

		var prevEpoch int64
		var prevStepHash string
		for i, s := range ordered {
			wantSeq := i + 1
			if s.Seq != wantSeq {
				fail(InvariantI1, taskID, fmt.Sprintf("non-contiguous step sequence: expected %d, got %d", wantSeq, s.Seq))
			}
			if i > 0 && s.Epoch < prevEpoch {
				fail(InvariantI1, taskID, fmt.Sprintf("non-monotonic epoch at seq %d: %d < previous %d", s.Seq, s.Epoch, prevEpoch))
			}
			if s.Seq == 1 {
				if s.PrevHash != "" {
					fail(InvariantI1, taskID, fmt.Sprintf("seq 1 must have empty prev_hash, got %q", s.PrevHash))
				}
			} else if prevStepHash != "" && s.PrevHash != prevStepHash {
				fail(InvariantI1, taskID, fmt.Sprintf("broken prev_hash chain at seq %d: got %q, want %q", s.Seq, s.PrevHash, prevStepHash))
			}
			prevEpoch = s.Epoch
			prevStepHash = s.StepHash
		}

		if t, ok := taskMap[taskID]; ok && len(ordered) > 0 {
			last := ordered[len(ordered)-1]
			if t.LastSeq != last.Seq {
				fail(InvariantI1, taskID, fmt.Sprintf("tasks.last_seq (%d) disagrees with max step_log seq (%d)", t.LastSeq, last.Seq))
			}
			if last.Epoch > t.Epoch {
				fail(InvariantI1, taskID, fmt.Sprintf("step_log epoch (%d) exceeds tasks.epoch (%d)", last.Epoch, t.Epoch))
			}
		}
	}
}

func checkI2(ev RunEvidence, fail func(InvariantID, string, string)) {
	stepByKey := make(map[string]StepLogRecord, len(ev.StepLogs))
	for _, s := range ev.StepLogs {
		if s.SnapshotHash == "" {
			fail(InvariantI2, s.TaskID, fmt.Sprintf("step seq %d has empty snapshot_hash", s.Seq))
			continue
		}
		if ev.KnownSnapshots != nil && !ev.KnownSnapshots[s.SnapshotHash] {
			fail(InvariantI2, s.TaskID, fmt.Sprintf("step seq %d references missing snapshot %q", s.Seq, s.SnapshotHash))
		}
		stepByKey[fmt.Sprintf("%s#%d", s.TaskID, s.Seq)] = s
	}

	for _, wc := range ev.WorkspaceChecks {
		if !wc.SnapshotExists {
			fail(InvariantI2, wc.TaskID, fmt.Sprintf("restored snapshot missing at seq %d (%q)", wc.CommittedSeq, wc.CommittedHash))
		}
		if wc.CommittedHash == "" || wc.RestoredWorkspace != wc.CommittedHash {
			fail(InvariantI2, wc.TaskID, fmt.Sprintf("restored workspace hash %q != committed snapshot %q at seq %d", wc.RestoredWorkspace, wc.CommittedHash, wc.CommittedSeq))
		}
		if s, ok := stepByKey[fmt.Sprintf("%s#%d", wc.TaskID, wc.CommittedSeq)]; ok {
			if s.SnapshotHash != wc.CommittedHash {
				fail(InvariantI2, wc.TaskID, fmt.Sprintf("workspace check hash %q != step_log snapshot %q at seq %d", wc.CommittedHash, s.SnapshotHash, wc.CommittedSeq))
			}
		}
	}
}

type intentKey struct {
	taskID string
	seq    int
	kind   EffectKind
}

func checkI3(ev RunEvidence, taskMap map[string]TaskRecord, fail func(InvariantID, string, string)) int {
	byID := make(map[string]IntentRecord, len(ev.Intents))
	byTuple := make(map[intentKey]IntentRecord, len(ev.Intents))
	for _, in := range ev.Intents {
		key := intentKey{taskID: in.TaskID, seq: in.Seq, kind: in.EffectKind}
		if prev, dup := byTuple[key]; dup {
			fail(InvariantI3, in.TaskID, fmt.Sprintf("duplicate intent for (task=%s, seq=%d, effect=%s): %q and %q", in.TaskID, in.Seq, in.EffectKind, prev.ID, in.ID))
		} else {
			byTuple[key] = in
		}
		if in.ID != "" {
			if _, dup := byID[in.ID]; dup {
				fail(InvariantI3, in.TaskID, fmt.Sprintf("duplicate intent id %q", in.ID))
			}
			byID[in.ID] = in
		}
	}

	type intentEpochKey struct {
		intentKey string
		epoch     int64
	}
	llmCounts := make(map[string]int)
	llmIntentTask := make(map[string]string)
	llmPerEpoch := make(map[intentEpochKey]int)
	for _, req := range ev.LLMRequests {
		intent, ok := resolveIntent(req.IntentID, req.TaskID, req.StepSeq, EffectLLM, byID, byTuple)
		if !ok {
			fail(InvariantI3, req.TaskID, fmt.Sprintf("LLM request %q (seq=%d, epoch=%d) has no matching intent record", req.RequestID, req.StepSeq, req.Epoch))
			continue
		}
		if intent.Status == IntentCompleted && intent.CompletedAt != nil && req.ArrivedAt.After(*intent.CompletedAt) {
			fail(InvariantI3, req.TaskID, fmt.Sprintf("LLM request %q arrived at %s after intent %q already completed at %s", req.RequestID, req.ArrivedAt.Format(time.RFC3339Nano), intent.ID, intent.CompletedAt.Format(time.RFC3339Nano)))
		}
		intentMapKey := intent.ID
		if intentMapKey == "" {
			intentMapKey = fmt.Sprintf("%s#%d#%s", intent.TaskID, intent.Seq, intent.EffectKind)
		}
		llmIntentTask[intentMapKey] = intent.TaskID
		// HTTP 429 (rate-limited before execution) and HTTP 500 (server error)
		// do not execute the model side effect; count executed (200) and
		// crash-window ambiguous (0 / 504) calls toward the duplicate bound.
		if req.StatusCode != 429 && req.StatusCode != 500 {
			llmCounts[intentMapKey]++
			if req.Epoch > 0 {
				ek := intentEpochKey{intentKey: intentMapKey, epoch: req.Epoch}
				llmPerEpoch[ek]++
				if llmPerEpoch[ek] > 1 {
					fail(InvariantI3, intent.TaskID, fmt.Sprintf("intent %q triggered %d executed LLM calls within the same epoch %d (max 1 per epoch)", intentMapKey, llmPerEpoch[ek], req.Epoch))
				}
			}
		}
	}

	dupLLM := 0
	for id, cnt := range llmCounts {
		if cnt > 1 {
			dupLLM += cnt - 1
		}
		// Tight crash-window upper bound: 1 original attempt + at most 1 extra
		// call per owner_lost takeover (when task record is present; fallback 2).
		maxAllowed := 2
		taskID := llmIntentTask[id]
		if t, ok := taskMap[taskID]; ok {
			maxAllowed = 1 + t.OwnerLostCount
		}
		if cnt > maxAllowed {
			fail(InvariantI3, taskID, fmt.Sprintf("intent %q triggered %d executed LLM calls (max allowed %d = 1 + owner_lost_count)", id, cnt, maxAllowed))
		}
	}

	for _, att := range ev.PRCreates {
		intent, ok := resolveIntent(att.IntentID, att.TaskID, att.Seq, EffectSubmitPR, byID, byTuple)
		if !ok {
			fail(InvariantI3, att.TaskID, fmt.Sprintf("PR create attempt %q (branch=%q) has no matching intent record", att.AttemptID, att.Branch))
			continue
		}
		if intent.Status == IntentCompleted && intent.CompletedAt != nil && att.ArrivedAt.After(*intent.CompletedAt) {
			fail(InvariantI3, att.TaskID, fmt.Sprintf("PR create attempt %q arrived after intent %q already completed", att.AttemptID, intent.ID))
		}
	}

	prByBranch := make(map[string][]PRRecord)
	for _, pr := range ev.PRRecords {
		if pr.TaskID != "" && pr.Seq > 0 {
			wantBranch := PRBranchName(pr.TaskID, pr.Seq)
			if pr.Branch != wantBranch {
				fail(InvariantI3, pr.TaskID, fmt.Sprintf("PR %q branch %q does not match deterministic name %q", pr.ID, pr.Branch, wantBranch))
			}
		}
		prByBranch[pr.Branch] = append(prByBranch[pr.Branch], pr)
	}
	for branch, list := range prByBranch {
		if len(list) > 1 {
			fail(InvariantI3, list[0].TaskID, fmt.Sprintf("duplicate PRs created for branch %q: count=%d", branch, len(list)))
		}
	}

	return dupLLM
}

func resolveIntent(id, taskID string, seq int, kind EffectKind, byID map[string]IntentRecord, byTuple map[intentKey]IntentRecord) (IntentRecord, bool) {
	if id != "" {
		if in, ok := byID[id]; ok {
			return in, true
		}
	}
	if taskID != "" && seq > 0 {
		if in, ok := byTuple[intentKey{taskID: taskID, seq: seq, kind: kind}]; ok {
			return in, true
		}
	}
	return IntentRecord{}, false
}

func checkI4(ev RunEvidence, cfg CheckConfig, fail func(InvariantID, string, string)) int {
	if len(ev.LLMRequests) == 0 {
		return 0
	}
	times := make([]time.Time, len(ev.LLMRequests))
	for i, r := range ev.LLMRequests {
		times[i] = r.ArrivedAt
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })

	maxInWindow := 0
	left := 0
	var worstStart, worstEnd time.Time
	for right := 0; right < len(times); right++ {
		for left <= right && !times[right].Before(times[left].Add(cfg.RPMWindow)) {
			left++
		}
		count := right - left + 1
		if count > maxInWindow {
			maxInWindow = count
			worstStart = times[left]
			worstEnd = times[right]
		}
	}
	if cfg.RPMLimit > 0 && maxInWindow > cfg.RPMLimit {
		fail(InvariantI4, "", fmt.Sprintf("sliding %s window RPM=%d exceeded limit %d (window %s .. %s)",
			cfg.RPMWindow, maxInWindow, cfg.RPMLimit, worstStart.Format(time.RFC3339Nano), worstEnd.Format(time.RFC3339Nano)))
	}
	return maxInWindow
}

func checkI5(ev RunEvidence, taskMap map[string]TaskRecord, fail func(InvariantID, string, string)) {
	for _, t := range ev.Tasks {
		if !t.State.IsTerminal() {
			fail(InvariantI5, t.ID, fmt.Sprintf("task did not reach terminal state (state=%q)", t.State))
		}
	}
	for _, s := range ev.StepLogs {
		if _, ok := taskMap[s.TaskID]; !ok {
			fail(InvariantI5, s.TaskID, "step_log references task missing from tasks table")
		}
	}
}

func checkI6(ev RunEvidence, cfg CheckConfig, fail func(InvariantID, string, string)) (p50, p99, max time.Duration) {
	if len(ev.Takeovers) == 0 {
		return 0, 0, 0
	}
	latencies := make([]time.Duration, 0, len(ev.Takeovers))
	bound := cfg.LeaseTTL + cfg.ClaimPollInterval + cfg.TakeoverSlack
	for _, tk := range ev.Takeovers {
		if tk.NewEpoch <= tk.OldEpoch {
			fail(InvariantI6, tk.TaskID, fmt.Sprintf("takeover did not increment epoch: old=%d new=%d", tk.OldEpoch, tk.NewEpoch))
		}
		lat := tk.ReclaimedAt.Sub(tk.FaultAt)
		if lat < 0 {
			fail(InvariantI6, tk.TaskID, fmt.Sprintf("negative takeover latency %s (reclaimed before fault)", lat))
			continue
		}
		latencies = append(latencies, lat)
		if cfg.LeaseTTL > 0 && lat > bound {
			fail(InvariantI6, tk.TaskID, fmt.Sprintf("takeover latency %s exceeded bound %s (TTL=%s + poll=%s + slack=%s)",
				lat, bound, cfg.LeaseTTL, cfg.ClaimPollInterval, cfg.TakeoverSlack))
		}
	}
	if len(latencies) == 0 {
		return 0, 0, 0
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	return percentile(latencies, 0.50), percentile(latencies, 0.99), latencies[len(latencies)-1]
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
