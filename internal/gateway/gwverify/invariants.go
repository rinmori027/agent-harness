package gwverify

import (
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

// InvariantID identifies each gateway invariant in docs/distributed/llm-gateway-spec.md.
type InvariantID string

const (
	InvariantQ1 InvariantID = "Q1" // Per-quota-group sliding-window RPM bound
	InvariantQ2 InvariantID = "Q2" // Per-quota-group sliding-window ITPM bound
	InvariantQ3 InvariantID = "Q3" // Per-quota-group concurrency bound + bounded crash-slot TTL
	InvariantQ4 InvariantID = "Q4" // Outbound lease/epoch fencing at gateway
	InvariantQ5 InvariantID = "Q5" // No blind retry after ambiguous/executed upstream call
	InvariantQ6 InvariantID = "Q6" // Reservation conservation (no leaks, no double settle)
	InvariantL1 InvariantID = "L1" // Bounded short queue wait / explicit backoff directive
	InvariantL2 InvariantID = "L2" // Priority progress & no starvation for low-priority requests
)

// CheckConfig parameterizes offline Q1-Q6 and L1-L2 verification.
type CheckConfig struct {
	// DefaultWindow is used when a QuotaGroupLimits entry omits Window (defaults to 60s).
	DefaultWindow time.Duration
	// StaticLimits optionally supplies per-quota-group limits if GatewayEvidence.LimitHistory is empty.
	StaticLimits []QuotaGroupLimits
	// LimitDropGrace allows in-flight requests right after a dynamic limit step-down (GE2)
	// to drain before enforcing the lower bound strictly.
	LimitDropGrace time.Duration
	// UseEstimatedInputForQ2, when true, evaluates Q2 using EstimatedInputTokens
	// (fallback InputTokens if 0) to isolate tokenizer drift from algorithm bugs.
	UseEstimatedInputForQ2 bool
	// MaxConcurrencyLeaseTTL bounds the TTL of expired (leaked-on-crash) reservations (Q3/Q6).
	MaxConcurrencyLeaseTTL time.Duration
	// FencingDispatchSlack allows the millisecond gap between gateway MySQL PK
	// epoch check and upstream HTTP arrival (Q4). Defaults to 50ms.
	FencingDispatchSlack time.Duration
	// MaxQueueWait is the bounded short-queue limit enforced by L1 (e.g. 3s).
	MaxQueueWait time.Duration
	// QueueSlack allows minor timer scheduling jitter on top of MaxQueueWait.
	QueueSlack time.Duration
	// MaxLowPriorityWait bounds the maximum wait of dispatched low-priority (batch/ci) requests (L2).
	MaxLowPriorityWait time.Duration
	// MaxInteractiveP99Wait optionally bounds interactive P99 queue wait (L2).
	MaxInteractiveP99Wait time.Duration
	// RequireLowPriorityProgress, when true, fails L2 if batch/ci requests arrived
	// with positive deadline/budget yet 0 of them were ever dispatched.
	RequireLowPriorityProgress bool
}

// Violation describes one concrete breach of a gateway invariant.
type Violation struct {
	Invariant  InvariantID `json:"invariant"`
	QuotaGroup string      `json:"quota_group,omitempty"`
	TaskID     string      `json:"task_id,omitempty"`
	ResID      string      `json:"res_id,omitempty"`
	Detail     string      `json:"detail"`
}

// GroupMetrics summarizes per-quota-group utilization and peak usage.
type GroupMetrics struct {
	QuotaGroup         string  `json:"quota_group"`
	RequestCount       int     `json:"request_count"`
	Status200Count     int     `json:"status_200_count"`
	Status429Count     int     `json:"status_429_count"`
	OTPM429Count       int     `json:"otpm_429_count"`
	MaxSlidingRPM      int     `json:"max_sliding_rpm"`
	MaxSlidingITPM     int64   `json:"max_sliding_itpm"`
	MaxSlidingOTPM     int64   `json:"max_sliding_otpm"`
	OTPMOvershootRatio float64 `json:"otpm_overshoot_ratio"`
	MaxInFlight        int     `json:"max_in_flight"`
}

// PriorityMetrics summarizes queue wait latency and dispatch counts per priority class.
type PriorityMetrics struct {
	Priority        string        `json:"priority"`
	TotalCount      int           `json:"total_count"`
	DispatchedCount int           `json:"dispatched_count"`
	WaitP50         time.Duration `json:"wait_p50_ns"`
	WaitP99         time.Duration `json:"wait_p99_ns"`
	WaitMax         time.Duration `json:"wait_max_ns"`
}

// GatewayMetrics summarizes quantitative metrics collected across the run.
type GatewayMetrics struct {
	UpstreamRequestCount    int                        `json:"upstream_request_count"`
	GatewayRequestCount     int                        `json:"gateway_request_count"`
	ReservationCount        int                        `json:"reservation_count"`
	LeakedReservationCount  int                        `json:"leaked_reservation_count"`
	ExpiredReservationCount int                        `json:"expired_reservation_count"`
	FencedRejectionCount    int                        `json:"fenced_rejection_count"`
	DuplicateExecutedCalls  int                        `json:"duplicate_executed_calls"`
	Rate429                 float64                    `json:"rate_429"`
	MaxTokenizerUnderestPct float64                    `json:"max_tokenizer_underest_pct"`
	MaxTokenizerOverestPct  float64                    `json:"max_tokenizer_overest_pct"`
	QueueWaitP50            time.Duration              `json:"queue_wait_p50_ns"`
	QueueWaitP99            time.Duration              `json:"queue_wait_p99_ns"`
	QueueWaitMax            time.Duration              `json:"queue_wait_max_ns"`
	ByGroup                 map[string]GroupMetrics    `json:"by_group,omitempty"`
	ByPriority              map[string]PriorityMetrics `json:"by_priority,omitempty"`
}

// CheckReport is the complete offline verification outcome for Q1-Q6 and L1-L2.
type CheckReport struct {
	Passed     bool                 `json:"passed"`
	ByID       map[InvariantID]bool `json:"by_id"`
	Violations []Violation          `json:"violations,omitempty"`
	Metrics    GatewayMetrics       `json:"metrics"`
}

// CheckGatewayInvariants evaluates Q1-Q6 and L1-L2 offline against GatewayEvidence.
func CheckGatewayInvariants(ev GatewayEvidence, cfg CheckConfig) CheckReport {
	if cfg.DefaultWindow <= 0 {
		cfg.DefaultWindow = 60 * time.Second
	}
	if cfg.FencingDispatchSlack <= 0 {
		cfg.FencingDispatchSlack = 50 * time.Millisecond
	}

	report := CheckReport{
		Passed: true,
		ByID: map[InvariantID]bool{
			InvariantQ1: true,
			InvariantQ2: true,
			InvariantQ3: true,
			InvariantQ4: true,
			InvariantQ5: true,
			InvariantQ6: true,
			InvariantL1: true,
			InvariantL2: true,
		},
		Metrics: GatewayMetrics{
			UpstreamRequestCount: len(ev.UpstreamRequests),
			GatewayRequestCount:  len(ev.GatewayRequests),
			ReservationCount:     len(ev.Reservations),
			ByGroup:              make(map[string]GroupMetrics),
			ByPriority:           make(map[string]PriorityMetrics),
		},
	}

	fail := func(id InvariantID, group, taskID, resID, detail string) {
		report.Passed = false
		report.ByID[id] = false
		report.Violations = append(report.Violations, Violation{
			Invariant:  id,
			QuotaGroup: group,
			TaskID:     taskID,
			ResID:      resID,
			Detail:     detail,
		})
	}

	limitsByGroup := buildLimitSchedules(ev.LimitHistory, cfg.StaticLimits, cfg.DefaultWindow)

	checkQ1Q2Q3AndTokenMetrics(ev, limitsByGroup, cfg, &report.Metrics, fail)
	checkQ4(ev, cfg, &report.Metrics, fail)
	report.Metrics.DuplicateExecutedCalls = checkQ5(ev, fail)
	checkQ6(ev, cfg, &report.Metrics, fail)
	checkL1L2(ev, cfg, &report.Metrics, fail)

	return report
}

func buildLimitSchedules(history, static []QuotaGroupLimits, defaultWindow time.Duration) map[string][]QuotaGroupLimits {
	out := make(map[string][]QuotaGroupLimits)
	src := history
	if len(src) == 0 {
		src = static
	}
	for _, l := range src {
		if l.Window <= 0 {
			l.Window = defaultWindow
		}
		out[l.QuotaGroup] = append(out[l.QuotaGroup], l)
	}
	for g := range out {
		sort.Slice(out[g], func(i, j int) bool {
			return out[g][i].EffectiveFrom.Before(out[g][j].EffectiveFrom)
		})
	}
	return out
}

// effectiveLimitForWindow returns the maximum permitted limit over [winStart, winEnd]
// accounting for LimitDropGrace after any dynamic downward step.
func effectiveLimitForWindow(sched []QuotaGroupLimits, winStart, winEnd time.Time, grace time.Duration) (rpm int, itpm, otpm int64, maxConc int, window time.Duration, ok bool) {
	if len(sched) == 0 {
		return 0, 0, 0, 0, 0, false
	}
	window = sched[0].Window
	// Find active limit at winStart (with grace subtracted so a recent drop still allows old limit during grace).
	effectiveStart := winStart.Add(-grace)
	activeIdx := 0
	for i, s := range sched {
		if !s.EffectiveFrom.After(effectiveStart) {
			activeIdx = i
		}
	}
	rpm = sched[activeIdx].RPM
	itpm = sched[activeIdx].ITPM
	otpm = sched[activeIdx].OTPM
	maxConc = sched[activeIdx].MaxConcurrency
	window = sched[activeIdx].Window

	// If any newer schedule became effective before winEnd, take the max over the window
	// (step-up immediately allows more; step-down was already protected by grace).
	for i := activeIdx + 1; i < len(sched); i++ {
		if !sched[i].EffectiveFrom.After(winEnd) {
			if sched[i].RPM > rpm {
				rpm = sched[i].RPM
			}
			if sched[i].ITPM > itpm {
				itpm = sched[i].ITPM
			}
			if sched[i].OTPM > otpm {
				otpm = sched[i].OTPM
			}
			if sched[i].MaxConcurrency > maxConc {
				maxConc = sched[i].MaxConcurrency
			}
		}
	}
	return rpm, itpm, otpm, maxConc, window, true
}

func checkQ1Q2Q3AndTokenMetrics(
	ev GatewayEvidence,
	limitsByGroup map[string][]QuotaGroupLimits,
	cfg CheckConfig,
	metrics *GatewayMetrics,
	fail func(InvariantID, string, string, string, string),
) {
	byGroup := make(map[string][]UpstreamRequestRecord)
	total429 := 0
	for _, r := range ev.UpstreamRequests {
		g := r.QuotaGroup
		if g == "" {
			g = r.KeyID
		}
		if g == "" {
			g = "default"
		}
		byGroup[g] = append(byGroup[g], r)
		if r.StatusCode == 429 {
			total429++
		}
		if r.InputTokens > 0 && r.EstimatedInputTokens > 0 {
			diffPct := (float64(r.EstimatedInputTokens-r.InputTokens) / float64(r.InputTokens)) * 100.0
			if diffPct < 0 && -diffPct > metrics.MaxTokenizerUnderestPct {
				metrics.MaxTokenizerUnderestPct = -diffPct
			}
			if diffPct > 0 && diffPct > metrics.MaxTokenizerOverestPct {
				metrics.MaxTokenizerOverestPct = diffPct
			}
		}
	}
	if len(ev.UpstreamRequests) > 0 {
		metrics.Rate429 = float64(total429) / float64(len(ev.UpstreamRequests))
	}

	for group, reqs := range byGroup {
		sched := limitsByGroup[group]
		win := cfg.DefaultWindow
		if len(sched) > 0 && sched[0].Window > 0 {
			win = sched[0].Window
		}

		// Filter quota-relevant arrivals (exclude 401/402/403 auth/billing rejections).
		quotaReqs := make([]UpstreamRequestRecord, 0, len(reqs))
		gm := GroupMetrics{
			QuotaGroup:   group,
			RequestCount: len(reqs),
		}
		for _, r := range reqs {
			if r.StatusCode == 200 {
				gm.Status200Count++
			}
			if r.StatusCode == 429 {
				gm.Status429Count++
				if r.RejectedByDim == "otpm" {
					gm.OTPM429Count++
				}
			}
			if r.StatusCode == 401 || r.StatusCode == 402 || r.StatusCode == 403 {
				continue
			}
			quotaReqs = append(quotaReqs, r)
		}

		sort.Slice(quotaReqs, func(i, j int) bool {
			return quotaReqs[i].ArrivedAt.Before(quotaReqs[j].ArrivedAt)
		})

		// Q1 (RPM) & Q2 (ITPM) sliding window sweep.
		// Check the full stream AND each post-limit-drop regime (starting at EffectiveFrom + LimitDropGrace)
		// so requests arriving before a drop cannot mask an un-converged sub-window after the drop.
		var q1Violated, q2Violated bool
		evalSlidingQ1Q2 := func(slice []UpstreamRequestRecord, updatePeak bool) {
			left := 0
			var windowITPM int64
			for right := 0; right < len(slice); right++ {
				tok := slice[right].InputTokens
				if cfg.UseEstimatedInputForQ2 && slice[right].EstimatedInputTokens > 0 {
					tok = slice[right].EstimatedInputTokens
				}
				windowITPM += tok
				for left <= right && !slice[right].ArrivedAt.Before(slice[left].ArrivedAt.Add(win)) {
					ltok := slice[left].InputTokens
					if cfg.UseEstimatedInputForQ2 && slice[left].EstimatedInputTokens > 0 {
						ltok = slice[left].EstimatedInputTokens
					}
					windowITPM -= ltok
					left++
				}
				count := right - left + 1
				if updatePeak {
					if count > gm.MaxSlidingRPM {
						gm.MaxSlidingRPM = count
					}
					if windowITPM > gm.MaxSlidingITPM {
						gm.MaxSlidingITPM = windowITPM
					}
				}

				rpmLim, itpmLim, _, _, _, hasLim := effectiveLimitForWindow(sched, slice[left].ArrivedAt, slice[right].ArrivedAt, cfg.LimitDropGrace)
				if hasLim {
					if rpmLim > 0 && count > rpmLim && !q1Violated {
						q1Violated = true
						fail(InvariantQ1, group, "", "", fmt.Sprintf("sliding %s RPM=%d exceeded limit %d (%s .. %s)",
							win, count, rpmLim, slice[left].ArrivedAt.Format(time.RFC3339Nano), slice[right].ArrivedAt.Format(time.RFC3339Nano)))
					}
					if itpmLim > 0 && windowITPM > itpmLim && !q2Violated {
						q2Violated = true
						fail(InvariantQ2, group, "", "", fmt.Sprintf("sliding %s ITPM=%d exceeded limit %d (%s .. %s)",
							win, windowITPM, itpmLim, slice[left].ArrivedAt.Format(time.RFC3339Nano), slice[right].ArrivedAt.Format(time.RFC3339Nano)))
					}
				}
			}
		}

		evalSlidingQ1Q2(quotaReqs, true)
		for i := 1; i < len(sched); i++ {
			effAt := sched[i].EffectiveFrom.Add(cfg.LimitDropGrace)
			startIdx := sort.Search(len(quotaReqs), func(j int) bool {
				return !quotaReqs[j].ArrivedAt.Before(effAt)
			})
			if startIdx < len(quotaReqs) {
				evalSlidingQ1Q2(quotaReqs[startIdx:], false)
			}
		}

		// OTPM sliding window metric (continuous measurement, not a hard invariant).
		var otpmReqs []UpstreamRequestRecord
		for _, r := range quotaReqs {
			if r.OutputTokens > 0 {
				otpmReqs = append(otpmReqs, r)
			}
		}
		sort.Slice(otpmReqs, func(i, j int) bool {
			ti, tj := rCompletedOrArrived(otpmReqs[i]), rCompletedOrArrived(otpmReqs[j])
			return ti.Before(tj)
		})
		oLeft := 0
		var windowOTPM int64
		for oRight := 0; oRight < len(otpmReqs); oRight++ {
			tRight := rCompletedOrArrived(otpmReqs[oRight])
			windowOTPM += otpmReqs[oRight].OutputTokens
			for oLeft <= oRight && !tRight.Before(rCompletedOrArrived(otpmReqs[oLeft]).Add(win)) {
				windowOTPM -= otpmReqs[oLeft].OutputTokens
				oLeft++
			}
			if windowOTPM > gm.MaxSlidingOTPM {
				gm.MaxSlidingOTPM = windowOTPM
			}
			_, _, otpmLim, _, _, hasLim := effectiveLimitForWindow(sched, rCompletedOrArrived(otpmReqs[oLeft]), tRight, cfg.LimitDropGrace)
			if hasLim && otpmLim > 0 && windowOTPM > otpmLim {
				ratio := float64(windowOTPM-otpmLim) / float64(otpmLim)
				if ratio > gm.OTPMOvershootRatio {
					gm.OTPMOvershootRatio = ratio
				}
			}
		}

		// Q3: exact sweep-line concurrency check over [ArrivedAt, CompletedAt] + live upstream InFlightAtArrival.
		type concEvent struct {
			ts    time.Time
			delta int
			reqID string
		}
		events := make([]concEvent, 0, len(quotaReqs)*2)
		q3Violated := false
		for _, r := range quotaReqs {
			_, _, _, maxConc, _, hasLim := effectiveLimitForWindow(sched, r.ArrivedAt, r.ArrivedAt, cfg.LimitDropGrace)
			if r.InFlightAtArrival > gm.MaxInFlight {
				gm.MaxInFlight = r.InFlightAtArrival
			}
			if hasLim && maxConc > 0 {
				if r.StatusCode == 429 && r.RejectedByDim == "concurrency" && !q3Violated {
					q3Violated = true
					fail(InvariantQ3, group, r.TaskID, r.ResID, fmt.Sprintf("request %q rejected by upstream concurrency limit %d at %s",
						r.RequestID, maxConc, r.ArrivedAt.Format(time.RFC3339Nano)))
				}
				if r.InFlightAtArrival > maxConc && !q3Violated {
					q3Violated = true
					fail(InvariantQ3, group, r.TaskID, r.ResID, fmt.Sprintf("live in-flight=%d exceeded concurrency limit %d at request %q",
						r.InFlightAtArrival, maxConc, r.RequestID))
				}
			}
			// Include active executed/ambiguous/in-flight requests in interval sweep.
			if r.StatusCode == 429 || r.StatusCode == 503 {
				continue
			}
			end := r.CompletedAt
			if end.IsZero() || end.Before(r.ArrivedAt) {
				if r.Latency > 0 {
					end = r.ArrivedAt.Add(r.Latency)
				} else {
					end = r.ArrivedAt.Add(time.Nanosecond)
				}
			}
			events = append(events,
				concEvent{ts: r.ArrivedAt, delta: +1, reqID: r.RequestID},
				concEvent{ts: end, delta: -1, reqID: r.RequestID},
			)
		}
		sort.Slice(events, func(i, j int) bool {
			if !events[i].ts.Equal(events[j].ts) {
				return events[i].ts.Before(events[j].ts)
			}
			// Process completions (-1) before new arrivals (+1) at the exact same timestamp.
			return events[i].delta < events[j].delta
		})
		cur := 0
		for _, ev := range events {
			cur += ev.delta
			if cur > gm.MaxInFlight {
				gm.MaxInFlight = cur
			}
			if ev.delta > 0 && !q3Violated {
				_, _, _, maxConc, _, hasLim := effectiveLimitForWindow(sched, ev.ts, ev.ts, cfg.LimitDropGrace)
				if hasLim && maxConc > 0 && cur > maxConc {
					q3Violated = true
					fail(InvariantQ3, group, "", "", fmt.Sprintf("sweep-line concurrency=%d exceeded limit %d at %s (request %q)",
						cur, maxConc, ev.ts.Format(time.RFC3339Nano), ev.reqID))
				}
			}
		}

		metrics.ByGroup[group] = gm
	}
}

func rCompletedOrArrived(r UpstreamRequestRecord) time.Time {
	if !r.CompletedAt.IsZero() {
		return r.CompletedAt
	}
	return r.ArrivedAt
}

func checkQ4(
	ev GatewayEvidence,
	cfg CheckConfig,
	metrics *GatewayMetrics,
	fail func(InvariantID, string, string, string, string),
) {
	// Index lease snapshots by TaskID.
	leasesByTask := make(map[string][]LeaseSnapshot)
	for _, ls := range ev.LeaseSnapshots {
		leasesByTask[ls.TaskID] = append(leasesByTask[ls.TaskID], ls)
	}
	tasksByID := make(map[string]verify.TaskRecord, len(ev.Tasks))
	for _, t := range ev.Tasks {
		tasksByID[t.ID] = t
	}
	intentsByID := make(map[string]verify.IntentRecord, len(ev.Intents))
	for _, in := range ev.Intents {
		if in.ID != "" {
			intentsByID[in.ID] = in
		}
	}

	// Count gateway fenced rejections and ensure fenced requests never dispatched upstream.
	fencedKey := make(map[string]GatewayRequestRecord)
	for _, gr := range ev.GatewayRequests {
		if gr.Fenced {
			metrics.FencedRejectionCount++
			if gr.StatusCode != 409 {
				fail(InvariantQ4, "", gr.TaskID, "", fmt.Sprintf("fenced gateway request %q returned status %d instead of 409", gr.RequestID, gr.StatusCode))
			}
			if gr.DispatchedAt != nil {
				fail(InvariantQ4, "", gr.TaskID, "", fmt.Sprintf("fenced gateway request %q still recorded DispatchedAt", gr.RequestID))
			}
			if gr.TaskID != "" && gr.Epoch > 0 {
				fencedKey[fmt.Sprintf("%s#%d#%s", gr.TaskID, gr.Epoch, gr.IntentID)] = gr
			}
		}
	}

	slack := cfg.FencingDispatchSlack
	for _, up := range ev.UpstreamRequests {
		if up.TaskID == "" {
			continue
		}
		if up.Epoch <= 0 {
			fail(InvariantQ4, up.QuotaGroup, up.TaskID, up.ResID, fmt.Sprintf("upstream request %q has non-positive epoch %d", up.RequestID, up.Epoch))
			continue
		}

		// 1. Check against lease snapshots if provided for this task.
		if snaps, ok := leasesByTask[up.TaskID]; ok && len(snaps) > 0 {
			valid := false
			for _, s := range snaps {
				if s.Epoch == up.Epoch && s.State == verify.TaskLeased &&
					!up.ArrivedAt.Before(s.ValidFrom.Add(-slack)) &&
					!up.ArrivedAt.After(s.ValidUntil.Add(slack)) {
					valid = true
					break
				}
			}
			if !valid {
				fail(InvariantQ4, up.QuotaGroup, up.TaskID, up.ResID, fmt.Sprintf("upstream request %q (epoch=%d) arrived at %s outside any valid leased snapshot for task %q",
					up.RequestID, up.Epoch, up.ArrivedAt.Format(time.RFC3339Nano), up.TaskID))
			}
		}

		// 2. Check against terminal task FinishedAt.
		if t, ok := tasksByID[up.TaskID]; ok {
			if t.FinishedAt != nil && up.ArrivedAt.After(t.FinishedAt.Add(slack)) {
				fail(InvariantQ4, up.QuotaGroup, up.TaskID, up.ResID, fmt.Sprintf("upstream request %q (epoch=%d) arrived at %s after task finished at %s",
					up.RequestID, up.Epoch, up.ArrivedAt.Format(time.RFC3339Nano), t.FinishedAt.Format(time.RFC3339Nano)))
			}
		}

		// 3. Check against intent completion time.
		if up.IntentID != "" {
			if in, ok := intentsByID[up.IntentID]; ok {
				if in.Status == verify.IntentCompleted && in.CompletedAt != nil && up.ArrivedAt.After(in.CompletedAt.Add(slack)) {
					fail(InvariantQ4, up.QuotaGroup, up.TaskID, up.ResID, fmt.Sprintf("upstream request %q arrived at %s after intent %q completed at %s",
						up.RequestID, up.ArrivedAt.Format(time.RFC3339Nano), in.ID, in.CompletedAt.Format(time.RFC3339Nano)))
				}
			}
		}
	}
	_ = fencedKey
}

func checkQ5(
	ev GatewayEvidence,
	fail func(InvariantID, string, string, string, string),
) int {
	taskMap := make(map[string]verify.TaskRecord, len(ev.Tasks))
	for _, t := range ev.Tasks {
		taskMap[t.ID] = t
	}

	// Group upstream requests by logical intent key (IntentID or TaskID#StepSeq).
	type reqList []UpstreamRequestRecord
	byIntent := make(map[string]reqList)
	for _, r := range ev.UpstreamRequests {
		key := r.IntentID
		if key == "" && r.TaskID != "" && r.StepSeq > 0 {
			key = fmt.Sprintf("%s#%d", r.TaskID, r.StepSeq)
		}
		if key == "" {
			continue
		}
		byIntent[key] = append(byIntent[key], r)
	}

	dupCount := 0
	for intentKey, list := range byIntent {
		sort.Slice(list, func(i, j int) bool {
			return list[i].ArrivedAt.Before(list[j].ArrivedAt)
		})

		totalExecuted := 0
		perEpochExecuted := make(map[int64]int)
		ambiguousSeenInEpoch := make(map[int64]string)
		taskID := list[0].TaskID

		for _, r := range list {
			// Check whether a retry occurred AFTER an ambiguous/EOF call in the same epoch.
			if prevReqID, hadAmbig := ambiguousSeenInEpoch[r.Epoch]; hadAmbig {
				fail(InvariantQ5, r.QuotaGroup, r.TaskID, r.ResID, fmt.Sprintf("blind retry detected for intent %q epoch %d: request %q arrived after ambiguous upstream call %q",
					intentKey, r.Epoch, r.RequestID, prevReqID))
			}

			// Executed or ambiguous outcomes: 200 OK, 0 (EOF drop_after_process), 504 (read timeout).
			// Provably unprocessed rejections (429, 503, 401, 402, 403, 500) are eligible for safe retry / key failover.
			isExecutedOrAmbiguous := r.StatusCode == 200 || r.StatusCode == 0 || r.StatusCode == 504
			if isExecutedOrAmbiguous {
				totalExecuted++
				perEpochExecuted[r.Epoch]++
				if perEpochExecuted[r.Epoch] > 1 {
					fail(InvariantQ5, r.QuotaGroup, r.TaskID, r.ResID, fmt.Sprintf("intent %q epoch %d had %d executed/ambiguous upstream calls (max 1 per epoch)",
						intentKey, r.Epoch, perEpochExecuted[r.Epoch]))
				}
			}
			if r.StatusCode == 0 || r.StatusCode == 504 {
				ambiguousSeenInEpoch[r.Epoch] = r.RequestID
			}
		}

		if totalExecuted > 1 {
			dupCount += totalExecuted - 1
		}
		maxAllowed := 1
		if t, ok := taskMap[taskID]; ok {
			maxAllowed = 1 + t.OwnerLostCount
		} else if len(perEpochExecuted) > 1 {
			// Without a task snapshot, allow at most 1 call per distinct epoch observed.
			maxAllowed = len(perEpochExecuted)
		}
		if totalExecuted > maxAllowed {
			fail(InvariantQ5, "", taskID, "", fmt.Sprintf("intent %q triggered %d executed/ambiguous calls (max allowed %d)",
				intentKey, totalExecuted, maxAllowed))
		}
	}

	return dupCount
}

func checkQ6(
	ev GatewayEvidence,
	cfg CheckConfig,
	metrics *GatewayMetrics,
	fail func(InvariantID, string, string, string, string),
) {
	runEnd := ev.RunEnd
	if runEnd.IsZero() {
		for _, r := range ev.UpstreamRequests {
			if r.CompletedAt.After(runEnd) {
				runEnd = r.CompletedAt
			}
			if r.ArrivedAt.After(runEnd) {
				runEnd = r.ArrivedAt
			}
		}
		for _, res := range ev.Reservations {
			if res.SettledAt != nil && res.SettledAt.After(runEnd) {
				runEnd = *res.SettledAt
			}
			if res.ExpiredAt != nil && res.ExpiredAt.After(runEnd) {
				runEnd = *res.ExpiredAt
			}
			if res.ReservedAt.After(runEnd) {
				runEnd = res.ReservedAt
			}
		}
	}

	// Map ResID -> latest upstream completion time to detect premature TTL expiry during long inference (GE5).
	upstreamEndByRes := make(map[string]time.Time)
	for _, up := range ev.UpstreamRequests {
		if up.ResID == "" {
			continue
		}
		end := rCompletedOrArrived(up)
		if prev, ok := upstreamEndByRes[up.ResID]; !ok || end.After(prev) {
			upstreamEndByRes[up.ResID] = end
		}
	}

	seen := make(map[string]bool, len(ev.Reservations))
	for _, res := range ev.Reservations {
		if res.ResID == "" {
			fail(InvariantQ6, res.QuotaGroup, "", "", "reservation record has empty res_id")
			continue
		}
		if seen[res.ResID] {
			fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("duplicate reservation id %q", res.ResID))
			continue
		}
		seen[res.ResID] = true

		if res.TTL <= 0 {
			fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q has non-positive TTL (%s): permanent leak risk on crash", res.ResID, res.TTL))
		}
		if cfg.MaxConcurrencyLeaseTTL > 0 && res.TTL > cfg.MaxConcurrencyLeaseTTL {
			fail(InvariantQ3, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q TTL (%s) exceeds MaxConcurrencyLeaseTTL (%s)", res.ResID, res.TTL, cfg.MaxConcurrencyLeaseTTL))
		}
		if res.SettlementCount > 1 {
			fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q double-settled (settlement_count=%d)", res.ResID, res.SettlementCount))
		}

		isSettled := res.SettledAt != nil || res.SettlementCount > 0
		isExpired := res.SettlementKind == "expired" || res.ExpiredAt != nil

		if isSettled {
			if res.SettlementCount == 0 {
				fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q has SettledAt set but settlement_count=0", res.ResID))
			}
			if res.SettledAt != nil && res.SettledAt.Before(res.ReservedAt) {
				fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q settled before reserved", res.ResID))
			}
			if res.SettlementKind == "" {
				fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q settled without settlement_kind", res.ResID))
			}
			if isExpired && res.SettlementKind != "expired" {
				fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q both expired and settled (%q)", res.ResID, res.SettlementKind))
			}
			continue
		}

		if isExpired {
			metrics.ExpiredReservationCount++
			expAt := res.ReservedAt.Add(res.TTL)
			if res.ExpiredAt != nil {
				expAt = *res.ExpiredAt
			}
			// Premature expiration while upstream inference was still running (GE5 no-watchdog bug).
			if upEnd, ok := upstreamEndByRes[res.ResID]; ok && expAt.Before(upEnd) {
				fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q expired prematurely at %s while upstream request ran until %s (missing watchdog renewal)",
					res.ResID, expAt.Format(time.RFC3339Nano), upEnd.Format(time.RFC3339Nano)))
			}
			continue
		}

		// Neither settled nor explicitly expired: check whether it expired naturally by RunEnd.
		if res.TTL > 0 && !runEnd.IsZero() && !res.ReservedAt.Add(res.TTL).After(runEnd) {
			metrics.ExpiredReservationCount++
			if upEnd, ok := upstreamEndByRes[res.ResID]; ok && res.ReservedAt.Add(res.TTL).Before(upEnd) {
				fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q TTL expired at %s before upstream completed at %s",
					res.ResID, res.ReservedAt.Add(res.TTL).Format(time.RFC3339Nano), upEnd.Format(time.RFC3339Nano)))
			}
			continue
		}

		// Unsettled and still active past run end -> leaked reservation!
		metrics.LeakedReservationCount++
		fail(InvariantQ6, res.QuotaGroup, "", res.ResID, fmt.Sprintf("reservation %q leaked (unsettled and not expired by run_end %s)", res.ResID, runEnd.Format(time.RFC3339Nano)))
	}
}

func checkL1L2(
	ev GatewayEvidence,
	cfg CheckConfig,
	metrics *GatewayMetrics,
	fail func(InvariantID, string, string, string, string),
) {
	if len(ev.GatewayRequests) == 0 {
		return
	}

	allWaits := make([]time.Duration, 0, len(ev.GatewayRequests))
	waitsByPriority := make(map[string][]time.Duration)
	totalByPriority := make(map[string]int)
	dispatchedByPriority := make(map[string]int)

	maxQueueBound := cfg.MaxQueueWait + cfg.QueueSlack

	for _, gr := range ev.GatewayRequests {
		wait := gr.QueueWait
		if wait == 0 && gr.DispatchedAt != nil && !gr.ArrivedAt.IsZero() {
			wait = gr.DispatchedAt.Sub(gr.ArrivedAt)
		}
		if wait < 0 {
			fail(InvariantL1, "", gr.TaskID, "", fmt.Sprintf("gateway request %q has negative queue wait %s", gr.RequestID, wait))
			continue
		}
		allWaits = append(allWaits, wait)

		if cfg.MaxQueueWait > 0 && wait > maxQueueBound {
			fail(InvariantL1, "", gr.TaskID, "", fmt.Sprintf("gateway request %q queue wait %s exceeded bounded queue limit %s (max=%s + slack=%s)",
				gr.RequestID, wait, maxQueueBound, cfg.MaxQueueWait, cfg.QueueSlack))
		}
		// If rejected with 429 due to backpressure/queue limit (not fenced), require explicit RetryAfter > 0.
		if gr.StatusCode == 429 && !gr.Fenced && gr.DispatchedAt == nil && gr.RetryAfter <= 0 {
			fail(InvariantL1, "", gr.TaskID, "", fmt.Sprintf("gateway request %q rejected with 429 without explicit retry_after backoff", gr.RequestID))
		}

		prio := gr.Priority
		if prio == "" {
			prio = PriorityBatch
		}
		totalByPriority[prio]++
		if gr.DispatchedAt != nil {
			dispatchedByPriority[prio]++
			waitsByPriority[prio] = append(waitsByPriority[prio], wait)
		}
	}

	if len(allWaits) > 0 {
		sort.Slice(allWaits, func(i, j int) bool { return allWaits[i] < allWaits[j] })
		metrics.QueueWaitP50 = percentileDuration(allWaits, 0.50)
		metrics.QueueWaitP99 = percentileDuration(allWaits, 0.99)
		metrics.QueueWaitMax = allWaits[len(allWaits)-1]
	}

	for prio, total := range totalByPriority {
		ws := waitsByPriority[prio]
		sort.Slice(ws, func(i, j int) bool { return ws[i] < ws[j] })
		pm := PriorityMetrics{
			Priority:        prio,
			TotalCount:      total,
			DispatchedCount: dispatchedByPriority[prio],
		}
		if len(ws) > 0 {
			pm.WaitP50 = percentileDuration(ws, 0.50)
			pm.WaitP99 = percentileDuration(ws, 0.99)
			pm.WaitMax = ws[len(ws)-1]
		}
		metrics.ByPriority[prio] = pm

		if prio == PriorityInteractive && cfg.MaxInteractiveP99Wait > 0 && len(ws) > 0 && pm.WaitP99 > cfg.MaxInteractiveP99Wait {
			fail(InvariantL2, "", "", "", fmt.Sprintf("interactive P99 queue wait %s exceeded bound %s", pm.WaitP99, cfg.MaxInteractiveP99Wait))
		}
		if prio == PriorityBatch || prio == PriorityCI {
			if cfg.RequireLowPriorityProgress && total > 0 && pm.DispatchedCount == 0 {
				fail(InvariantL2, "", "", "", fmt.Sprintf("low-priority class %q starved: 0/%d requests dispatched", prio, total))
			}
			if cfg.MaxLowPriorityWait > 0 && len(ws) > 0 && pm.WaitMax > cfg.MaxLowPriorityWait {
				fail(InvariantL2, "", "", "", fmt.Sprintf("low-priority class %q max wait %s exceeded starvation bound %s", prio, pm.WaitMax, cfg.MaxLowPriorityWait))
			}
		}
	}
}

func percentileDuration(sorted []time.Duration, q float64) time.Duration {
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
