package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// TestSwitches exposes explicit fault/baseline controls in the same codebase
// (all default false = production-safe behavior).
type TestSwitches struct {
	DisableWatchdog                   bool // GE5 control: short concurrency TTL without Watchdog renewal
	DisableConcurrencyTTL             bool // GE5 control: no concurrency TTL (permanent leak on crash)
	DisableBigBarrier                 bool // GE1 ablation: disable big-request barrier under sliding_buckets
	DisableAIMDAndHeaderCalibration   bool // GE2 control: static limits only
	DisableMonotonicHeaderCalibration bool // GE2 control: allow stale out-of-order headers to roll back remaining
	EnableBlindRetryOnEOF             bool // GE9 control: blindly retry after post-send EOF (violates Q5)
}

// UpstreamKeyConfig describes one upstream API credential held exclusively inside Gateway.
type UpstreamKeyConfig struct {
	KeyID      string
	QuotaGroup string // defaults to KeyID; DeepSeek same-account keys share one QuotaGroup
	Provider   string // e.g. "deepseek"
	APIKey     string
	Endpoint   string // full /chat/completions URL
	Limits     BucketLimits
}

// Config configures the LLM Outbound Gateway.
type Config struct {
	InternalAuthToken   string // Bearer token presented by Workers; empty disables auth in local unit tests
	Key                 UpstreamKeyConfig
	Keys                []UpstreamKeyConfig // multi-key pool; falls back to single Key when empty
	PoolOptions         PoolOptions
	TokenAlgo           TokenAlgo
	SubBuckets          int
	SmallBurstBPS       int
	OTPMConfig          OTPMConfig
	ConcurrencyTTL      time.Duration // default 15s (GD3)
	WatchdogInterval    time.Duration // default ConcurrencyTTL / 3 (5s for 15s TTL)
	MaxQueueWait        time.Duration // default 3s (GD7)
	MaxFailoverAttempts int           // default max(len(Keys)*2, 4)
	UpstreamTimeout     time.Duration // default 2m
	HTTPClient          *http.Client
	Switches            TestSwitches
}

// Gateway is the stateless LLM outbound gateway enforcing 4D Redis quotas,
// Watchdog concurrency lease renewal, multi-key pool routing, monotonic header
// calibration + AIMD, and safe settlement/retry (Q1-Q6 / L1-L2).
type Gateway struct {
	cfg    Config
	store  *RedisQuotaStore
	pool   *KeyPool
	otpm   *OTPMTracker
	client *http.Client

	reqSeq atomic.Int64
	resSeq atomic.Int64

	mu      sync.Mutex
	gwAudit []gwverify.GatewayRequestRecord
}

// New constructs a Gateway backed by RedisQuotaStore.
func New(cfg Config, store *RedisQuotaStore) (*Gateway, error) {
	if store == nil {
		return nil, errors.New("redis quota store is required")
	}
	keys := cfg.Keys
	if len(keys) == 0 {
		if cfg.Key.Endpoint == "" {
			return nil, errors.New("at least one upstream key with endpoint is required")
		}
		keys = []UpstreamKeyConfig{cfg.Key}
	}
	for i := range keys {
		if keys[i].Endpoint == "" {
			return nil, fmt.Errorf("upstream key[%d] endpoint is required", i)
		}
		if keys[i].Provider == "" {
			keys[i].Provider = "deepseek"
		}
		if keys[i].KeyID == "" {
			keys[i].KeyID = fmt.Sprintf("key-%d", i+1)
		}
		if keys[i].QuotaGroup == "" {
			keys[i].QuotaGroup = keys[i].KeyID
		}
		if keys[i].Limits.Window <= 0 {
			keys[i].Limits.Window = 60 * time.Second
		}
	}
	cfg.Keys = keys
	cfg.Key = keys[0]

	if cfg.TokenAlgo == "" {
		cfg.TokenAlgo = TokenAlgoSlidingBuckets
	}
	if cfg.SubBuckets <= 0 {
		cfg.SubBuckets = 20
	}
	if cfg.SmallBurstBPS <= 0 {
		cfg.SmallBurstBPS = 2000
	}
	if cfg.ConcurrencyTTL <= 0 {
		cfg.ConcurrencyTTL = 15 * time.Second
	}
	if cfg.WatchdogInterval <= 0 {
		cfg.WatchdogInterval = cfg.ConcurrencyTTL / 3
		if cfg.WatchdogInterval < 10*time.Millisecond {
			cfg.WatchdogInterval = 10 * time.Millisecond
		}
	}
	if cfg.MaxQueueWait <= 0 {
		cfg.MaxQueueWait = 3 * time.Second
	}
	if cfg.MaxFailoverAttempts <= 0 {
		cfg.MaxFailoverAttempts = len(keys) * 2
		if cfg.MaxFailoverAttempts < 4 {
			cfg.MaxFailoverAttempts = 4
		}
	}
	if cfg.UpstreamTimeout <= 0 {
		cfg.UpstreamTimeout = 2 * time.Minute
	}

	poolOpts := cfg.PoolOptions
	if cfg.Switches.DisableAIMDAndHeaderCalibration {
		poolOpts.DisableAIMDAndHeaderCalibration = true
	}
	if cfg.Switches.DisableMonotonicHeaderCalibration {
		poolOpts.DisableMonotonicHeaderCalibration = true
	}

	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{
			Timeout: cfg.UpstreamTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 128,
				IdleConnTimeout:     60 * time.Second,
			},
		}
	}
	return &Gateway{
		cfg:    cfg,
		store:  store,
		pool:   NewKeyPool(keys, poolOpts),
		otpm:   NewOTPMTracker(cfg.OTPMConfig),
		client: hc,
	}, nil
}

// Pool exposes the KeyPool for observability and experiment assertions.
func (g *Gateway) Pool() *KeyPool { return g.pool }

// Handler returns the HTTP handler exposing /chat/completions and /healthz.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", g.handleChatCompletions)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

// AuditGatewayRequests returns all recorded GatewayRequestRecord entries for offline L1/L2/Q4 checks.
func (g *Gateway) AuditGatewayRequests() []gwverify.GatewayRequestRecord {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]gwverify.GatewayRequestRecord, len(g.gwAudit))
	copy(out, g.gwAudit)
	return out
}

// AuditReservations returns all recorded ReservationRecord entries from the Redis store for Q6 checks.
func (g *Gateway) AuditReservations() []gwverify.ReservationRecord {
	return g.store.AuditReservations()
}

func (g *Gateway) recordGatewayAudit(rec gwverify.GatewayRequestRecord) {
	g.mu.Lock()
	g.gwAudit = append(g.gwAudit, rec)
	g.mu.Unlock()
}

func (g *Gateway) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	arrivedAt := time.Now().UTC()
	reqNum := g.reqSeq.Add(1)
	reqID := fmt.Sprintf("gw-%d", reqNum)

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// 1. Internal Bearer Token check (Workers never hold upstream provider API keys).
	if g.cfg.InternalAuthToken != "" {
		got := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if got != g.cfg.InternalAuthToken {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"invalid internal gateway token"}}`))
			return
		}
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 8*1024*1024))
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}
	var parsed struct {
		Model     string           `json:"model"`
		Messages  []map[string]any `json:"messages"`
		Tools     []map[string]any `json:"tools"`
		MaxTokens int              `json:"max_tokens"`
		Stream    bool             `json:"stream"`
	}
	if err := json.Unmarshal(rawBody, &parsed); err != nil {
		http.Error(w, "invalid json body", http.StatusBadRequest)
		return
	}
	if parsed.Stream {
		http.Error(w, "streaming is not supported in this gateway", http.StatusBadRequest)
		return
	}
	if parsed.Model == "" {
		parsed.Model = "deepseek-flash"
	}

	taskID := r.Header.Get(verify.HeaderTaskID)
	stepSeq, _ := strconv.Atoi(r.Header.Get(verify.HeaderStepSeq))
	epoch, _ := strconv.ParseInt(r.Header.Get(verify.HeaderEpoch), 10, 64)
	intentID := r.Header.Get(verify.HeaderIntentID)
	workerID := r.Header.Get(verify.HeaderWorkerID)
	priority := r.Header.Get(gwverify.HeaderPriority)
	if priority == "" {
		priority = gwverify.PriorityBatch
	}
	taskKind := r.Header.Get("X-Harness-Task-Kind")
	if taskKind == "" {
		taskKind = "default"
	}

	// 2. Local token estimation (G-M0 calibrated input estimator + GD4 P90 OTPM tracker).
	estITPM := EstimateInputTokens(parsed.Messages, parsed.Tools)
	estOTPM := g.otpm.Estimate(taskKind, parsed.Model, parsed.MaxTokens)

	concTTL := g.cfg.ConcurrencyTTL
	if g.cfg.Switches.DisableConcurrencyTTL {
		concTTL = 0
	}

	queueDeadline := arrivedAt.Add(g.cfg.MaxQueueWait)
	if hdrDL := r.Header.Get(gwverify.HeaderDeadline); hdrDL != "" {
		if parsedDL, err := time.Parse(time.RFC3339Nano, hdrDL); err == nil && parsedDL.Before(queueDeadline) {
			queueDeadline = parsedDL
		}
	}

	excludeKeys := make(map[string]bool)
	excludeGroups := make(map[string]bool)
	attempts := 0
	var firstDispatchedAt *time.Time
	var lastUpstreamStatus int
	var lastUpstreamBody []byte
	var lastUpstreamHdr http.Header

	// Outer safe-retry / failover loop (GD6 + GD10).
	for attempts < g.cfg.MaxFailoverAttempts {
		// 3. Select a healthy candidate & acquire atomic 4D Redis reservation within queueDeadline.
		selected, resID, bucket, denyReason, retryAfter, allDisabled, storeErr := g.acquireCandidate(
			r.Context(), parsed.Model, estITPM, estOTPM, concTTL, queueDeadline, excludeKeys, excludeGroups,
		)
		if storeErr != nil {
			if errors.Is(storeErr, context.Canceled) || errors.Is(storeErr, context.DeadlineExceeded) {
				g.recordGatewayAudit(gwverify.GatewayRequestRecord{
					RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
					Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: firstDispatchedAt,
					FinishedAt: time.Now().UTC(), QueueWait: time.Since(arrivedAt), StatusCode: 499, Attempts: attempts,
				})
				return
			}
			g.recordGatewayAudit(gwverify.GatewayRequestRecord{
				RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
				Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: firstDispatchedAt,
				FinishedAt: time.Now().UTC(), QueueWait: time.Since(arrivedAt),
				StatusCode: http.StatusServiceUnavailable, Attempts: attempts,
			})
			http.Error(w, fmt.Sprintf("quota store error: %v", storeErr), http.StatusServiceUnavailable)
			return
		}

		if resID == "" {
			// Could not reserve any candidate.
			if attempts > 0 && lastUpstreamStatus > 0 {
				// Return the last upstream error after exhausting failover candidates.
				g.writeUpstreamError(w, lastUpstreamStatus, lastUpstreamHdr, lastUpstreamBody)
				g.recordGatewayAudit(gwverify.GatewayRequestRecord{
					RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
					Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: firstDispatchedAt,
					FinishedAt: time.Now().UTC(), QueueWait: queueWaitFrom(arrivedAt, firstDispatchedAt),
					StatusCode: lastUpstreamStatus, BackpressureLevel: gwverify.BackpressureYellow,
					RetryAfter: retryAfter, Attempts: attempts,
				})
				return
			}
			if allDisabled {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"message":"all upstream keys or quota groups are disabled"}}`))
				g.recordGatewayAudit(gwverify.GatewayRequestRecord{
					RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
					Priority: priority, ArrivedAt: arrivedAt, FinishedAt: time.Now().UTC(),
					QueueWait: time.Since(arrivedAt), StatusCode: http.StatusServiceUnavailable,
					BackpressureLevel: gwverify.BackpressureRed, Attempts: attempts,
				})
				return
			}
			if retryAfter <= 0 {
				retryAfter = 100 * time.Millisecond
			}
			retrySec := int(math.Ceil(retryAfter.Seconds()))
			if retrySec < 1 {
				retrySec = 1
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", strconv.Itoa(retrySec))
			w.Header().Set("X-Gateway-Denied-By", denyReason)
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = fmt.Fprintf(w, `{"error":{"message":"gateway quota exhausted (%s)","denied_by":%q}}`, denyReason, denyReason)
			g.recordGatewayAudit(gwverify.GatewayRequestRecord{
				RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
				Priority: priority, ArrivedAt: arrivedAt, FinishedAt: time.Now().UTC(),
				QueueWait: time.Since(arrivedAt), StatusCode: http.StatusTooManyRequests,
				BackpressureLevel: gwverify.BackpressureYellow, RetryAfter: retryAfter, Attempts: attempts,
			})
			return
		}

		attempts++
		nowDisp := time.Now().UTC()
		if firstDispatchedAt == nil {
			tCopy := nowDisp
			firstDispatchedAt = &tCopy
		}

		// 4. Dispatch this attempt with in-flight Watchdog and safe settlement.
		outcome := g.dispatchAttempt(
			r.Context(), selected, bucket, resID, concTTL,
			rawBody, parsed.Model, taskKind, taskID, stepSeq, epoch, intentID, workerID, priority, estITPM, estOTPM,
		)

		switch outcome.action {
		case attemptDone:
			if outcome.upstreamUnknown {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Gateway-Upstream-Unknown", "true")
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte(`{"error":{"message":"upstream outcome unknown after request sent; do not blindly retry","upstream_unknown":true}}`))
				g.recordGatewayAudit(gwverify.GatewayRequestRecord{
					RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
					Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: firstDispatchedAt,
					FinishedAt: time.Now().UTC(), QueueWait: firstDispatchedAt.Sub(arrivedAt),
					StatusCode: http.StatusBadGateway, UpstreamUnknown: true, Attempts: attempts,
				})
				return
			}
			if outcome.hdr != nil {
				if tid := outcome.hdr.Get(gwverify.HeaderTraceID); tid != "" {
					w.Header().Set(gwverify.HeaderTraceID, tid)
				}
				if ra := outcome.hdr.Get("Retry-After"); ra != "" {
					w.Header().Set("Retry-After", ra)
				}
			}
			w.Header().Set("X-Gateway-Key-ID", selected.Key.KeyID)
			w.Header().Set("X-Gateway-Quota-Group", selected.Key.QuotaGroup)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(outcome.statusCode)
			_, _ = w.Write(outcome.body)
			g.recordGatewayAudit(gwverify.GatewayRequestRecord{
				RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
				Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: firstDispatchedAt,
				FinishedAt: time.Now().UTC(), QueueWait: firstDispatchedAt.Sub(arrivedAt),
				StatusCode: outcome.statusCode, BackpressureLevel: gwverify.BackpressureGreen, Attempts: attempts,
			})
			return

		case attemptRetryNextKey:
			excludeKeys[selected.Key.KeyID] = true
			lastUpstreamStatus = outcome.statusCode
			lastUpstreamBody = outcome.body
			lastUpstreamHdr = outcome.hdr

		case attemptRetryNextGroup:
			excludeGroups[selected.Key.QuotaGroup] = true
			lastUpstreamStatus = outcome.statusCode
			lastUpstreamBody = outcome.body
			lastUpstreamHdr = outcome.hdr

		case attemptBlindRetryControl:
			// GE9 broken control only: blindly retries after post-send EOF without excluding group!
			lastUpstreamStatus = http.StatusBadGateway
			lastUpstreamBody = []byte(`{"error":{"message":"eof"}}`)
		}
	}

	// Exhausted failover attempts.
	if lastUpstreamStatus == 0 {
		lastUpstreamStatus = http.StatusServiceUnavailable
		lastUpstreamBody = []byte(`{"error":{"message":"exhausted upstream failover attempts"}}`)
	}
	g.writeUpstreamError(w, lastUpstreamStatus, lastUpstreamHdr, lastUpstreamBody)
	g.recordGatewayAudit(gwverify.GatewayRequestRecord{
		RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
		Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: firstDispatchedAt,
		FinishedAt: time.Now().UTC(), QueueWait: queueWaitFrom(arrivedAt, firstDispatchedAt),
		StatusCode: lastUpstreamStatus, BackpressureLevel: gwverify.BackpressureYellow, Attempts: attempts,
	})
}

func (g *Gateway) acquireCandidate(
	ctx context.Context,
	model string,
	estITPM, estOTPM int64,
	concTTL time.Duration,
	queueDeadline time.Time,
	excludeKeys map[string]bool,
	excludeGroups map[string]bool,
) (Candidate, string, BucketKey, string, time.Duration, bool, error) {
	var lastDeny string
	var lastRetryAfter time.Duration

	for {
		now := time.Now().UTC()
		candidates, soonestCool, anyNonDisabled := g.pool.PickCandidates(now, excludeKeys, excludeGroups)
		if !anyNonDisabled {
			return Candidate{}, "", BucketKey{}, "all_disabled", 0, true, nil
		}

		var bestWait time.Duration
		allHardDenied := len(candidates) > 0

		for _, cand := range candidates {
			// Enforce GD5 period remaining floor (if provider sends x-ratelimit-remaining-* headers).
			if okRem, remWait := g.pool.CheckPeriodRemaining(cand.Key.QuotaGroup, now, estITPM); !okRem {
				allHardDenied = false
				lastDeny = "header_remaining"
				if bestWait == 0 || remWait < bestWait {
					bestWait = remWait
				}
				continue
			}

			bucket := BucketKey{
				Provider:   cand.Key.Provider,
				Model:      model,
				QuotaGroup: cand.Key.QuotaGroup,
			}
			resID := fmt.Sprintf("res-%d-%d", time.Now().UnixNano(), g.resSeq.Add(1))
			res, err := g.store.Reserve(ctx, ReserveRequest{
				ResID:                   resID,
				KeyID:                   cand.Key.KeyID,
				Bucket:                  bucket,
				Limits:                  cand.EffectiveLimits,
				EstITPM:                 estITPM,
				EstOTPM:                 estOTPM,
				ConcurrencyTTL:          concTTL,
				Algo:                    g.cfg.TokenAlgo,
				SubBuckets:              g.cfg.SubBuckets,
				SmallBurstRatioBPS:      g.cfg.SmallBurstBPS,
				EnableBigRequestBarrier: !g.cfg.Switches.DisableBigBarrier,
			})
			if err != nil {
				return Candidate{}, "", BucketKey{}, "", 0, false, err
			}
			if res.Allowed {
				g.pool.ConsumePeriodRemaining(cand.Key.QuotaGroup, now, estITPM)
				return cand, resID, bucket, "", 0, false, nil
			}
			lastDeny = res.DeniedBy
			w := res.RetryAfter
			if w < 5*time.Millisecond {
				w = 5 * time.Millisecond
			}
			if !strings.HasSuffix(res.DeniedBy, "_livelock") && !strings.HasSuffix(res.DeniedBy, "_exceeds_limit") {
				allHardDenied = false
			}
			if bestWait == 0 || w < bestWait {
				bestWait = w
			}
		}

		if len(candidates) == 0 {
			allHardDenied = false
			lastDeny = "all_cooling"
			bestWait = soonestCool
			if bestWait < 5*time.Millisecond {
				bestWait = 5 * time.Millisecond
			}
		}
		lastRetryAfter = bestWait

		if allHardDenied {
			return Candidate{}, "", BucketKey{}, lastDeny, lastRetryAfter, false, nil
		}

		rem := queueDeadline.Sub(time.Now().UTC())
		if rem <= 0 {
			return Candidate{}, "", BucketKey{}, lastDeny, lastRetryAfter, false, nil
		}
		sleepDur := bestWait
		if sleepDur > 50*time.Millisecond {
			sleepDur = 50 * time.Millisecond
		}
		if sleepDur > rem {
			return Candidate{}, "", BucketKey{}, lastDeny, lastRetryAfter, false, nil
		}
		timer := time.NewTimer(sleepDur)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return Candidate{}, "", BucketKey{}, "", 0, false, ctx.Err()
		}
	}
}

type attemptAction int

const (
	attemptDone attemptAction = iota
	attemptRetryNextKey
	attemptRetryNextGroup
	attemptBlindRetryControl
)

type attemptOutcome struct {
	action          attemptAction
	statusCode      int
	hdr             http.Header
	body            []byte
	upstreamUnknown bool
}

func (g *Gateway) dispatchAttempt(
	ctx context.Context,
	selected Candidate,
	bucket BucketKey,
	resID string,
	concTTL time.Duration,
	rawBody []byte,
	model, taskKind, taskID string,
	stepSeq int,
	epoch int64,
	intentID, workerID, priority string,
	estITPM, estOTPM int64,
) attemptOutcome {
	// Start in-flight Concurrency Watchdog (GD3 / GE5).
	wdCtx, wdCancel := context.WithCancel(context.Background())
	var wdWG sync.WaitGroup
	if concTTL > 0 && !g.cfg.Switches.DisableWatchdog {
		wdWG.Add(1)
		go func() {
			defer wdWG.Done()
			ticker := time.NewTicker(g.cfg.WatchdogInterval)
			defer ticker.Stop()
			for {
				select {
				case <-wdCtx.Done():
					return
				case <-ticker.C:
					rctx, cancel := context.WithTimeout(wdCtx, g.cfg.WatchdogInterval)
					ok, err := g.store.RenewConcurrency(rctx, bucket, resID, concTTL)
					cancel()
					if err == nil && !ok {
						return
					}
				}
			}
		}()
	}
	settleOnce := func(kind SettlementKind, actualIn, actualOut int64) {
		wdCancel()
		wdWG.Wait()
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = g.store.Settle(sctx, bucket, resID, kind, actualIn, actualOut, selected.EffectiveLimits)
	}

	// Track whether request bytes were written to distinguish dial error from post-send EOF (Q5 / GE9).
	var wroteRequest atomic.Bool
	trace := &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				wroteRequest.Store(true)
			}
		},
	}
	upReq, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodPost, selected.Key.Endpoint, bytes.NewReader(rawBody))
	if err != nil {
		settleOnce(SettleRefundAll, 0, 0)
		return attemptOutcome{action: attemptDone, statusCode: http.StatusInternalServerError, body: []byte(`{"error":{"message":"build upstream request failed"}}`)}
	}
	upReq.Header.Set("Content-Type", "application/json")
	upReq.Header.Set("Authorization", "Bearer "+selected.Key.APIKey)
	if taskID != "" {
		upReq.Header.Set(verify.HeaderTaskID, taskID)
	}
	if stepSeq > 0 {
		upReq.Header.Set(verify.HeaderStepSeq, strconv.Itoa(stepSeq))
	}
	if epoch > 0 {
		upReq.Header.Set(verify.HeaderEpoch, strconv.FormatInt(epoch, 10))
	}
	if intentID != "" {
		upReq.Header.Set(verify.HeaderIntentID, intentID)
	}
	if workerID != "" {
		upReq.Header.Set(verify.HeaderWorkerID, workerID)
	}
	upReq.Header.Set(gwverify.HeaderPriority, priority)
	upReq.Header.Set(gwverify.HeaderResID, resID)
	upReq.Header.Set(gwverify.HeaderEstInputTok, strconv.FormatInt(estITPM, 10))

	upResp, err := g.client.Do(upReq)
	if err != nil {
		if wroteRequest.Load() {
			settleOnce(SettleUnknownConservative, 0, 0)
			if g.cfg.Switches.EnableBlindRetryOnEOF {
				return attemptOutcome{action: attemptBlindRetryControl}
			}
			return attemptOutcome{action: attemptDone, statusCode: http.StatusBadGateway, upstreamUnknown: true}
		}
		// Dial failed before request bytes left gateway: provably unprocessed -> safe retry!
		settleOnce(SettleRefundAll, 0, 0)
		return attemptOutcome{
			action:     attemptRetryNextGroup,
			statusCode: http.StatusBadGateway,
			body:       []byte(fmt.Sprintf(`{"error":{"message":"upstream connect failed: %s"}}`, err.Error())),
		}
	}
	defer upResp.Body.Close()

	respBody, readErr := io.ReadAll(io.LimitReader(upResp.Body, 4*1024*1024))
	if readErr != nil {
		settleOnce(SettleUnknownConservative, 0, 0)
		if g.cfg.Switches.EnableBlindRetryOnEOF {
			return attemptOutcome{action: attemptBlindRetryControl}
		}
		return attemptOutcome{action: attemptDone, statusCode: http.StatusBadGateway, upstreamUnknown: true}
	}

	now := time.Now().UTC()
	switch upResp.StatusCode {
	case http.StatusOK:
		var usageEnv struct {
			Usage *struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
			} `json:"usage"`
		}
		actualIn, actualOut := estITPM, estOTPM
		if json.Unmarshal(respBody, &usageEnv) == nil && usageEnv.Usage != nil {
			if usageEnv.Usage.PromptTokens > 0 {
				actualIn = usageEnv.Usage.PromptTokens
			}
			if usageEnv.Usage.CompletionTokens > 0 {
				actualOut = usageEnv.Usage.CompletionTokens
				g.otpm.Observe(taskKind, model, actualOut)
			}
		}
		settleOnce(SettleOK, actualIn, actualOut)
		hasSync, syncedUsed, _ := g.pool.ObserveSuccess(selected.Key.QuotaGroup, upResp.Header, now)
		if hasSync && g.cfg.TokenAlgo == TokenAlgoSlidingBuckets {
			sctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_ = g.store.SyncITPMUsed(sctx, bucket, selected.Key.Limits.Window, g.cfg.SubBuckets, syncedUsed, !g.cfg.Switches.DisableMonotonicHeaderCalibration)
			cancel()
		}
		return attemptOutcome{action: attemptDone, statusCode: http.StatusOK, hdr: upResp.Header, body: respBody}

	case http.StatusUnauthorized, http.StatusForbidden:
		settleOnce(SettleRefundTokens, 0, 0)
		g.pool.DisableKey(selected.Key.KeyID)
		return attemptOutcome{action: attemptRetryNextKey, statusCode: upResp.StatusCode, hdr: upResp.Header, body: respBody}

	case http.StatusPaymentRequired:
		settleOnce(SettleRefundTokens, 0, 0)
		g.pool.DisableQuotaGroup(selected.Key.QuotaGroup)
		return attemptOutcome{action: attemptRetryNextGroup, statusCode: upResp.StatusCode, hdr: upResp.Header, body: respBody}

	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		settleOnce(SettleRefundTokens, 0, 0)
		g.pool.ObserveThrottle(selected.Key.QuotaGroup, upResp.Header, now)
		return attemptOutcome{action: attemptRetryNextGroup, statusCode: upResp.StatusCode, hdr: upResp.Header, body: respBody}

	default:
		settleOnce(SettleUnknownConservative, 0, 0)
		return attemptOutcome{action: attemptDone, statusCode: upResp.StatusCode, hdr: upResp.Header, body: respBody}
	}
}

func (g *Gateway) writeUpstreamError(w http.ResponseWriter, status int, hdr http.Header, body []byte) {
	if hdr != nil {
		if tid := hdr.Get(gwverify.HeaderTraceID); tid != "" {
			w.Header().Set(gwverify.HeaderTraceID, tid)
		}
		if ra := hdr.Get("Retry-After"); ra != "" {
			w.Header().Set("Retry-After", ra)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func queueWaitFrom(arrivedAt time.Time, dispatchedAt *time.Time) time.Duration {
	if dispatchedAt != nil {
		return dispatchedAt.Sub(arrivedAt)
	}
	return time.Since(arrivedAt)
}
