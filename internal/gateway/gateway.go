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
	DisableWatchdog       bool // GE5 control: short concurrency TTL without Watchdog renewal
	DisableConcurrencyTTL bool // GE5 control: no concurrency TTL (permanent leak on crash)
	DisableBigBarrier     bool // GE1 ablation: disable big-request barrier under sliding_buckets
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
	InternalAuthToken string // Bearer token presented by Workers; empty disables auth in local unit tests
	Key               UpstreamKeyConfig
	TokenAlgo         TokenAlgo
	SubBuckets        int
	SmallBurstBPS     int
	OTPMConfig        OTPMConfig
	ConcurrencyTTL    time.Duration // default 15s (GD3)
	WatchdogInterval  time.Duration // default ConcurrencyTTL / 3 (5s for 15s TTL)
	MaxQueueWait      time.Duration // default 3s (GD7)
	UpstreamTimeout   time.Duration // default 2m
	HTTPClient        *http.Client
	Switches          TestSwitches
}

// Gateway is the stateless LLM outbound gateway enforcing 4D Redis quotas,
// Watchdog concurrency lease renewal, and safe settlement (Q1-Q6 / L1-L2).
type Gateway struct {
	cfg    Config
	store  *RedisQuotaStore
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
	if cfg.Key.Endpoint == "" {
		return nil, errors.New("upstream endpoint is required")
	}
	if cfg.Key.Provider == "" {
		cfg.Key.Provider = "deepseek"
	}
	if cfg.Key.KeyID == "" {
		cfg.Key.KeyID = "key-1"
	}
	if cfg.Key.QuotaGroup == "" {
		cfg.Key.QuotaGroup = cfg.Key.KeyID
	}
	if cfg.Key.Limits.Window <= 0 {
		cfg.Key.Limits.Window = 60 * time.Second
	}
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
	if cfg.UpstreamTimeout <= 0 {
		cfg.UpstreamTimeout = 2 * time.Minute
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
		otpm:   NewOTPMTracker(cfg.OTPMConfig),
		client: hc,
	}, nil
}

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

	// 2. Local token estimation (G-M0 calibrated input estimator + GD4 OTPM tracker).
	estITPM := EstimateInputTokens(parsed.Messages, parsed.Tools)
	estOTPM := g.otpm.Estimate(taskKind, parsed.Model, parsed.MaxTokens)

	// 3. Atomic 4D reservation with bounded short wait (L1 <= MaxQueueWait).
	bucket := BucketKey{
		Provider:   g.cfg.Key.Provider,
		Model:      parsed.Model,
		QuotaGroup: g.cfg.Key.QuotaGroup,
	}
	concTTL := g.cfg.ConcurrencyTTL
	if g.cfg.Switches.DisableConcurrencyTTL {
		concTTL = 0
	}

	resID := fmt.Sprintf("res-%d-%d", time.Now().UnixNano(), g.resSeq.Add(1))
	queueDeadline := arrivedAt.Add(g.cfg.MaxQueueWait)
	if hdrDL := r.Header.Get(gwverify.HeaderDeadline); hdrDL != "" {
		if parsedDL, err := time.Parse(time.RFC3339Nano, hdrDL); err == nil && parsedDL.Before(queueDeadline) {
			queueDeadline = parsedDL
		}
	}

	var reserved bool
	var lastDeny string
	var lastRetryAfter time.Duration

	for {
		res, err := g.store.Reserve(r.Context(), ReserveRequest{
			ResID:                   resID,
			KeyID:                   g.cfg.Key.KeyID,
			Bucket:                  bucket,
			Limits:                  g.cfg.Key.Limits,
			EstITPM:                 estITPM,
			EstOTPM:                 estOTPM,
			ConcurrencyTTL:          concTTL,
			Algo:                    g.cfg.TokenAlgo,
			SubBuckets:              g.cfg.SubBuckets,
			SmallBurstRatioBPS:      g.cfg.SmallBurstBPS,
			EnableBigRequestBarrier: !g.cfg.Switches.DisableBigBarrier,
		})
		if err != nil {
			g.recordGatewayAudit(gwverify.GatewayRequestRecord{
				RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
				Priority: priority, ArrivedAt: arrivedAt, FinishedAt: time.Now().UTC(),
				QueueWait: time.Since(arrivedAt), StatusCode: http.StatusServiceUnavailable,
			})
			http.Error(w, fmt.Sprintf("quota store error: %v", err), http.StatusServiceUnavailable)
			return
		}
		if res.Allowed {
			reserved = true
			break
		}
		lastDeny = res.DeniedBy
		lastRetryAfter = res.RetryAfter
		if lastRetryAfter < 5*time.Millisecond {
			lastRetryAfter = 5 * time.Millisecond
		}

		// Permanent unsatisfiable rejection (e.g. small_burst_gcra livelock on 40K request): fail fast!
		if strings.HasSuffix(lastDeny, "_livelock") || strings.HasSuffix(lastDeny, "_exceeds_limit") {
			break
		}

		now := time.Now().UTC()
		rem := queueDeadline.Sub(now)
		if rem <= 0 {
			break
		}
		sleepDur := lastRetryAfter
		if sleepDur > 50*time.Millisecond {
			// Cap poll slice so we notice early slot releases (e.g. concurrency or settlement refunds).
			sleepDur = 50 * time.Millisecond
		}
		if sleepDur > rem {
			break
		}
		timer := time.NewTimer(sleepDur)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			g.recordGatewayAudit(gwverify.GatewayRequestRecord{
				RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
				Priority: priority, ArrivedAt: arrivedAt, FinishedAt: time.Now().UTC(),
				QueueWait: time.Since(arrivedAt), StatusCode: 499,
			})
			return
		}
	}

	if !reserved {
		retrySec := int(math.Ceil(lastRetryAfter.Seconds()))
		if retrySec < 1 {
			retrySec = 1
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", strconv.Itoa(retrySec))
		w.Header().Set("X-Gateway-Denied-By", lastDeny)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = fmt.Fprintf(w, `{"error":{"message":"gateway quota exhausted (%s)","denied_by":%q}}`, lastDeny, lastDeny)
		g.recordGatewayAudit(gwverify.GatewayRequestRecord{
			RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
			Priority: priority, ArrivedAt: arrivedAt, FinishedAt: time.Now().UTC(),
			QueueWait: time.Since(arrivedAt), StatusCode: http.StatusTooManyRequests,
			BackpressureLevel: gwverify.BackpressureYellow, RetryAfter: lastRetryAfter,
		})
		return
	}

	dispatchedAt := time.Now().UTC()

	// 4. Start in-flight Concurrency Watchdog (GD3 / GE5).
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
	stopWatchdog := func() {
		wdCancel()
		wdWG.Wait()
	}

	// Ensure settlement runs cleanly with a detached timeout context even if client cancels.
	settleOnce := func(kind SettlementKind, actualIn, actualOut int64) {
		stopWatchdog()
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = g.store.Settle(sctx, bucket, resID, kind, actualIn, actualOut, g.cfg.Key.Limits)
	}

	// 5. Forward request to upstream with httptrace to distinguish pre-send dial errors from post-send EOF (Q5).
	var wroteRequest atomic.Bool
	trace := &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				wroteRequest.Store(true)
			}
		},
	}
	upReq, err := http.NewRequestWithContext(httptrace.WithClientTrace(r.Context(), trace), http.MethodPost, g.cfg.Key.Endpoint, bytes.NewReader(rawBody))
	if err != nil {
		settleOnce(SettleRefundAll, 0, 0)
		http.Error(w, "build upstream request failed", http.StatusInternalServerError)
		return
	}
	upReq.Header.Set("Content-Type", "application/json")
	upReq.Header.Set("Authorization", "Bearer "+g.cfg.Key.APIKey)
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
		unknown := wroteRequest.Load()
		if unknown {
			settleOnce(SettleUnknownConservative, 0, 0)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Gateway-Upstream-Unknown", "true")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":{"message":"upstream outcome unknown after request sent; do not blindly retry","upstream_unknown":true}}`))
		} else {
			settleOnce(SettleRefundAll, 0, 0)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = fmt.Fprintf(w, `{"error":{"message":"upstream connect failed before request sent: %s"}}`, err.Error())
		}
		g.recordGatewayAudit(gwverify.GatewayRequestRecord{
			RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
			Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: &dispatchedAt, FinishedAt: time.Now().UTC(),
			QueueWait: dispatchedAt.Sub(arrivedAt), StatusCode: http.StatusBadGateway,
			UpstreamUnknown: unknown, Attempts: 1,
		})
		return
	}
	defer upResp.Body.Close()

	respBody, readErr := io.ReadAll(io.LimitReader(upResp.Body, 4*1024*1024))
	if readErr != nil {
		settleOnce(SettleUnknownConservative, 0, 0)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Gateway-Upstream-Unknown", "true")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":{"message":"upstream body read failed; outcome unknown","upstream_unknown":true}}`))
		g.recordGatewayAudit(gwverify.GatewayRequestRecord{
			RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
			Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: &dispatchedAt, FinishedAt: time.Now().UTC(),
			QueueWait: dispatchedAt.Sub(arrivedAt), StatusCode: http.StatusBadGateway,
			UpstreamUnknown: true, Attempts: 1,
		})
		return
	}

	// 6. Settle according to upstream HTTP status.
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
				g.otpm.Observe(taskKind, parsed.Model, actualOut)
			}
		}
		settleOnce(SettleOK, actualIn, actualOut)
	case http.StatusTooManyRequests, http.StatusServiceUnavailable,
		http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden:
		settleOnce(SettleRefundTokens, 0, 0)
	default:
		settleOnce(SettleUnknownConservative, 0, 0)
	}

	// Propagate trace ID & Retry-After.
	if tid := upResp.Header.Get(gwverify.HeaderTraceID); tid != "" {
		w.Header().Set(gwverify.HeaderTraceID, tid)
	}
	if ra := upResp.Header.Get("Retry-After"); ra != "" {
		w.Header().Set("Retry-After", ra)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(upResp.StatusCode)
	_, _ = w.Write(respBody)

	g.recordGatewayAudit(gwverify.GatewayRequestRecord{
		RequestID: reqID, TaskID: taskID, StepSeq: stepSeq, Epoch: epoch, IntentID: intentID,
		Priority: priority, ArrivedAt: arrivedAt, DispatchedAt: &dispatchedAt, FinishedAt: time.Now().UTC(),
		QueueWait: dispatchedAt.Sub(arrivedAt), StatusCode: upResp.StatusCode,
		BackpressureLevel: gwverify.BackpressureGreen, Attempts: 1,
	})
}
