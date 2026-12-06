package gateway

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// TestGE2_DynamicLimitDropAndOutOfOrderHeaders verifies GD5:
//   Part A: Mid-run -50% TPM drop (12,000 -> 6,000/1s):
//     - control_static_config: keeps blasting at 12,000 -> sustained 429s, Q2 FAIL
//     - fixed_aimd_deepseek_mode (no x-ratelimit-* headers): AIMD halves & converges, Q2 PASS
//     - fixed_header_calibration_mode (x-ratelimit-* headers): instant calibration & convergence, Q2 PASS
//   Part B: Out-of-order slow response carrying stale larger X-Ratelimit-Remaining-Tokens:
//     - control_non_monotonic: stale header rolls back remaining -> over-issuance & Q2 FAIL
//     - fixed_monotonic: ignores stale larger remaining within same reset_at -> 0 overshoot, Q2 PASS
func TestGE2_DynamicLimitDropAndOutOfOrderHeaders(t *testing.T) {
	rdb := newTestRedisClient(t)

	// === Part A: Mid-run -50% TPM drop ===
	const (
		window      = time.Second
		initITPM    = int64(12000)
		droppedITPM = int64(6000)
		rpmLimit    = 60
		maxConc     = 6
	)
	prompt1K := strings.Repeat("func work(x int) int { return x * 2 }\n", 85) // ~1,000 tokens

	runDropArm := func(name string, emitHeaders bool, disableAIMDAndHeaders bool) (postDrop429 int, postGrace429 int, converge time.Duration, rep gwverify.CheckReport) {
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge2a", KeyID: "k1", QuotaGroup: "acct-ge2a"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{
					QuotaGroup:           "acct-ge2a",
					Window:               window,
					RPM:                  rpmLimit,
					ITPM:                 initITPM,
					MaxConcurrency:       maxConc,
					EmitRateLimitHeaders: emitHeaders,
					RetryAfterSecond:     0, // fast local cooldown via PoolOptions.DefaultCooldown
				},
			},
			BaseLatency: 15 * time.Millisecond,
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				return gwverify.MockResponse{PromptTokens: req.ComputedInputTokens, CompletionTokens: 20}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge2a_%s_%d", name, time.Now().UnixNano())
		store := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge2a"}
		defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

		gw, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k1", QuotaGroup: "acct-ge2a", Provider: "deepseek", APIKey: "sk-ge2a",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: window, RPM: rpmLimit, ITPM: initITPM, MaxConcurrency: maxConc},
			},
			PoolOptions: PoolOptions{
				AIMDDecreaseFactor:    0.50,
				AIMDIncreaseStepRatio: 0.05,
				AIMDSuccessesPerStep:  20, // slow probe so it doesn't bounce back above 6K during 2s test
				AIMDDecreaseDebounce:  350 * time.Millisecond,
				DefaultCooldown:       120 * time.Millisecond,
			},
			TokenAlgo:      TokenAlgoSlidingBuckets,
			ConcurrencyTTL: 5 * time.Second,
			MaxQueueWait:   500 * time.Millisecond,
			Switches:       TestSwitches{DisableAIMDAndHeaderCalibration: disableAIMDAndHeaders},
		}, store)
		if err != nil {
			t.Fatalf("New (%s): %v", name, err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 5 * time.Second}
		start := time.Now()
		stopAt := start.Add(2700 * time.Millisecond)

		var dropAt time.Time
		dropDone := make(chan struct{})
		go func() {
			time.Sleep(550 * time.Millisecond)
			dropAt = time.Now().UTC()
			_ = mock.UpdateQuotaGroupLimits("acct-ge2a", rpmLimit, droppedITPM, 0, maxConc)
			close(dropDone)
		}()

		var okCount atomic.Int32
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(stopAt) {
					status, _, _, err := sendGWChat(hc, srv.URL+"/chat/completions", "", nil, map[string]any{
						"model": "deepseek-flash", "max_tokens": 64,
						"messages": []map[string]any{{"role": "user", "content": prompt1K}},
					})
					if err == nil && status == 200 {
						okCount.Add(1)
					} else {
						time.Sleep(40 * time.Millisecond)
					}
				}
			}()
		}
		wg.Wait()
		<-dropDone

		grace := 1050 * time.Millisecond // 1 full 1s sliding window for pre-drop tokens to age out + AIMD reaction
		upReqs := mock.Requests()
		var last429 time.Time
		for _, r := range upReqs {
			if r.StatusCode == 429 && r.ArrivedAt.After(dropAt) {
				postDrop429++
				if r.ArrivedAt.After(last429) {
					last429 = r.ArrivedAt
				}
				if r.ArrivedAt.After(dropAt.Add(grace)) {
					postGrace429++
				}
			}
		}
		if !last429.IsZero() {
			converge = last429.Sub(dropAt)
		}

		rep = gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: upReqs,
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:          window,
			LimitDropGrace:         grace,
			MaxConcurrencyLeaseTTL: 10 * time.Second,
			MaxQueueWait:           500 * time.Millisecond,
			QueueSlack:             200 * time.Millisecond,
		})
		eff := gw.Pool().EffectiveLimits("acct-ge2a")
		t.Logf("GE2-A[%s]: ok=%d postDrop429=%d postGrace429=%d converge=%v finalEffITPM=%d Q2=%v Q6=%v",
			name, okCount.Load(), postDrop429, postGrace429, converge.Round(time.Millisecond), eff.ITPM,
			rep.ByID[gwverify.InvariantQ2], rep.ByID[gwverify.InvariantQ6])
		return postDrop429, postGrace429, converge, rep
	}

	_, ctrlPostGrace429, _, ctrlRep := runDropArm("control_static_config", false, true)
	if ctrlRep.ByID[gwverify.InvariantQ2] || ctrlPostGrace429 == 0 {
		t.Fatalf("expected control_static_config to keep hitting 429s and fail Q2, got postGrace429=%d Q2=%v", ctrlPostGrace429, ctrlRep.ByID[gwverify.InvariantQ2])
	}

	_, aimdPostGrace429, _, aimdRep := runDropArm("fixed_aimd_deepseek_mode", false, false)
	if !aimdRep.ByID[gwverify.InvariantQ2] || aimdPostGrace429 != 0 {
		t.Fatalf("expected fixed_aimd_deepseek_mode to converge with 0 postGrace429 and Q2 PASS, got postGrace429=%d violations=%+v", aimdPostGrace429, aimdRep.Violations)
	}

	hdrPostDrop429, hdrPostGrace429, _, hdrRep := runDropArm("fixed_header_calibration_mode", true, false)
	if !hdrRep.ByID[gwverify.InvariantQ2] || hdrPostGrace429 != 0 {
		t.Fatalf("expected fixed_header_calibration_mode to converge with 0 postGrace429 and Q2 PASS, got postDrop429=%d postGrace429=%d violations=%+v", hdrPostDrop429, hdrPostGrace429, hdrRep.Violations)
	}

	// === Part B: Out-of-order response header rollback protection ===
	runOOOHdrArm := func(name string, disableMonotonic bool) (up429 int, maxITPM int64, rep gwverify.CheckReport) {
		const (
			winB      = 2 * time.Second
			itpmLimit = int64(3000)
		)
		// Fixed reset_at 2s in the future so all requests in this burst share the exact same reset period!
		fixedResetMS := fmt.Sprintf("%d", time.Now().UTC().Add(winB).UnixMilli())

		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge2b", KeyID: "k1", QuotaGroup: "acct-ge2b"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge2b", Window: winB, RPM: 50, ITPM: itpmLimit, MaxConcurrency: 6, EmitRateLimitHeaders: true},
			},
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				switch req.RequestSeq {
				case 1:
					// Req 1 arrives FIRST (remaining=2500), sleeps 260ms so it returns LAST (stale!).
					return gwverify.MockResponse{
						PromptTokens: 500, CompletionTokens: 10, Latency: 260 * time.Millisecond,
						ExtraHeaders: map[string]string{
							"X-Ratelimit-Limit-Tokens":     "3000",
							"X-Ratelimit-Remaining-Tokens": "2500",
							"X-Ratelimit-Reset-At":         fixedResetMS,
						},
					}
				case 2:
					// Req 2 arrives right after (remaining=1500), finishes fast (15ms).
					return gwverify.MockResponse{
						PromptTokens: 1000, CompletionTokens: 10, Latency: 15 * time.Millisecond,
						ExtraHeaders: map[string]string{
							"X-Ratelimit-Limit-Tokens":     "3000",
							"X-Ratelimit-Remaining-Tokens": "1500",
							"X-Ratelimit-Reset-At":         fixedResetMS,
						},
					}
				case 3:
					// Req 3 arrives right after (remaining=500), finishes fast (15ms).
					return gwverify.MockResponse{
						PromptTokens: 1000, CompletionTokens: 10, Latency: 15 * time.Millisecond,
						ExtraHeaders: map[string]string{
							"X-Ratelimit-Limit-Tokens":     "3000",
							"X-Ratelimit-Remaining-Tokens": "500",
							"X-Ratelimit-Reset-At":         fixedResetMS,
						},
					}
				default:
					return gwverify.MockResponse{
						PromptTokens: 900, CompletionTokens: 10, Latency: 15 * time.Millisecond,
						ExtraHeaders: map[string]string{
							"X-Ratelimit-Limit-Tokens":     "3000",
							"X-Ratelimit-Remaining-Tokens": "0",
							"X-Ratelimit-Reset-At":         fixedResetMS,
						},
					}
				}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge2b_%s_%d", name, time.Now().UnixNano())
		store := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge2b"}
		defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

		gw, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k1", QuotaGroup: "acct-ge2b", Provider: "deepseek", APIKey: "sk-ge2b",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: winB, RPM: 50, ITPM: itpmLimit, MaxConcurrency: 6},
			},
			TokenAlgo:      TokenAlgoSlidingBuckets,
			ConcurrencyTTL: 5 * time.Second,
			MaxQueueWait:   200 * time.Millisecond, // short wait so requests blocked by remaining cap get clean 429 from gateway
			Switches:       TestSwitches{DisableMonotonicHeaderCalibration: disableMonotonic},
		}, store)
		if err != nil {
			t.Fatalf("New (%s): %v", name, err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 5 * time.Second}
		p500 := strings.Repeat("a ", 700)
		p900 := strings.Repeat("b ", 1250)

		var wg sync.WaitGroup
		// 1. Launch slow Req 1 (500 tok, 260ms).
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _, _ = sendGWChat(hc, srv.URL+"/chat/completions", "", nil, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": p500}},
			})
		}()
		time.Sleep(25 * time.Millisecond)

		// 2. Launch fast Req 2 & Req 3 (1000 tok each, finish at ~50ms with remaining=500).
		for i := 0; i < 2; i++ {
			_, _, _, _ = sendGWChat(hc, srv.URL+"/chat/completions", "", nil, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": p900}},
			})
		}
		// 3. Wait for slow Req 1 to finish and deliver its STALE remaining=2500 header!
		wg.Wait()

		// 4. Immediately fire 2 more 900-token calls within the SAME 2s period!
		// Non-monotonic control rolled back remaining to 2500 -> lets both through -> 2500+1800=4300 > 3000 (Q2 FAIL)!
		// Monotonic fixed kept remaining=500 -> blocks both cleanly at gateway -> 0 upstream 429s, Q2 PASS!
		for i := 0; i < 2; i++ {
			_, _, _, _ = sendGWChat(hc, srv.URL+"/chat/completions", "", nil, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": p900}},
			})
		}

		upReqs := mock.Requests()
		for _, r := range upReqs {
			if r.StatusCode == 429 {
				up429++
			}
		}
		rep = gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: upReqs,
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:          winB,
			MaxConcurrencyLeaseTTL: 10 * time.Second,
			MaxQueueWait:           200 * time.Millisecond,
			QueueSlack:             150 * time.Millisecond,
		})
		maxITPM = rep.Metrics.ByGroup["acct-ge2b"].MaxSlidingITPM
		t.Logf("GE2-B[%s]: upstreamReqs=%d up429=%d maxITPM=%d/%d Q2=%v Q6=%v",
			name, len(upReqs), up429, maxITPM, itpmLimit, rep.ByID[gwverify.InvariantQ2], rep.ByID[gwverify.InvariantQ6])
		return up429, maxITPM, rep
	}

	ctrlB429, ctrlBMax, ctrlBRep := runOOOHdrArm("control_non_monotonic", true)
	if ctrlBRep.ByID[gwverify.InvariantQ2] || ctrlB429 == 0 {
		t.Fatalf("expected control_non_monotonic to over-issue on stale header (Q2 FAIL, up429>0), got up429=%d maxITPM=%d Q2=%v", ctrlB429, ctrlBMax, ctrlBRep.ByID[gwverify.InvariantQ2])
	}
	fixB429, fixBMax, fixBRep := runOOOHdrArm("fixed_monotonic", false)
	if !fixBRep.ByID[gwverify.InvariantQ2] || !fixBRep.ByID[gwverify.InvariantQ6] || fixB429 != 0 {
		t.Fatalf("expected fixed_monotonic 0 upstream 429 and Q2/Q6 PASS, got up429=%d maxITPM=%d violations=%+v", fixB429, fixBMax, fixBRep.Violations)
	}
}

// TestGE3_KeyAndQuotaGroupFailover verifies GD10 two-layer failover:
//   - Control (single key): 401 revocation stalls 100% of subsequent traffic
//   - Fixed multi-key / multi-quota_group pool:
//     1) 401 on key-1a disables ONLY key-1a; key-1b in same acct-1 + key-2a continue with 0 errors
//     2) 402 on acct-1 disables ENTIRE acct-1 quota_group; traffic fails over to acct-2 with 0 errors
//     3) Sustained 429 on acct-1 puts acct-1 into cooling; traffic shifts to acct-2 with 0 errors
func TestGE3_KeyAndQuotaGroupFailover(t *testing.T) {
	rdb := newTestRedisClient(t)

	// === Control: single key bound ===
	mockSingle := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
		Keys: []gwverify.APIKeyConfig{{Secret: "sk-single", KeyID: "k-single", QuotaGroup: "acct-single"}},
		QuotaGroups: []gwverify.QuotaGroupConfig{
			{QuotaGroup: "acct-single", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
		},
	})
	defer mockSingle.Close()
	prefixS := fmt.Sprintf("llmgw_ge3_single_%d", time.Now().UnixNano())
	storeS := NewRedisQuotaStore(rdb, prefixS)
	defer func() {
		_ = storeS.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-single"})
	}()
	gwSingle, err := New(Config{
		Key: UpstreamKeyConfig{
			KeyID: "k-single", QuotaGroup: "acct-single", Provider: "deepseek", APIKey: "sk-single",
			Endpoint: mockSingle.ChatCompletionsURL(),
			Limits:   BucketLimits{Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
		},
	}, storeS)
	if err != nil {
		t.Fatalf("New single: %v", err)
	}
	srvSingle := httptest.NewServer(gwSingle.Handler())
	defer srvSingle.Close()
	hc := &http.Client{Timeout: 5 * time.Second}

	_ = mockSingle.SetKeyStatus("k-single", gwverify.KeyRevoked401)
	singleOK := 0
	for i := 0; i < 5; i++ {
		st, _, _, err := sendGWChat(hc, srvSingle.URL+"/chat/completions", "", nil, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "ping"}},
		})
		if err == nil && st == 200 {
			singleOK++
		}
	}
	t.Logf("GE3[control_single_key]: post-401 ok=%d/5", singleOK)
	if singleOK != 0 {
		t.Fatalf("expected single-key control to stall completely (0/5), got %d/5", singleOK)
	}

	// === Fixed: 3 keys across 2 quota_groups (acct-1 has k1a+k1b; acct-2 has k2a) ===
	mockPool := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
		Keys: []gwverify.APIKeyConfig{
			{Secret: "sk-1a", KeyID: "k1a", QuotaGroup: "acct-1"},
			{Secret: "sk-1b", KeyID: "k1b", QuotaGroup: "acct-1"},
			{Secret: "sk-2a", KeyID: "k2a", QuotaGroup: "acct-2"},
		},
		QuotaGroups: []gwverify.QuotaGroupConfig{
			{QuotaGroup: "acct-1", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
			{QuotaGroup: "acct-2", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
		},
		BaseLatency: 10 * time.Millisecond,
	})
	defer mockPool.Close()

	prefixP := fmt.Sprintf("llmgw_ge3_pool_%d", time.Now().UnixNano())
	storeP := NewRedisQuotaStore(rdb, prefixP)
	defer func() {
		_ = storeP.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-1"})
		_ = storeP.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-2"})
	}()

	limits := BucketLimits{Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4}
	gwPool, err := New(Config{
		Keys: []UpstreamKeyConfig{
			{KeyID: "k1a", QuotaGroup: "acct-1", Provider: "deepseek", APIKey: "sk-1a", Endpoint: mockPool.ChatCompletionsURL(), Limits: limits},
			{KeyID: "k1b", QuotaGroup: "acct-1", Provider: "deepseek", APIKey: "sk-1b", Endpoint: mockPool.ChatCompletionsURL(), Limits: limits},
			{KeyID: "k2a", QuotaGroup: "acct-2", Provider: "deepseek", APIKey: "sk-2a", Endpoint: mockPool.ChatCompletionsURL(), Limits: limits},
		},
		MaxQueueWait: time.Second,
	}, storeP)
	if err != nil {
		t.Fatalf("New pool: %v", err)
	}
	srvPool := httptest.NewServer(gwPool.Handler())
	defer srvPool.Close()

	// Phase 1: Revoke k1a (401). Client requests MUST all succeed (failover to k1b or k2a), and acct-1 MUST stay healthy!
	_ = mockPool.SetKeyStatus("k1a", gwverify.KeyRevoked401)
	p1Start := time.Now()
	usedK1B := false
	for i := 0; i < 8; i++ {
		st, hdr, _, err := sendGWChat(hc, srvPool.URL+"/chat/completions", "", nil, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "phase1"}},
		})
		if err != nil || st != 200 {
			t.Fatalf("GE3 Phase 1 (401 on k1a) req %d failed: status=%d err=%v", i, st, err)
		}
		if hdr.Get("X-Gateway-Key-ID") == "k1b" {
			usedK1B = true
		}
	}
	p1Dur := time.Since(p1Start)
	if !usedK1B {
		t.Fatalf("expected k1b (same acct-1 quota_group) to serve after k1a 401 revocation")
	}

	// Phase 2: Exhaust acct-1 balance (402). Entire acct-1 quota_group MUST disable and shift 100% to acct-2 (k2a)!
	_ = mockPool.SetQuotaGroupStatus("acct-1", gwverify.KeyExhausted402)
	p2Start := time.Now()
	for i := 0; i < 6; i++ {
		st, hdr, _, err := sendGWChat(hc, srvPool.URL+"/chat/completions", "", nil, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "phase2"}},
		})
		if err != nil || st != 200 {
			t.Fatalf("GE3 Phase 2 (402 on acct-1) req %d failed: status=%d err=%v", i, st, err)
		}
		if hdr.Get("X-Gateway-Quota-Group") != "acct-2" {
			t.Fatalf("expected failover to acct-2, got %q", hdr.Get("X-Gateway-Quota-Group"))
		}
	}
	p2Dur := time.Since(p2Start)

	snaps := gwPool.Pool().Snapshots()
	if snaps[0].QuotaGroup != "acct-1" || snaps[0].Health != GroupHealthDisabled || snaps[0].DisabledKeys != 1 {
		t.Fatalf("expected acct-1 disabled with 1 disabled key (k1a), got %+v", snaps[0])
	}
	if snaps[1].QuotaGroup != "acct-2" || snaps[1].Health != GroupHealthHealthy {
		t.Fatalf("expected acct-2 healthy, got %+v", snaps[1])
	}

	// Phase 3: Sustained 429 on acct-1 -> cooling -> immediate shift to acct-2!
	mock429 := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
		Keys: []gwverify.APIKeyConfig{
			{Secret: "sk-c1", KeyID: "kc1", QuotaGroup: "acct-c1"},
			{Secret: "sk-c2", KeyID: "kc2", QuotaGroup: "acct-c2"},
		},
		QuotaGroups: []gwverify.QuotaGroupConfig{
			{QuotaGroup: "acct-c1", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
			{QuotaGroup: "acct-c2", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
		},
		Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
			if req.QuotaGroup == "acct-c1" {
				return gwverify.MockResponse{Fault: gwverify.Fault429, RetryAfterSecond: 2}
			}
			return gwverify.MockResponse{PromptTokens: 100, CompletionTokens: 20, Latency: 10 * time.Millisecond}
		},
	})
	defer mock429.Close()
	prefixC := fmt.Sprintf("llmgw_ge3_429_%d", time.Now().UnixNano())
	storeC := NewRedisQuotaStore(rdb, prefixC)
	defer func() {
		_ = storeC.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-c1"})
		_ = storeC.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-c2"})
	}()
	gw429, err := New(Config{
		Keys: []UpstreamKeyConfig{
			{KeyID: "kc1", QuotaGroup: "acct-c1", Provider: "deepseek", APIKey: "sk-c1", Endpoint: mock429.ChatCompletionsURL(), Limits: limits},
			{KeyID: "kc2", QuotaGroup: "acct-c2", Provider: "deepseek", APIKey: "sk-c2", Endpoint: mock429.ChatCompletionsURL(), Limits: limits},
		},
		MaxQueueWait: time.Second,
	}, storeC)
	if err != nil {
		t.Fatalf("New 429 pool: %v", err)
	}
	srv429 := httptest.NewServer(gw429.Handler())
	defer srv429.Close()

	p3Start := time.Now()
	for i := 0; i < 8; i++ {
		st, hdr, _, err := sendGWChat(hc, srv429.URL+"/chat/completions", "", nil, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "phase3"}},
		})
		if err != nil || st != 200 || hdr.Get("X-Gateway-Quota-Group") != "acct-c2" {
			t.Fatalf("GE3 Phase 3 (429 cooling failover) req %d failed: st=%d grp=%q err=%v", i, st, hdr.Get("X-Gateway-Quota-Group"), err)
		}
	}
	p3Dur := time.Since(p3Start)
	// Confirm acct-c1 only took at most 1 probe 429 before entering 2s cooling!
	c1Reqs := 0
	for _, r := range mock429.Requests() {
		if r.QuotaGroup == "acct-c1" {
			c1Reqs++
		}
	}
	if c1Reqs > 1 {
		t.Fatalf("expected acct-c1 to enter cooling after 1st 429 (<=1 req), got %d", c1Reqs)
	}

	rep := gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
		UpstreamRequests: mockPool.Requests(),
		GatewayRequests:  gwPool.AuditGatewayRequests(),
		Reservations:     gwPool.AuditReservations(),
		LimitHistory:     mockPool.LimitHistory(),
		RunEnd:           time.Now().UTC(),
	}, gwverify.CheckConfig{
		DefaultWindow:          time.Second,
		MaxConcurrencyLeaseTTL: 15 * time.Second,
		MaxQueueWait:           time.Second,
		QueueSlack:             200 * time.Millisecond,
	})
	t.Logf("GE3[fixed_pool]: phase1(401->k1b)=%v phase2(402->acct-2)=%v phase3(429-cool->acct-c2, c1_probes=%d)=%v Q1=%v Q2=%v Q3=%v Q6=%v",
		p1Dur.Round(time.Millisecond), p2Dur.Round(time.Millisecond), c1Reqs, p3Dur.Round(time.Millisecond),
		rep.ByID[gwverify.InvariantQ1], rep.ByID[gwverify.InvariantQ2], rep.ByID[gwverify.InvariantQ3], rep.ByID[gwverify.InvariantQ6])
	if !rep.Passed {
		t.Fatalf("GE3 fixed_pool invariants failed: %+v", rep.Violations)
	}
}

// TestGE9_NoBlindRetryAfterEOF verifies GD6 / Q5:
//   - Control (EnableBlindRetryOnEOF=true): blindly retries after post-send EOF -> 2 upstream executions in same epoch -> Q5 FAIL
//   - Fixed (GD6 default): returns 502 + X-Gateway-Upstream-Unknown: true without retry -> 1 upstream execution -> Q5/Q6 PASS
//   - Bonus positive: pre-send dial failure (closed port) safely retries on healthy key -> 200 OK, Q5/Q6 PASS
func TestGE9_NoBlindRetryAfterEOF(t *testing.T) {
	rdb := newTestRedisClient(t)

	runEOFArm := func(name string, blindRetry bool) (status int, unknownHdr string, upCount int, rep gwverify.CheckReport) {
		var calls atomic.Int32
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{
				{Secret: "sk-e1", KeyID: "k1", QuotaGroup: "acct-1"},
				{Secret: "sk-e2", KeyID: "k2", QuotaGroup: "acct-2"},
			},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-1", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
				{QuotaGroup: "acct-2", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
			},
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				if calls.Add(1) == 1 {
					return gwverify.MockResponse{Fault: gwverify.FaultDropAfter, PromptTokens: 200, CompletionTokens: 60}
				}
				return gwverify.MockResponse{PromptTokens: 200, CompletionTokens: 60}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge9_%s_%d", name, time.Now().UnixNano())
		store := NewRedisQuotaStore(rdb, prefix)
		defer func() {
			_ = store.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-1"})
			_ = store.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-2"})
		}()

		limits := BucketLimits{Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4}
		gw, err := New(Config{
			Keys: []UpstreamKeyConfig{
				{KeyID: "k1", QuotaGroup: "acct-1", Provider: "deepseek", APIKey: "sk-e1", Endpoint: mock.ChatCompletionsURL(), Limits: limits},
				{KeyID: "k2", QuotaGroup: "acct-2", Provider: "deepseek", APIKey: "sk-e2", Endpoint: mock.ChatCompletionsURL(), Limits: limits},
			},
			MaxQueueWait: time.Second,
			Switches:     TestSwitches{EnableBlindRetryOnEOF: blindRetry},
		}, store)
		if err != nil {
			t.Fatalf("New (%s): %v", name, err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 5 * time.Second}
		st, hdr, _, err := sendGWChat(hc, srv.URL+"/chat/completions", "", map[string]string{
			verify.HeaderTaskID:   "task-ge9",
			verify.HeaderStepSeq:  "1",
			verify.HeaderEpoch:    "1",
			verify.HeaderIntentID: "int-ge9-1",
		}, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "write patch"}},
		})
		if err != nil {
			t.Fatalf("sendGWChat (%s): %v", name, err)
		}

		upReqs := mock.Requests()
		rep = gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: upReqs,
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			Tasks:            []verify.TaskRecord{{ID: "task-ge9", State: verify.TaskLeased, Epoch: 1, OwnerLostCount: 0}},
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:          time.Second,
			MaxConcurrencyLeaseTTL: 15 * time.Second,
			MaxQueueWait:           time.Second,
			QueueSlack:             200 * time.Millisecond,
		})
		t.Logf("GE9[%s]: status=%d unknownHdr=%q upstreamCalls=%d dupExec=%d Q5=%v Q6=%v",
			name, st, hdr.Get("X-Gateway-Upstream-Unknown"), len(upReqs), rep.Metrics.DuplicateExecutedCalls,
			rep.ByID[gwverify.InvariantQ5], rep.ByID[gwverify.InvariantQ6])
		return st, hdr.Get("X-Gateway-Upstream-Unknown"), len(upReqs), rep
	}

	ctrlSt, _, ctrlUp, ctrlRep := runEOFArm("control_blind_retry_on_eof", true)
	if ctrlRep.ByID[gwverify.InvariantQ5] || ctrlUp != 2 || ctrlSt != 200 {
		t.Fatalf("expected control_blind_retry_on_eof to duplicate execution (Q5 FAIL, up=2), got st=%d up=%d Q5=%v", ctrlSt, ctrlUp, ctrlRep.ByID[gwverify.InvariantQ5])
	}

	fixSt, fixUnk, fixUp, fixRep := runEOFArm("fixed_no_blind_retry", false)
	if fixSt != http.StatusBadGateway || fixUnk != "true" || fixUp != 1 || !fixRep.ByID[gwverify.InvariantQ5] || !fixRep.ByID[gwverify.InvariantQ6] {
		t.Fatalf("expected fixed_no_blind_retry to return 502 UpstreamUnknown with 1 call and Q5/Q6 PASS, got st=%d unk=%q up=%d violations=%+v", fixSt, fixUnk, fixUp, fixRep.Violations)
	}

	// Bonus: Pre-send dial error (closed TCP port) MUST safely retry on healthy second key!
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close() // guaranteed ECONNREFUSED before any bytes written!

	mockOK := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
		Keys: []gwverify.APIKeyConfig{{Secret: "sk-ok", KeyID: "k-ok", QuotaGroup: "acct-ok"}},
		QuotaGroups: []gwverify.QuotaGroupConfig{
			{QuotaGroup: "acct-ok", Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4},
		},
	})
	defer mockOK.Close()

	prefixD := fmt.Sprintf("llmgw_ge9_dial_%d", time.Now().UnixNano())
	storeD := NewRedisQuotaStore(rdb, prefixD)
	defer func() {
		_ = storeD.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-dead"})
		_ = storeD.ResetBucket(context.Background(), BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ok"})
	}()
	limits := BucketLimits{Window: time.Second, RPM: 50, ITPM: 50000, MaxConcurrency: 4}
	gwDial, err := New(Config{
		Keys: []UpstreamKeyConfig{
			{KeyID: "k-dead", QuotaGroup: "acct-dead", Provider: "deepseek", APIKey: "sk-dead", Endpoint: "http://" + deadAddr + "/chat/completions", Limits: limits},
			{KeyID: "k-ok", QuotaGroup: "acct-ok", Provider: "deepseek", APIKey: "sk-ok", Endpoint: mockOK.ChatCompletionsURL(), Limits: limits},
		},
		MaxQueueWait: time.Second,
	}, storeD)
	if err != nil {
		t.Fatalf("New dial: %v", err)
	}
	srvDial := httptest.NewServer(gwDial.Handler())
	defer srvDial.Close()

	st, _, _, err := sendGWChat(&http.Client{Timeout: 5 * time.Second}, srvDial.URL+"/chat/completions", "", map[string]string{
		verify.HeaderTaskID:   "task-dial",
		verify.HeaderStepSeq:  "1",
		verify.HeaderEpoch:    "1",
		verify.HeaderIntentID: "int-dial-1",
	}, map[string]any{
		"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "dial retry"}},
	})
	if err != nil || st != 200 || len(mockOK.Requests()) != 1 {
		t.Fatalf("expected pre-send dial error to safely retry on healthy key (200 OK, 1 upstream call), got st=%d err=%v up=%d", st, err, len(mockOK.Requests()))
	}
	t.Logf("GE9[safe_dial_retry]: pre-send ECONNREFUSED safely retried on healthy key -> 200 OK (upstreamCalls=%d)", len(mockOK.Requests()))
}
