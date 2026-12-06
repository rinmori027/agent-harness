package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

func newTestRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr:         "127.0.0.1:6379",
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("local Redis 127.0.0.1:6379 unavailable (%v)", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func sendGWChat(client *http.Client, url, authToken string, headers map[string]string, body map[string]any) (int, http.Header, []byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return 0, nil, nil, err
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if authToken != "" {
		req.Header.Set("Authorization", "Bearer "+authToken)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	data, readErr := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, data, readErr
}

func TestRedisQuotaStore_IdempotentSettleAndHashTag(t *testing.T) {
	rdb := newTestRedisClient(t)
	prefix := fmt.Sprintf("llmgw_unit_%d", time.Now().UnixNano())
	store := NewRedisQuotaStore(rdb, prefix)
	bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-unit"}
	defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

	// Verify Redis Cluster hash-tag compatibility across all bucket keys.
	keys := store.keysFor(bucket)
	for _, k := range keys {
		if !strings.Contains(k, "{deepseek:deepseek-flash:acct-unit}") {
			t.Fatalf("key %q missing cluster hash tag", k)
		}
	}

	limits := BucketLimits{Window: time.Second, RPM: 10, ITPM: 1000, OTPM: 500, MaxConcurrency: 2}
	res, err := store.Reserve(context.Background(), ReserveRequest{
		ResID: "res-idemp-1", KeyID: "k1", Bucket: bucket, Limits: limits,
		EstITPM: 400, EstOTPM: 200, ConcurrencyTTL: 5 * time.Second, Algo: TokenAlgoSlidingBuckets,
	})
	if err != nil || !res.Allowed || res.InFlight != 1 {
		t.Fatalf("Reserve failed: res=%+v err=%v", res, err)
	}

	// First settle succeeds; second settle MUST be a no-op (Q6 no double settlement).
	ok1, err := store.Settle(context.Background(), bucket, "res-idemp-1", SettleOK, 350, 100, limits)
	if err != nil || !ok1 {
		t.Fatalf("first Settle failed: ok=%v err=%v", ok1, err)
	}
	ok2, err := store.Settle(context.Background(), bucket, "res-idemp-1", SettleOK, 350, 100, limits)
	if err != nil || ok2 {
		t.Fatalf("second Settle must be idempotent no-op, got ok=%v err=%v", ok2, err)
	}

	inFlight, err := store.InFlightCount(context.Background(), bucket, true)
	if err != nil || inFlight != 0 {
		t.Fatalf("expected 0 in-flight after settle, got %d (err=%v)", inFlight, err)
	}
	audits := store.AuditReservations()
	if len(audits) != 1 || audits[0].SettlementCount != 1 {
		t.Fatalf("expected 1 audit with SettlementCount=1, got %+v", audits)
	}
}

// TestGE1_MultiDimStormAndLargeContext compares 4 arms under mixed 40K-token
// large-context + 1K-token small requests (closing SPEC Open Question #2):
//   1. control_rpm_only: ignores ITPM -> hits upstream ITPM 429s, Q2 FAIL
//   2. control_small_burst_gcra: small tau (0.2*W) -> 40K requests livelock (0% big completion)
//   3. candidate_debt_gcra: 40K succeeds, but sliding-window ITPM surges past L (Q2 FAIL on strict sliding upstream)
//   4. candidate_sliding_buckets: conservative sub-buckets + big-request barrier -> Q1/Q2/Q3/Q6 PASS, 100% 40K completion
func TestGE1_MultiDimStormAndLargeContext(t *testing.T) {
	rdb := newTestRedisClient(t)

	const (
		window     = time.Second
		rpmLimit   = 40
		itpmLimit  = int64(60000)
		maxConc    = 6
		smallCalls = 36
		bigCalls   = 3
	)

	// Construct payloads whose local EstimateInputTokens closely matches 1K and 40K.
	smallPrompt := strings.Repeat("func step(x int) int { return x + 1 }\n", 85)          // ~1,000 tokens
	bigPrompt := strings.Repeat("func longContext(x int) int { return x + 1 }\n", 3020) // ~40,000 tokens
	estSmall := EstimateInputTokens([]map[string]any{{"role": "user", "content": smallPrompt}}, nil)
	estBig := EstimateInputTokens([]map[string]any{{"role": "user", "content": bigPrompt}}, nil)
	t.Logf("GE1 calibrated payload estimates: small=%d tok, big=%d tok (ITPM limit=%d/1s)", estSmall, estBig, itpmLimit)

	type armResult struct {
		name           string
		smallOK        int
		bigOK          int
		big429Livelock int
		bigMaxLatency  time.Duration
		upstream429    int
		maxSlidingITPM int64
		itpmUtilPct    float64
		elapsed        time.Duration
		report         gwverify.CheckReport
	}

	runArm := func(name string, algo TokenAlgo, disableBigBarrier bool) armResult {
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge1", KeyID: "k1", QuotaGroup: "acct-ge1"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge1", Window: window, RPM: rpmLimit, ITPM: itpmLimit, MaxConcurrency: maxConc},
			},
			BaseLatency: 20 * time.Millisecond,
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				// Use exact computed input tokens (= G-M0 calibrated) so mock and gateway agree on token basis.
				return gwverify.MockResponse{PromptTokens: req.ComputedInputTokens, CompletionTokens: 30}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge1_%s_%d", name, time.Now().UnixNano())
		store := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge1"}
		defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

		gw, err := New(Config{
			InternalAuthToken: "internal-ge1",
			Key: UpstreamKeyConfig{
				KeyID:      "k1",
				QuotaGroup: "acct-ge1",
				Provider:   "deepseek",
				APIKey:     "sk-ge1",
				Endpoint:   mock.ChatCompletionsURL(),
				Limits:     BucketLimits{Window: window, RPM: rpmLimit, ITPM: itpmLimit, MaxConcurrency: maxConc},
			},
			TokenAlgo:      algo,
			SubBuckets:     20,
			SmallBurstBPS:  2000, // 0.20 * W = 12,000 tokens burst cap (smaller than 40K!)
			ConcurrencyTTL: 10 * time.Second,
			MaxQueueWait: 2500 * time.Millisecond,
			Switches: TestSwitches{
				DisableBigBarrier:               disableBigBarrier,
				DisableAIMDAndHeaderCalibration: true, // GE1 isolates TokenAlgo under fixed known limits
			},
		}, store)
		if err != nil {
			t.Fatalf("New gateway (%s): %v", name, err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 10 * time.Second}
		start := time.Now()

		var smallOK, bigOK, bigLivelock atomic.Int32
		var bigMaxLatNS atomic.Int64
		var wg sync.WaitGroup

		// Launch 6 small-request workers (24 small calls total).
		smallCh := make(chan int, smallCalls)
		for i := 0; i < smallCalls; i++ {
			smallCh <- i
		}
		close(smallCh)
		for w := 0; w < 6; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range smallCh {
					for attempt := 0; attempt < 4; attempt++ {
						status, _, _, err := sendGWChat(hc, srv.URL+"/chat/completions", "internal-ge1", nil, map[string]any{
							"model": "deepseek-flash", "max_tokens": 128,
							"messages": []map[string]any{{"role": "user", "content": smallPrompt}},
						})
						if err == nil && status == 200 {
							smallOK.Add(1)
							break
						}
						if status == 429 {
							time.Sleep(120 * time.Millisecond)
							continue
						}
						break
					}
				}
			}()
		}

		// Launch 2 big-context workers (3 × 40K calls) staggered slightly after small traffic starts
		// so Debt GCRA encounters the real mixed-traffic sliding window boundary!
		bigCh := make(chan int, bigCalls)
		for i := 0; i < bigCalls; i++ {
			bigCh <- i
		}
		close(bigCh)
		for w := 0; w < 2; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				time.Sleep(80 * time.Millisecond)
				for range bigCh {
					callStart := time.Now()
					for attempt := 0; attempt < 6; attempt++ {
						status, hdr, _, err := sendGWChat(hc, srv.URL+"/chat/completions", "internal-ge1", nil, map[string]any{
							"model": "deepseek-flash", "max_tokens": 128,
							"messages": []map[string]any{{"role": "user", "content": bigPrompt}},
						})
						if err == nil && status == 200 {
							bigOK.Add(1)
							lat := time.Since(callStart).Nanoseconds()
							for {
								old := bigMaxLatNS.Load()
								if lat <= old || bigMaxLatNS.CompareAndSwap(old, lat) {
									break
								}
							}
							break
						}
						if hdr != nil && strings.HasSuffix(hdr.Get("X-Gateway-Denied-By"), "_livelock") {
							bigLivelock.Add(1)
							break
						}
						if status == 429 {
							time.Sleep(150 * time.Millisecond)
							continue
						}
						break
					}
				}
			}()
		}

		wg.Wait()
		elapsed := time.Since(start)

		upReqs := mock.Requests()
		var total200In int64
		up429 := 0
		for _, r := range upReqs {
			if r.StatusCode == 200 {
				total200In += r.InputTokens
			}
			if r.StatusCode == 429 {
				up429++
			}
		}
		ev := gwverify.GatewayEvidence{
			UpstreamRequests: upReqs,
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}
		rep := gwverify.CheckGatewayInvariants(ev, gwverify.CheckConfig{
			DefaultWindow:          window,
			MaxConcurrencyLeaseTTL: 15 * time.Second,
			MaxQueueWait:           2500 * time.Millisecond,
			QueueSlack:             250 * time.Millisecond,
		})
		utilPct := (float64(total200In) / (float64(itpmLimit) * elapsed.Seconds())) * 100.0
		gm := rep.Metrics.ByGroup["acct-ge1"]
		res := armResult{
			name:           name,
			smallOK:        int(smallOK.Load()),
			bigOK:          int(bigOK.Load()),
			big429Livelock: int(bigLivelock.Load()),
			bigMaxLatency:  time.Duration(bigMaxLatNS.Load()),
			upstream429:    up429,
			maxSlidingITPM: gm.MaxSlidingITPM,
			itpmUtilPct:    utilPct,
			elapsed:        elapsed,
			report:         rep,
		}
		t.Logf("GE1[%s]: elapsed=%v smallOK=%d/%d bigOK=%d/%d bigMaxLat=%v bigLivelock=%d up429=%d maxITPM=%d/%d util=%.1f%% Q1=%v Q2=%v Q3=%v Q6=%v",
			res.name, res.elapsed.Round(time.Millisecond), res.smallOK, smallCalls, res.bigOK, bigCalls,
			res.bigMaxLatency.Round(time.Millisecond), res.big429Livelock, res.upstream429, res.maxSlidingITPM, itpmLimit, res.itpmUtilPct,
			rep.ByID[gwverify.InvariantQ1], rep.ByID[gwverify.InvariantQ2], rep.ByID[gwverify.InvariantQ3], rep.ByID[gwverify.InvariantQ6])
		return res
	}

	rRPMOnly := runArm("control_rpm_only", TokenAlgoRPMOnly, false)
	rSmallBurst := runArm("control_small_burst_gcra", TokenAlgoSmallBurstGCRA, false)
	rDebtGCRA := runArm("candidate_debt_gcra", TokenAlgoDebtGCRA, false)
	rSlidingNoBarrier := runArm("sliding_buckets_no_barrier", TokenAlgoSlidingBuckets, true)
	rSliding := runArm("candidate_sliding_buckets", TokenAlgoSlidingBuckets, false)

	// Assertions proving each control fails as predicted and sliding_buckets passes cleanly:
	if rRPMOnly.report.ByID[gwverify.InvariantQ2] || rRPMOnly.upstream429 == 0 {
		t.Fatalf("expected control_rpm_only to violate Q2 and hit upstream 429s, got Q2=%v up429=%d", rRPMOnly.report.ByID[gwverify.InvariantQ2], rRPMOnly.upstream429)
	}
	if rSmallBurst.bigOK != 0 || rSmallBurst.big429Livelock != bigCalls {
		t.Fatalf("expected control_small_burst_gcra to livelock all 40K calls (0/%d), got bigOK=%d livelock=%d", bigCalls, rSmallBurst.bigOK, rSmallBurst.big429Livelock)
	}
	if rDebtGCRA.bigOK != bigCalls {
		t.Fatalf("expected debt_gcra to avoid 40K livelock, got bigOK=%d/%d", rDebtGCRA.bigOK, bigCalls)
	}
	if rDebtGCRA.report.ByID[gwverify.InvariantQ2] {
		t.Fatalf("expected debt_gcra to expose sliding-window L+40K surge (Q2 FAIL), got maxITPM=%d/%d", rDebtGCRA.maxSlidingITPM, itpmLimit)
	}
	_ = rSlidingNoBarrier
	if rSliding.smallOK != smallCalls || rSliding.bigOK != bigCalls {
		t.Fatalf("expected sliding_buckets to complete all small (%d/%d) and 40K (%d/%d) calls", rSliding.smallOK, smallCalls, rSliding.bigOK, bigCalls)
	}
	if rSliding.upstream429 != 0 {
		t.Fatalf("expected sliding_buckets to have 0 upstream 429s, got %d", rSliding.upstream429)
	}
	if !rSliding.report.ByID[gwverify.InvariantQ1] || !rSliding.report.ByID[gwverify.InvariantQ2] ||
		!rSliding.report.ByID[gwverify.InvariantQ3] || !rSliding.report.ByID[gwverify.InvariantQ6] {
		t.Fatalf("expected sliding_buckets Q1/Q2/Q3/Q6 all PASS, got violations: %+v", rSliding.report.Violations)
	}
}

// TestGE5HelperGatewayProcess is invoked as a real OS child process by TestGE5_LongInferenceAndSIGKILLCrash
// so the parent can inject a genuine SIGKILL (kill -9) mid-flight.
func TestGE5HelperGatewayProcess(t *testing.T) {
	if os.Getenv("GE5_CHILD_GATEWAY") != "1" {
		return
	}
	upstreamURL := os.Getenv("GE5_UPSTREAM_URL")
	prefix := os.Getenv("GE5_REDIS_PREFIX")
	ttlMS, _ := strconv.Atoi(os.Getenv("GE5_CONC_TTL_MS"))
	disableTTL := os.Getenv("GE5_DISABLE_TTL") == "1"

	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	store := NewRedisQuotaStore(rdb, prefix)
	gw, err := New(Config{
		Key: UpstreamKeyConfig{
			KeyID:      "k-ge5",
			QuotaGroup: "acct-ge5",
			Provider:   "deepseek",
			APIKey:     "sk-ge5",
			Endpoint:   upstreamURL,
			Limits:     BucketLimits{Window: time.Second, RPM: 100, ITPM: 100000, MaxConcurrency: 1},
		},
		TokenAlgo:        TokenAlgoSlidingBuckets,
		ConcurrencyTTL:   time.Duration(ttlMS) * time.Millisecond,
		WatchdogInterval: 60 * time.Millisecond,
		MaxQueueWait:     time.Second,
		Switches:         TestSwitches{DisableConcurrencyTTL: disableTTL},
	}, store)
	if err != nil {
		fmt.Fprintf(os.Stderr, "child gateway init: %v\n", err)
		os.Exit(2)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "child listen: %v\n", err)
		os.Exit(2)
	}
	// Print listen address on stdout so parent knows the child is ready.
	fmt.Printf("READY %s\n", ln.Addr().String())
	_ = http.Serve(ln, gw.Handler())
}

// TestGE5_LongInferenceAndSIGKILLCrash validates:
//   Part A (Long Inference > ConcurrencyTTL):
//     - Control (DisableWatchdog=true): short 180ms TTL expires during 500ms call -> 2nd caller breaches MaxConcurrency=1 (Q3 FAIL!)
//     - Fixed (Watchdog=60ms): holds slot across 500ms call -> 2nd caller waits and succeeds (0 429s, Q3/Q6 PASS)
//   Part B (Real OS subprocess SIGKILL):
//     - Control (DisableConcurrencyTTL=true): after kill -9, Redis slot stays leaked at in_flight=1 permanently
//     - Fixed (ConcurrencyTTL=200ms): after kill -9, slot auto-expires within ~200ms and surviving Gateway replica immediately succeeds
func TestGE5_LongInferenceAndSIGKILLCrash(t *testing.T) {
	rdb := newTestRedisClient(t)

	// === Part A: Long inference exceeding short concurrency TTL ===
	runLongInference := func(name string, disableWatchdog bool) (gwverify.CheckReport, int) {
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge5a", KeyID: "k1", QuotaGroup: "acct-ge5a"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge5a", Window: 5 * time.Second, RPM: 100, ITPM: 100000, MaxConcurrency: 1},
			},
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				if req.RequestSeq == 1 {
					return gwverify.MockResponse{Latency: 500 * time.Millisecond, PromptTokens: 100, CompletionTokens: 40}
				}
				return gwverify.MockResponse{Latency: 40 * time.Millisecond, PromptTokens: 100, CompletionTokens: 40}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge5a_%s_%d", name, time.Now().UnixNano())
		store := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge5a"}
		defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

		gw, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k1", QuotaGroup: "acct-ge5a", Provider: "deepseek", APIKey: "sk-ge5a",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: 5 * time.Second, RPM: 100, ITPM: 100000, MaxConcurrency: 1},
			},
			TokenAlgo:        TokenAlgoSlidingBuckets,
			ConcurrencyTTL:   180 * time.Millisecond, // deliberately shorter than 500ms inference!
			WatchdogInterval: 55 * time.Millisecond,
			MaxQueueWait:     2 * time.Second,
			Switches:         TestSwitches{DisableWatchdog: disableWatchdog},
		}, store)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 5 * time.Second}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, _, _ = sendGWChat(hc, srv.URL+"/chat/completions", "", nil, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "long reasoning"}},
			})
		}()
		// Launch 2nd call AFTER 180ms short TTL has elapsed, while 1st 500ms call is still running!
		time.Sleep(240 * time.Millisecond)
		go func() {
			defer wg.Done()
			_, _, _, _ = sendGWChat(hc, srv.URL+"/chat/completions", "", nil, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "second call"}},
			})
		}()
		wg.Wait()

		upReqs := mock.Requests()
		conc429 := 0
		for _, r := range upReqs {
			if r.StatusCode == 429 && r.RejectedByDim == "concurrency" {
				conc429++
			}
		}
		rep := gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: upReqs,
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:          5 * time.Second,
			MaxConcurrencyLeaseTTL: time.Second,
			MaxQueueWait:           2 * time.Second,
			QueueSlack:             200 * time.Millisecond,
		})
		t.Logf("GE5-A[%s]: conc429=%d maxInFlight=%d Q3=%v Q6=%v",
			name, conc429, rep.Metrics.ByGroup["acct-ge5a"].MaxInFlight, rep.ByID[gwverify.InvariantQ3], rep.ByID[gwverify.InvariantQ6])
		return rep, conc429
	}

	ctrlA, ctrlConc429 := runLongInference("control_no_watchdog", true)
	if ctrlA.ByID[gwverify.InvariantQ3] || ctrlConc429 == 0 {
		t.Fatalf("expected control_no_watchdog to breach concurrency (Q3 FAIL, conc429>0), got Q3=%v conc429=%d", ctrlA.ByID[gwverify.InvariantQ3], ctrlConc429)
	}
	fixA, fixConc429 := runLongInference("fixed_with_watchdog", false)
	if !fixA.ByID[gwverify.InvariantQ3] || !fixA.ByID[gwverify.InvariantQ6] || fixConc429 != 0 {
		t.Fatalf("expected fixed_with_watchdog Q3/Q6 PASS and 0 conc429, got conc429=%d violations=%+v", fixConc429, fixA.Violations)
	}

	// === Part B: Real OS Subprocess Gateway SIGKILL Crash Recovery ===
	runSIGKILL := func(name string, disableTTL bool) (recovered bool, recoverLatency time.Duration, leakedInFlight int64) {
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge5", KeyID: "k-ge5", QuotaGroup: "acct-ge5"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge5", Window: 5 * time.Second, RPM: 100, ITPM: 100000, MaxConcurrency: 1},
			},
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				if req.RequestSeq == 1 {
					// Hold first request open so child gateway is killed while holding concurrency slot.
					return gwverify.MockResponse{Latency: 3 * time.Second, PromptTokens: 100, CompletionTokens: 20}
				}
				return gwverify.MockResponse{Latency: 15 * time.Millisecond, PromptTokens: 100, CompletionTokens: 20}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge5b_%s_%d", name, time.Now().UnixNano())
		store := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge5"}
		defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

		cmd := exec.Command(os.Args[0], "-test.run=^TestGE5HelperGatewayProcess$")
		cmd.Env = append(os.Environ(),
			"GE5_CHILD_GATEWAY=1",
			"GE5_UPSTREAM_URL="+mock.ChatCompletionsURL(),
			"GE5_REDIS_PREFIX="+prefix,
			"GE5_CONC_TTL_MS=220",
			fmt.Sprintf("GE5_DISABLE_TTL=%d", boolToInt(disableTTL)),
		)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("StdoutPipe: %v", err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatalf("start child gateway: %v", err)
		}
		defer func() {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}()

		// Read "READY <addr>\n"
		buf := make([]byte, 256)
		n, err := stdout.Read(buf)
		if err != nil {
			t.Fatalf("read child ready: %v", err)
		}
		line := strings.TrimSpace(string(buf[:n]))
		addr := strings.TrimPrefix(line, "READY ")
		if addr == line || addr == "" {
			t.Fatalf("unexpected child ready line: %q", line)
		}

		// Send request to child gateway in background so it reserves the slot and blocks on upstream.
		go func() {
			hc := &http.Client{Timeout: 5 * time.Second}
			_, _, _, _ = sendGWChat(hc, "http://"+addr+"/chat/completions", "", nil, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "victim call"}},
			})
		}()

		// Wait until child has acquired the concurrency slot in Redis.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			cnt, _ := store.InFlightCount(context.Background(), bucket, false)
			if cnt == 1 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if cnt, _ := store.InFlightCount(context.Background(), bucket, false); cnt != 1 {
			t.Fatalf("child gateway never reserved concurrency slot (in_flight=%d)", cnt)
		}

		// Inject REAL SIGKILL (kill -9) into the child gateway OS process!
		killAt := time.Now()
		if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatalf("SIGKILL child: %v", err)
		}
		_, _ = cmd.Process.Wait()

		// Surviving gateway replica attempts a new request sharing the same Redis bucket!
		survivor, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k-ge5", QuotaGroup: "acct-ge5", Provider: "deepseek", APIKey: "sk-ge5",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: 5 * time.Second, RPM: 100, ITPM: 100000, MaxConcurrency: 1},
			},
			TokenAlgo:      TokenAlgoSlidingBuckets,
			ConcurrencyTTL: 220 * time.Millisecond,
			MaxQueueWait:   650 * time.Millisecond,
			Switches:       TestSwitches{DisableConcurrencyTTL: disableTTL},
		}, store)
		if err != nil {
			t.Fatalf("New survivor: %v", err)
		}
		survivorSrv := httptest.NewServer(survivor.Handler())
		defer survivorSrv.Close()

		status, _, _, err := sendGWChat(&http.Client{Timeout: 3 * time.Second}, survivorSrv.URL+"/chat/completions", "", nil, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "post-crash call"}},
		})
		recoverLatency = time.Since(killAt)
		recovered = (err == nil && status == 200)
		leakedInFlight, _ = store.InFlightCount(context.Background(), bucket, !disableTTL)
		t.Logf("GE5-B[%s]: SIGKILL recovered=%v latency=%v remaining_in_flight=%d status=%d",
			name, recovered, recoverLatency.Round(time.Millisecond), leakedInFlight, status)
		return recovered, recoverLatency, leakedInFlight
	}

	ctrlRec, _, ctrlLeaked := runSIGKILL("control_no_ttl_leak", true)
	if ctrlRec || ctrlLeaked != 1 {
		t.Fatalf("expected control_no_ttl_leak to permanently leak slot (recovered=false, in_flight=1), got recovered=%v in_flight=%d", ctrlRec, ctrlLeaked)
	}
	fixRec, fixLat, fixLeaked := runSIGKILL("fixed_short_ttl_recovery", false)
	if !fixRec || fixLeaked != 0 || fixLat > 600*time.Millisecond {
		t.Fatalf("expected fixed_short_ttl_recovery to recover within 600ms with 0 leaked slots, got recovered=%v lat=%v leaked=%d", fixRec, fixLat, fixLeaked)
	}
}

// TestGE7_OTPMReservationComparison compares 4 OTPM pre-reservation strategies
// under steady-state concurrent load (8 workers, 150ms inference latency, 3.0s
// active window) with a realistic bimodal Coding Agent output distribution
// (closing SPEC Open Question #3):
//   1. control_max_tokens (max_tokens=2048)
//   2. fixed_200 (optimistic fixed estimate)
//   3. p75_margin_10 (GD4 default)
//   4. p90_margin_10 (Open Question #3 candidate)
func TestGE7_OTPMReservationComparison(t *testing.T) {
	rdb := newTestRedisClient(t)

	const (
		window       = time.Second
		otpmLimit    = int64(3200) // per 1s window
		maxTokens    = 2048
		activeWindow = 3 * time.Second
		workers      = 8
	)
	// Realistic deterministic bimodal Coding Agent completion_tokens pattern:
	// 70% short tool calls (140..240), 15% medium edits (340..440), 15% long diffs (680..960).
	outputPattern := []int64{
		150, 180, 210, 160, 360, 190, 220, 720, 140, 880,
		170, 200, 150, 400, 180, 230, 680, 190, 440, 960,
	}

	type ge7Metrics struct {
		name           string
		completed      int
		elapsed        time.Duration
		otpmUtilPct    float64
		otpmOvershoot  float64
		otpm429Count   int
		otpm429RatePct float64
		totalActualOut int64
	}

	runArm := func(name string, otpmCfg OTPMConfig) ge7Metrics {
		var seq atomic.Int64
		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge7", KeyID: "k1", QuotaGroup: "acct-ge7"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge7", Window: window, RPM: 100, ITPM: 200000, OTPM: otpmLimit, MaxConcurrency: 8},
			},
			BaseLatency: 150 * time.Millisecond,
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				idx := int(seq.Add(1)-1) % len(outputPattern)
				return gwverify.MockResponse{PromptTokens: 200, CompletionTokens: outputPattern[idx]}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge7_%s_%d", name, time.Now().UnixNano())
		store := NewRedisQuotaStore(rdb, prefix)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge7"}
		defer func() { _ = store.ResetBucket(context.Background(), bucket) }()

		gw, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k1", QuotaGroup: "acct-ge7", Provider: "deepseek", APIKey: "sk-ge7",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: window, RPM: 100, ITPM: 200000, OTPM: otpmLimit, MaxConcurrency: 8},
			},
			TokenAlgo:      TokenAlgoSlidingBuckets,
			OTPMConfig:     otpmCfg,
			ConcurrencyTTL: 10 * time.Second,
			MaxQueueWait:   500 * time.Millisecond,
		}, store)
		if err != nil {
			t.Fatalf("New (%s): %v", name, err)
		}
		// Warm up tracker with representative history so steady-state P75/P90 is measured cleanly.
		for _, s := range outputPattern {
			gw.otpm.Observe("coding", "deepseek-flash", s)
		}

		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 5 * time.Second}
		start := time.Now()
		armDeadline := start.Add(activeWindow)

		var completed atomic.Int32
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(armDeadline) {
					status, _, _, err := sendGWChat(hc, srv.URL+"/chat/completions", "", map[string]string{
						"X-Harness-Task-Kind": "coding",
					}, map[string]any{
						"model":      "deepseek-flash",
						"max_tokens": maxTokens,
						"messages":   []map[string]any{{"role": "user", "content": "patch function"}},
					})
					if err == nil && status == 200 {
						completed.Add(1)
						continue
					}
					if status == 429 {
						time.Sleep(40 * time.Millisecond)
						continue
					}
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)

		upReqs := mock.Requests()
		var totalOut int64
		for _, r := range upReqs {
			if r.StatusCode == 200 {
				totalOut += r.OutputTokens
			}
		}
		rep := gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: upReqs,
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:          window,
			MaxConcurrencyLeaseTTL: 15 * time.Second,
			MaxQueueWait:           500 * time.Millisecond,
			QueueSlack:             200 * time.Millisecond,
		})
		gm := rep.Metrics.ByGroup["acct-ge7"]
		rate429 := 0.0
		if gm.RequestCount > 0 {
			rate429 = (float64(gm.OTPM429Count) / float64(gm.RequestCount)) * 100.0
		}
		m := ge7Metrics{
			name:           name,
			completed:      int(completed.Load()),
			elapsed:        elapsed,
			otpmUtilPct:    (float64(totalOut) / (float64(otpmLimit) * elapsed.Seconds())) * 100.0,
			otpmOvershoot:  gm.OTPMOvershootRatio * 100.0,
			otpm429Count:   gm.OTPM429Count,
			otpm429RatePct: rate429,
			totalActualOut: totalOut,
		}
		t.Logf("GE7[%s]: completed=%d elapsed=%v actualOut=%d util=%.1f%% overshoot=%.1f%% otpm429=%d (%.1f%%) Q6=%v",
			m.name, m.completed, m.elapsed.Round(time.Millisecond), m.totalActualOut,
			m.otpmUtilPct, m.otpmOvershoot, m.otpm429Count, m.otpm429RatePct, rep.ByID[gwverify.InvariantQ6])
		if !rep.ByID[gwverify.InvariantQ6] {
			t.Fatalf("GE7[%s] Q6 failed: %+v", name, rep.Violations)
		}
		return m
	}

	mMax := runArm("control_max_tokens", OTPMConfig{Mode: OTPMModeMaxTokens})
	mFixed := runArm("fixed_200", OTPMConfig{Mode: OTPMModeFixed, FixedEstimate: 200})
	mP75 := runArm("p75_margin_10", OTPMConfig{Mode: OTPMModeP75, SafetyMargin: 1.10, FixedEstimate: 256, MinSamples: 5})
	mP90 := runArm("p90_margin_10", OTPMConfig{Mode: OTPMModeP90, SafetyMargin: 1.10, FixedEstimate: 256, MinSamples: 5})

	// Control max_tokens reserves 2048/3200 per in-flight call -> can only admit 1 concurrent call -> dramatically lower util!
	if mMax.otpmUtilPct >= mP75.otpmUtilPct {
		t.Fatalf("expected p75_margin_10 util (%.1f%%) > control_max_tokens util (%.1f%%)", mP75.otpmUtilPct, mMax.otpmUtilPct)
	}
	if mP75.completed == 0 || mP90.completed == 0 {
		t.Fatalf("expected P75 (%d) and P90 (%d) to complete requests", mP75.completed, mP90.completed)
	}
	_ = mFixed
}
