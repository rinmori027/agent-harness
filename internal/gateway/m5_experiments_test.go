package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/secacy/agent-harness/internal/dist/store"
	"github.com/secacy/agent-harness/internal/dist/verify"
	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// TestGE4_RedisFaultFailOpenAndRecovery validates GD9 across 2 stateless gateway
// replicas sharing a Redis instance behind verify.TCPFaultProxy:
//   - control_fail_closed: Redis blackhole/disconnect causes 100% outage (0 OK during fault)
//   - fixed_fail_open_conservative: automatic switch to local (limit / replicas * 0.8),
//     continuous 200 OK during outage, bounded rate (Q1/Q2/Q3/Q6 PASS), and smooth recovery
func TestGE4_RedisFaultFailOpenAndRecovery(t *testing.T) {
	// Confirm local Redis is running before attaching TCPFaultProxy.
	_ = newTestRedisClient(t)

	const (
		window    = time.Second
		rpmLimit  = 20
		itpmLimit = int64(24000)
		maxConc   = 6
		replicas  = 2
	)
	prompt1K := strings.Repeat("func taskStep(n int) int { return n + 1 }\n", 75) // ~900 tokens

	type ge4Result struct {
		preOK        int
		outageOK     int
		outage503    int
		postOK       int
		degradedSeen bool
		degradeCnt   int
		recoverCnt   int
		stillDegrade bool
		rep          gwverify.CheckReport
	}

	runArm := func(name string, failClosed bool) ge4Result {
		proxy, err := verify.NewTCPFaultProxy("127.0.0.1:6379")
		if err != nil {
			t.Fatalf("NewTCPFaultProxy: %v", err)
		}
		defer proxy.Close()

		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge4", KeyID: "k1", QuotaGroup: "acct-ge4"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge4", Window: window, RPM: rpmLimit, ITPM: itpmLimit, MaxConcurrency: maxConc},
			},
			BaseLatency: 15 * time.Millisecond,
			Rule: func(req gwverify.MockRequest) gwverify.MockResponse {
				return gwverify.MockResponse{PromptTokens: req.ComputedInputTokens, CompletionTokens: 20}
			},
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge4_%s_%d", name, time.Now().UnixNano())
		directRDB := newTestRedisClient(t)
		bucket := BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge4"}
		defer func() {
			_ = NewRedisQuotaStore(directRDB, prefix).ResetBucket(context.Background(), bucket)
		}()

		// Build 2 independent stateless Gateway replicas sharing the proxied Redis.
		var gws []*Gateway
		var stores []*FailoverQuotaStore
		var srvs []*httptest.Server
		for i := 0; i < replicas; i++ {
			rdb := redis.NewClient(&redis.Options{
				Addr:         proxy.Addr(),
				DialTimeout:  120 * time.Millisecond,
				ReadTimeout:  120 * time.Millisecond,
				WriteTimeout: 120 * time.Millisecond,
				MaxRetries:   -1, // disable go-redis implicit retries (0 = default 3 retries)
			})
			t.Cleanup(func() { _ = rdb.Close() })

			primary := NewRedisQuotaStore(rdb, prefix)
			fStore := NewFailoverQuotaStore(primary, FailoverConfig{
				FailClosed:    failClosed,
				ReplicaCount:  replicas,
				DegradedScale: 0.80,
				RecoveryScale: 0.80,
				ProbeInterval: 180 * time.Millisecond,
				ProbeTimeout:  100 * time.Millisecond,
			})
			gw, err := New(Config{
				Key: UpstreamKeyConfig{
					KeyID: "k1", QuotaGroup: "acct-ge4", Provider: "deepseek", APIKey: "sk-ge4",
					Endpoint: mock.ChatCompletionsURL(),
					Limits:   BucketLimits{Window: window, RPM: rpmLimit, ITPM: itpmLimit, MaxConcurrency: maxConc},
				},
				TokenAlgo:      TokenAlgoSlidingBuckets,
				ConcurrencyTTL: 350 * time.Millisecond, // short TTL so any mid-outage unsettled Redis lease cleanly expires by RunEnd
				MaxQueueWait:   350 * time.Millisecond,
			}, fStore)
			if err != nil {
				t.Fatalf("New replica %d: %v", i, err)
			}
			srv := httptest.NewServer(gw.Handler())
			t.Cleanup(srv.Close)
			gws = append(gws, gw)
			stores = append(stores, fStore)
			srvs = append(srvs, srv)
		}

		var phase atomic.Int32 // 0=healthy, 1=outage(blackhole+disconnect), 2=recovered
		var preOK, outageOK, outage503, postOK atomic.Int32
		var degradedSeen atomic.Bool

		start := time.Now()
		stopAt := start.Add(2800 * time.Millisecond)

		go func() {
			time.Sleep(550 * time.Millisecond)
			proxy.Blackhole()
			time.Sleep(30 * time.Millisecond)
			phase.Store(1)
			time.Sleep(550 * time.Millisecond)
			proxy.FullDisconnect()
			time.Sleep(500 * time.Millisecond)
			phase.Store(2)
			time.Sleep(20 * time.Millisecond)
			proxy.Restore()
		}()

		hc := &http.Client{Timeout: 3 * time.Second}
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(workerIdx int) {
				defer wg.Done()
				seq := 0
				for time.Now().Before(stopAt) {
					srv := srvs[(workerIdx+seq)%len(srvs)]
					seq++
					curPhase := phase.Load()
					st, hdr, _, err := sendGWChat(hc, srv.URL+"/chat/completions", "", nil, map[string]any{
						"model": "deepseek-flash", "max_tokens": 64,
						"messages": []map[string]any{{"role": "user", "content": prompt1K}},
					})
					if err == nil && hdr != nil && hdr.Get("X-Gateway-Quota-Degraded") == "true" {
						degradedSeen.Store(true)
					}
					endPhase := phase.Load()
					if curPhase != endPhase {
						// Ignore requests straddling a phase boundary when attributing per-phase counters.
						time.Sleep(35 * time.Millisecond)
						continue
					}
					switch curPhase {
					case 0:
						if err == nil && st == 200 {
							preOK.Add(1)
						}
					case 1:
						if err == nil && st == 200 {
							outageOK.Add(1)
						} else if st == 503 {
							outage503.Add(1)
						}
					case 2:
						if err == nil && st == 200 {
							postOK.Add(1)
						}
					}
					time.Sleep(35 * time.Millisecond)
				}
			}(w)
		}
		wg.Wait()

		// Allow any mid-outage Redis reservation TTL (350ms) to expire cleanly before Q6 RunEnd check.
		time.Sleep(400 * time.Millisecond)

		var allGWReqs []gwverify.GatewayRequestRecord
		var allRes []gwverify.ReservationRecord
		totalDeg, totalRec := 0, 0
		stillDeg := false
		for i := range gws {
			allGWReqs = append(allGWReqs, gws[i].AuditGatewayRequests()...)
			allRes = append(allRes, gws[i].AuditReservations()...)
			d, dc, rc := stores[i].Stats()
			if d {
				stillDeg = true
			}
			totalDeg += dc
			totalRec += rc
		}

		rep := gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: mock.Requests(),
			GatewayRequests:  allGWReqs,
			Reservations:     allRes,
			LimitHistory:     mock.LimitHistory(),
			RunEnd:           time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:          window,
			MaxConcurrencyLeaseTTL: time.Second,
			MaxQueueWait:           350 * time.Millisecond,
			QueueSlack:             250 * time.Millisecond,
		})
		res := ge4Result{
			preOK:        int(preOK.Load()),
			outageOK:     int(outageOK.Load()),
			outage503:    int(outage503.Load()),
			postOK:       int(postOK.Load()),
			degradedSeen: degradedSeen.Load(),
			degradeCnt:   totalDeg,
			recoverCnt:   totalRec,
			stillDegrade: stillDeg,
			rep:          rep,
		}
		gm := rep.Metrics.ByGroup["acct-ge4"]
		t.Logf("GE4[%s]: preOK=%d outageOK=%d outage503=%d postOK=%d degradedHdr=%v degCnt=%d recCnt=%d stillDeg=%v maxRPM=%d/%d maxITPM=%d/%d maxConc=%d/%d Q1=%v Q2=%v Q3=%v Q6=%v",
			name, res.preOK, res.outageOK, res.outage503, res.postOK, res.degradedSeen,
			res.degradeCnt, res.recoverCnt, res.stillDegrade,
			gm.MaxSlidingRPM, rpmLimit, gm.MaxSlidingITPM, itpmLimit, gm.MaxInFlight, maxConc,
			rep.ByID[gwverify.InvariantQ1], rep.ByID[gwverify.InvariantQ2], rep.ByID[gwverify.InvariantQ3], rep.ByID[gwverify.InvariantQ6])
		return res
	}

	ctrl := runArm("control_fail_closed", true)
	if ctrl.outageOK != 0 || ctrl.outage503 == 0 {
		t.Fatalf("expected fail-closed control to reject 100%% of outage requests (outageOK=0, 503>0), got outageOK=%d 503=%d", ctrl.outageOK, ctrl.outage503)
	}

	fix := runArm("fixed_fail_open_conservative", false)
	if fix.outageOK < 5 || !fix.degradedSeen {
		t.Fatalf("expected fail-open to keep serving during Redis outage (outageOK>=5, degradedHdr=true), got outageOK=%d degradedHdr=%v", fix.outageOK, fix.degradedSeen)
	}
	if fix.degradeCnt < replicas || fix.recoverCnt < replicas || fix.stillDegrade {
		t.Fatalf("expected both replicas to degrade and recover smoothly, got deg=%d rec=%d stillDeg=%v", fix.degradeCnt, fix.recoverCnt, fix.stillDegrade)
	}
	if !fix.rep.ByID[gwverify.InvariantQ1] || !fix.rep.ByID[gwverify.InvariantQ2] ||
		!fix.rep.ByID[gwverify.InvariantQ3] || !fix.rep.ByID[gwverify.InvariantQ6] {
		t.Fatalf("expected fail-open Q1/Q2/Q3/Q6 all PASS, got violations: %+v", fix.rep.Violations)
	}
}

// TestGE8_OutboundEpochFencing validates GD8 (interface-isolated MySQL PK read-only
// lookup using MySQL NOW(6)):
//   - control_disable_fencing: stale epoch, expired lease, and completed task calls all reach upstream (Q4 FAIL)
//   - fixed_mysql_epoch_verifier: all 3 zombie calls blocked with 409 Conflict (0 upstream, 0 quota reserved),
//     legitimate epoch=2 calls succeed (200 OK), and real MySQL PK lookup P50/P99 latency is measured (Q4/Q6 PASS)
func TestGE8_OutboundEpochFencing(t *testing.T) {
	ctx := context.Background()
	rdb := newTestRedisClient(t)

	dbCfg := store.DefaultConfig("agent_harness_dist")
	dbStore, err := store.Open(ctx, dbCfg)
	if err != nil {
		t.Skipf("local MySQL unavailable (%v); skipping GE8 outbound fencing test", err)
	}
	defer dbStore.Close()

	runArm := func(name string, disableVerifier bool) (zombie409, zombieUpstream, legit200, resCount int, p50, p99 time.Duration, rep gwverify.CheckReport) {
		if err := dbStore.ResetSchema(ctx); err != nil {
			t.Fatalf("ResetSchema: %v", err)
		}
		now := time.Now().UTC()

		// Scenario 1: task-takeover claimed by worker-A (epoch=1, TTL=180ms), expires, taken over by worker-B (epoch=2, TTL=10s).
		if err := dbStore.EnqueueTask(ctx, store.TaskInput{ID: "task-takeover", Payload: `{}`, Deadline: now.Add(time.Minute), MaxOwnerLost: 3}); err != nil {
			t.Fatalf("Enqueue task-takeover: %v", err)
		}
		c1, err := dbStore.ClaimTask(ctx, "worker-A", 180*time.Millisecond)
		if err != nil || c1.Epoch != 1 {
			t.Fatalf("Claim worker-A: %v %+v", err, c1)
		}
		snap1Start := time.Now().UTC()
		time.Sleep(220 * time.Millisecond)
		snap1End := time.Now().UTC()
		c2, err := dbStore.ClaimTask(ctx, "worker-B", 10*time.Second)
		if err != nil || c2.Epoch != 2 {
			t.Fatalf("Claim worker-B takeover: %v %+v", err, c2)
		}
		snap2Start := time.Now().UTC()

		// Scenario 2: task-done claimed & completed (state='succeeded') BEFORE creating task-expired.
		if err := dbStore.EnqueueTask(ctx, store.TaskInput{ID: "task-done", Payload: `{}`, Deadline: now.Add(time.Minute), MaxOwnerLost: 3}); err != nil {
			t.Fatalf("Enqueue task-done: %v", err)
		}
		cd, err := dbStore.ClaimTask(ctx, "worker-D", 5*time.Second)
		if err != nil || cd.ID != "task-done" || cd.Epoch != 1 {
			t.Fatalf("Claim worker-D: %v %+v", err, cd)
		}
		doneStart := time.Now().UTC()
		if err := dbStore.CompleteTask(ctx, "task-done", cd.Epoch, verify.TaskSucceeded, ""); err != nil {
			t.Fatalf("CompleteTask: %v", err)
		}
		doneEnd := time.Now().UTC()

		// Scenario 3: task-expired claimed by worker-C (epoch=1, TTL=150ms), expires without any takeover yet!
		if err := dbStore.EnqueueTask(ctx, store.TaskInput{ID: "task-expired", Payload: `{}`, Deadline: now.Add(time.Minute), MaxOwnerLost: 3}); err != nil {
			t.Fatalf("Enqueue task-expired: %v", err)
		}
		ce, err := dbStore.ClaimTask(ctx, "worker-C", 150*time.Millisecond)
		if err != nil || ce.ID != "task-expired" || ce.Epoch != 1 {
			t.Fatalf("Claim worker-C: %v %+v", err, ce)
		}
		expStart := time.Now().UTC()
		time.Sleep(190 * time.Millisecond)
		expEnd := time.Now().UTC()

		// Wait >50ms fencing slack past lease expiry/completion so offline Q4 catches any escaped zombie call.
		time.Sleep(80 * time.Millisecond)

		mock := gwverify.NewMultiDimMockLLM(gwverify.MultiDimMockConfig{
			Keys: []gwverify.APIKeyConfig{{Secret: "sk-ge8", KeyID: "k1", QuotaGroup: "acct-ge8"}},
			QuotaGroups: []gwverify.QuotaGroupConfig{
				{QuotaGroup: "acct-ge8", Window: time.Second, RPM: 100, ITPM: 200000, MaxConcurrency: 6},
			},
			BaseLatency: 5 * time.Millisecond,
		})
		defer mock.Close()

		prefix := fmt.Sprintf("llmgw_ge8_%s_%d", name, time.Now().UnixNano())
		qStore := NewRedisQuotaStore(rdb, prefix)
		defer func() {
			_ = qStore.ResetBucket(ctx, BucketKey{Provider: "deepseek", Model: "deepseek-flash", QuotaGroup: "acct-ge8"})
		}()

		verifier, err := NewMySQLEpochVerifier(dbStore.DB())
		if err != nil {
			t.Fatalf("NewMySQLEpochVerifier: %v", err)
		}
		gw, err := New(Config{
			Key: UpstreamKeyConfig{
				KeyID: "k1", QuotaGroup: "acct-ge8", Provider: "deepseek", APIKey: "sk-ge8",
				Endpoint: mock.ChatCompletionsURL(),
				Limits:   BucketLimits{Window: time.Second, RPM: 100, ITPM: 200000, MaxConcurrency: 6},
			},
			EpochVerifier:      verifier,
			RequireTaskFencing: true,
			Switches:           TestSwitches{DisableEpochVerifier: disableVerifier},
		}, qStore)
		if err != nil {
			t.Fatalf("New gw: %v", err)
		}
		srv := httptest.NewServer(gw.Handler())
		defer srv.Close()

		hc := &http.Client{Timeout: 5 * time.Second}
		call := func(taskID string, epoch int64, intentID string) (int, http.Header, []byte) {
			st, hdr, body, err := sendGWChat(hc, srv.URL+"/chat/completions", "", map[string]string{
				verify.HeaderTaskID:   taskID,
				verify.HeaderStepSeq:  "1",
				verify.HeaderEpoch:    fmt.Sprintf("%d", epoch),
				verify.HeaderIntentID: intentID,
			}, map[string]any{
				"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "fencing test"}},
			})
			if err != nil {
				t.Fatalf("call(%s, %d): %v", taskID, epoch, err)
			}
			return st, hdr, body
		}

		// Fire all 3 zombie requests: stale epoch, expired lease, completed task.
		zombies := []struct {
			taskID   string
			epoch    int64
			intentID string
			wantCode string
		}{
			{"task-takeover", 1, "int-z1", "stale_epoch"},
			{"task-expired", 1, "int-z2", "lease_expired"},
			{"task-done", 1, "int-z3", "state_not_leased"},
		}
		for _, z := range zombies {
			st, hdr, body := call(z.taskID, z.epoch, z.intentID)
			if st == http.StatusConflict && hdr.Get("X-Gateway-Fenced") == "true" {
				zombie409++
				var env struct {
					Error struct {
						Reason string `json:"reason"`
					} `json:"error"`
				}
				_ = json.Unmarshal(body, &env)
				if env.Error.Reason != z.wantCode {
					t.Fatalf("GE8[%s] zombie %s expected reason %q, got %q", name, z.taskID, z.wantCode, env.Error.Reason)
				}
			}
		}

		// Fire 10 legitimate requests from active owner worker-B (epoch=2) to verify pass-through + PK lookup latency.
		for i := 0; i < 10; i++ {
			st, _, _ := call("task-takeover", 2, fmt.Sprintf("int-legit-%d", i))
			if st == http.StatusOK {
				legit200++
			}
		}

		upReqs := mock.Requests()
		for _, u := range upReqs {
			if strings.HasPrefix(u.IntentID, "int-z") {
				zombieUpstream++
			}
		}

		evTasks, _ := dbStore.ExportEvidence(ctx)
		rep = gwverify.CheckGatewayInvariants(gwverify.GatewayEvidence{
			UpstreamRequests: upReqs,
			GatewayRequests:  gw.AuditGatewayRequests(),
			Reservations:     gw.AuditReservations(),
			Tasks:            evTasks.Tasks,
			LeaseSnapshots: []gwverify.LeaseSnapshot{
				{TaskID: "task-takeover", Epoch: 1, State: verify.TaskLeased, ValidFrom: snap1Start, ValidUntil: snap1End},
				{TaskID: "task-takeover", Epoch: 2, State: verify.TaskLeased, ValidFrom: snap2Start, ValidUntil: snap2Start.Add(10 * time.Second)},
				{TaskID: "task-expired", Epoch: 1, State: verify.TaskLeased, ValidFrom: expStart, ValidUntil: expEnd},
				{TaskID: "task-done", Epoch: 1, State: verify.TaskLeased, ValidFrom: doneStart, ValidUntil: doneEnd},
			},
			LimitHistory: mock.LimitHistory(),
			RunEnd:       time.Now().UTC(),
		}, gwverify.CheckConfig{
			DefaultWindow:          time.Second,
			FencingDispatchSlack:   50 * time.Millisecond,
			MaxConcurrencyLeaseTTL: 15 * time.Second,
			MaxQueueWait:           3 * time.Second,
			QueueSlack:             200 * time.Millisecond,
		})

		lats := gw.FencingLatencies()
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		if len(lats) > 0 {
			p50 = lats[len(lats)/2]
			p99 = lats[len(lats)-1]
		}
		resCount = len(gw.AuditReservations())
		t.Logf("GE8[%s]: zombie409=%d/3 zombieUpstream=%d legit200=%d/10 reservations=%d pkLookupP50=%v pkLookupP99=%v Q4=%v Q6=%v",
			name, zombie409, zombieUpstream, legit200, resCount, p50, p99,
			rep.ByID[gwverify.InvariantQ4], rep.ByID[gwverify.InvariantQ6])
		return zombie409, zombieUpstream, legit200, resCount, p50, p99, rep
	}

	ctrl409, ctrlZUp, _, _, _, _, ctrlRep := runArm("control_disable_fencing", true)
	if ctrl409 != 0 || ctrlZUp != 3 || ctrlRep.ByID[gwverify.InvariantQ4] {
		t.Fatalf("expected control_disable_fencing to leak all 3 zombies upstream (Q4 FAIL), got 409=%d zUp=%d Q4=%v",
			ctrl409, ctrlZUp, ctrlRep.ByID[gwverify.InvariantQ4])
	}

	fix409, fixZUp, fixLegit, fixRes, _, _, fixRep := runArm("fixed_mysql_epoch_verifier", false)
	if fix409 != 3 || fixZUp != 0 || fixLegit != 10 || fixRes != 10 {
		t.Fatalf("expected fixed_mysql_epoch_verifier 3/3 409, 0 zombie upstream, 10/10 legit 200, 10 reservations (0 consumed by fenced); got 409=%d zUp=%d legit=%d res=%d",
			fix409, fixZUp, fixLegit, fixRes)
	}
	if !fixRep.ByID[gwverify.InvariantQ4] || !fixRep.ByID[gwverify.InvariantQ6] {
		t.Fatalf("expected GE8 fixed Q4/Q6 PASS, got violations: %+v", fixRep.Violations)
	}
}
