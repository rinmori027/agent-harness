package gwverify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/deepseek"
	"github.com/secacy/agent-harness/internal/dist/verify"
)

func postChat(t *testing.T, url, bearer string, headers map[string]string, body map[string]any) (*http.Response, []byte, error) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, nil, err
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	data, readErr := io.ReadAll(resp.Body)
	return resp, data, readErr
}

func TestMultiDimMockLLM_DeepSeekClientCompatAndNoRateLimitHeaders(t *testing.T) {
	mock := NewMultiDimMockLLM(MultiDimMockConfig{
		Keys: []APIKeyConfig{
			{Secret: "sk-test-1", KeyID: "k1", QuotaGroup: "acct-1", Status: KeyActive},
		},
		QuotaGroups: []QuotaGroupConfig{
			{QuotaGroup: "acct-1", Window: time.Second, RPM: 10, ITPM: 10000, MaxConcurrency: 4, EmitRateLimitHeaders: false},
		},
	})
	defer mock.Close()

	client, err := deepseek.New(deepseek.Config{
		APIKey:   "sk-test-1",
		Model:    "deepseek-flash",
		Endpoint: mock.ChatCompletionsURL(),
	})
	if err != nil {
		t.Fatalf("deepseek.New: %v", err)
	}
	reply, err := client.Complete(context.Background(), []agent.Message{
		{Role: agent.RoleUser, Content: "Reply OK"},
	}, nil)
	if err != nil {
		t.Fatalf("client.Complete: %v", err)
	}
	if reply.Content != "ok" || reply.Usage == nil || reply.Usage.InputTokens <= 0 {
		t.Fatalf("unexpected reply: %+v", reply)
	}

	recs := mock.Requests()
	if len(recs) != 1 {
		t.Fatalf("expected 1 record, got %d", len(recs))
	}
	if recs[0].TraceID == "" || recs[0].ResponseHeaders[HeaderTraceID] == "" {
		t.Fatalf("expected X-Ds-Trace-Id header, got %+v", recs[0].ResponseHeaders)
	}
	for k := range recs[0].ResponseHeaders {
		if strings.HasPrefix(strings.ToLower(k), "x-ratelimit-") {
			t.Fatalf("DeepSeek mode must not emit rate-limit headers, found %q", k)
		}
	}
}

func TestMultiDimMockLLM_SharedQuotaGroupConcurrencyAnd4DEnforcement(t *testing.T) {
	// Two distinct API keys sharing the same DeepSeek account quota_group ("acct-shared").
	mock := NewMultiDimMockLLM(MultiDimMockConfig{
		Keys: []APIKeyConfig{
			{Secret: "sk-a1", KeyID: "key-a1", QuotaGroup: "acct-shared"},
			{Secret: "sk-a2", KeyID: "key-a2", QuotaGroup: "acct-shared"},
		},
		QuotaGroups: []QuotaGroupConfig{
			{
				QuotaGroup:       "acct-shared",
				Window:           time.Second,
				RPM:              10,
				ITPM:             10000,
				MaxConcurrency:   1, // strictly 1 concurrent across BOTH keys!
				RetryAfterSecond: 1,
			},
		},
		BaseLatency: 120 * time.Millisecond,
	})
	defer mock.Close()

	var wg sync.WaitGroup
	statuses := make([]int, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		resp, _, err := postChat(t, mock.ChatCompletionsURL(), "sk-a1", nil, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "hi"}},
		})
		if err == nil {
			statuses[0] = resp.StatusCode
		}
	}()
	// Slight stagger so request 1 is definitely in-flight before request 2 arrives on key-a2.
	time.Sleep(25 * time.Millisecond)
	go func() {
		defer wg.Done()
		resp, _, err := postChat(t, mock.ChatCompletionsURL(), "sk-a2", nil, map[string]any{
			"model": "deepseek-flash", "messages": []map[string]any{{"role": "user", "content": "hi"}},
		})
		if err == nil {
			statuses[1] = resp.StatusCode
		}
	}()
	wg.Wait()

	if statuses[0] != 200 || statuses[1] != 429 {
		t.Fatalf("expected shared quota_group concurrency rejection (200, 429), got (%d, %d)", statuses[0], statuses[1])
	}
	recs := mock.Requests()
	foundConcReject := false
	for _, r := range recs {
		if r.StatusCode == 429 && r.RejectedByDim == "concurrency" && r.KeyID == "key-a2" && r.QuotaGroup == "acct-shared" {
			foundConcReject = true
		}
	}
	if !foundConcReject {
		t.Fatalf("expected concurrency rejection on key-a2/acct-shared, got %+v", recs)
	}

	// Test ITPM, RPM, OTPM enforcement on fresh group.
	mock2 := NewMultiDimMockLLM(MultiDimMockConfig{
		Keys: []APIKeyConfig{{Secret: "sk-itpm", KeyID: "k-itpm", QuotaGroup: "g-itpm"}},
		QuotaGroups: []QuotaGroupConfig{
			{QuotaGroup: "g-itpm", Window: 2 * time.Second, RPM: 100, ITPM: 500, OTPM: 50, MaxConcurrency: 10},
		},
		Rule: func(req MockRequest) MockResponse {
			return MockResponse{PromptTokens: 300, CompletionTokens: 60}
		},
	})
	defer mock2.Close()

	r1, _, err := postChat(t, mock2.ChatCompletionsURL(), "sk-itpm", nil, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "a"}}})
	if err != nil || r1.StatusCode != 200 {
		t.Fatalf("first call expected 200, got err=%v status=%v", err, r1)
	}
	// Second call: ITPM 300+300=600 > 500 -> rejected by itpm.
	r2, _, err := postChat(t, mock2.ChatCompletionsURL(), "sk-itpm", nil, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "a"}}})
	if err != nil || r2.StatusCode != 429 {
		t.Fatalf("second call expected 429 itpm, got err=%v status=%v", err, r2)
	}
	// Update limits to raise ITPM=5000 so third call hits OTPM (60 >= 50).
	if err := mock2.UpdateQuotaGroupLimits("g-itpm", 100, 5000, 50, 10); err != nil {
		t.Fatalf("UpdateQuotaGroupLimits: %v", err)
	}
	r3, _, err := postChat(t, mock2.ChatCompletionsURL(), "sk-itpm", nil, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "a"}}})
	if err != nil || r3.StatusCode != 429 {
		t.Fatalf("third call expected 429 otpm, got err=%v status=%v", err, r3)
	}
	recs2 := mock2.Requests()
	if recs2[1].RejectedByDim != "itpm" || recs2[2].RejectedByDim != "otpm" {
		t.Fatalf("expected rejections [itpm, otpm], got [%s, %s]", recs2[1].RejectedByDim, recs2[2].RejectedByDim)
	}
	if len(mock2.LimitHistory()) != 2 {
		t.Fatalf("expected 2 limit history entries, got %d", len(mock2.LimitHistory()))
	}
}

func TestMultiDimMockLLM_OutOfOrderRateLimitHeadersAndKeyStatus(t *testing.T) {
	mock := NewMultiDimMockLLM(MultiDimMockConfig{
		Keys: []APIKeyConfig{
			{Secret: "sk-1", KeyID: "k1", QuotaGroup: "g1"},
		},
		QuotaGroups: []QuotaGroupConfig{
			{QuotaGroup: "g1", Window: 10 * time.Second, RPM: 100, ITPM: 1000, MaxConcurrency: 4, EmitRateLimitHeaders: true},
		},
		Rule: func(req MockRequest) MockResponse {
			if req.RequestSeq == 1 {
				return MockResponse{PromptTokens: 100, Latency: 140 * time.Millisecond}
			}
			return MockResponse{PromptTokens: 400, Latency: 15 * time.Millisecond}
		},
	})
	defer mock.Close()

	type res struct {
		seq    int
		remTok int
		doneAt time.Time
	}
	ch := make(chan res, 2)
	go func() {
		resp, _, err := postChat(t, mock.ChatCompletionsURL(), "sk-1", nil, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "slow"}}})
		if err != nil {
			t.Errorf("req1: %v", err)
			return
		}
		rem, _ := strconv.Atoi(resp.Header.Get("X-Ratelimit-Remaining-Tokens"))
		ch <- res{seq: 1, remTok: rem, doneAt: time.Now()}
	}()
	time.Sleep(20 * time.Millisecond)
	go func() {
		resp, _, err := postChat(t, mock.ChatCompletionsURL(), "sk-1", nil, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "fast"}}})
		if err != nil {
			t.Errorf("req2: %v", err)
			return
		}
		rem, _ := strconv.Atoi(resp.Header.Get("X-Ratelimit-Remaining-Tokens"))
		ch <- res{seq: 2, remTok: rem, doneAt: time.Now()}
	}()

	first := <-ch
	second := <-ch
	// Req 2 finishes BEFORE Req 1, yet Req 1 carries the older, LARGER remaining=900 while Req 2 carried 500!
	if first.seq != 2 || second.seq != 1 {
		t.Fatalf("expected req2 to finish before req1, got first=%+v second=%+v", first, second)
	}
	if first.remTok != 500 || second.remTok != 900 {
		t.Fatalf("expected out-of-order remaining tokens (first=500, second=900), got (%d, %d)", first.remTok, second.remTok)
	}

	// Dynamic 401 & 402 transitions (GE3 + G-M0).
	if err := mock.SetKeyStatus("k1", KeyRevoked401); err != nil {
		t.Fatalf("SetKeyStatus: %v", err)
	}
	r401, _, err := postChat(t, mock.ChatCompletionsURL(), "sk-1", nil, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "x"}}})
	if err != nil || r401.StatusCode != 401 {
		t.Fatalf("expected 401 after revocation, got err=%v resp=%v", err, r401)
	}
	_ = mock.SetKeyStatus("k1", KeyActive)
	_ = mock.SetQuotaGroupStatus("g1", KeyExhausted402)
	r402, _, err := postChat(t, mock.ChatCompletionsURL(), "sk-1", nil, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "x"}}})
	if err != nil || r402.StatusCode != 402 {
		t.Fatalf("expected 402 after group balance exhaustion, got err=%v resp=%v", err, r402)
	}
}

func TestMultiDimMockLLM_DropAfterProcessAndRedisTCPFaultProxy(t *testing.T) {
	mock := NewMultiDimMockLLM(MultiDimMockConfig{
		Keys: []APIKeyConfig{{Secret: "sk-eof", KeyID: "k-eof", QuotaGroup: "g-eof"}},
		Rule: func(req MockRequest) MockResponse {
			return MockResponse{Fault: FaultDropAfter, PromptTokens: 120, CompletionTokens: 45}
		},
	})
	defer mock.Close()

	_, _, err := postChat(t, mock.ChatCompletionsURL(), "sk-eof", map[string]string{
		verify.HeaderTaskID:   "t1",
		verify.HeaderStepSeq:  "1",
		verify.HeaderEpoch:    "1",
		verify.HeaderIntentID: "int-1",
	}, map[string]any{"model": "m", "messages": []map[string]any{{"role": "user", "content": "eof"}}})
	if err == nil {
		t.Fatalf("expected EOF/transport error on FaultDropAfter")
	}
	recs := mock.Requests()
	if len(recs) != 1 || recs[0].StatusCode != 0 || recs[0].OutputTokens != 45 || recs[0].IntentID != "int-1" {
		t.Fatalf("unexpected FaultDropAfter record: %+v", recs)
	}

	// Verify existing verify.TCPFaultProxy cleanly proxies & injects faults against local Redis (127.0.0.1:6379).
	conn, dialErr := net.DialTimeout("tcp", "127.0.0.1:6379", 300*time.Millisecond)
	if dialErr != nil {
		t.Skipf("local redis not reachable on 127.0.0.1:6379 (%v); skipping Redis proxy check", dialErr)
	}
	_ = conn.Close()

	proxy, err := verify.NewTCPFaultProxy("127.0.0.1:6379")
	if err != nil {
		t.Fatalf("NewTCPFaultProxy(redis): %v", err)
	}
	defer proxy.Close()

	pingRedis := func(addr string, timeout time.Duration) (string, error) {
		c, err := net.DialTimeout("tcp", addr, timeout)
		if err != nil {
			return "", err
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(timeout))
		if _, err := c.Write([]byte("*1\r\n$4\r\nPING\r\n")); err != nil {
			return "", err
		}
		buf := make([]byte, 32)
		n, err := c.Read(buf)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(buf[:n])), nil
	}

	if pong, err := pingRedis(proxy.Addr(), time.Second); err != nil || pong != "+PONG" {
		t.Fatalf("healthy Redis proxy PING failed: pong=%q err=%v", pong, err)
	}
	proxy.Blackhole()
	if _, err := pingRedis(proxy.Addr(), 150*time.Millisecond); err == nil {
		t.Fatalf("expected timeout under Redis TCPFaultBlackhole")
	} else {
		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			t.Fatalf("expected net timeout under blackhole, got %v", err)
		}
	}
	proxy.Restore()
	if pong, err := pingRedis(proxy.Addr(), time.Second); err != nil || pong != "+PONG" {
		t.Fatalf("Redis proxy PING after Restore failed: pong=%q err=%v", pong, err)
	}
}
