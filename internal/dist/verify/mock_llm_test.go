package verify

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/deepseek"
)

type headerInjectTransport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (t headerInjectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	for k, v := range t.headers {
		clone.Header.Set(k, v)
	}
	return t.base.RoundTrip(clone)
}

func TestMockLLMCompatibleWithDeepSeekClientAndFaults(t *testing.T) {
	srv := NewMockLLMServer(MockLLMConfig{
		Rule: func(req MockLLMRequest) MockLLMResponse {
			switch req.RequestSeq {
			case 1:
				return MockLLMResponse{
					FinishReason: "tool_calls",
					ToolCalls: []MockToolCall{
						{ID: "tc-1", Name: "read_file", Arguments: `{"path":"main.go"}`},
					},
					PromptTokens:     50,
					CompletionTokens: 25,
				}
			case 2:
				return MockLLMResponse{Fault: LLMFault429, RetryAfterSecond: 2}
			case 3:
				return MockLLMResponse{Fault: LLMFault500}
			case 4:
				return MockLLMResponse{Fault: LLMFaultDropAfter, PromptTokens: 40, CompletionTokens: 10}
			case 5:
				return MockLLMResponse{Fault: LLMFaultTimeout}
			default:
				return MockLLMResponse{Content: "all done", FinishReason: "stop", PromptTokens: 30, CompletionTokens: 15}
			}
		},
	})
	defer srv.Close()

	client, err := deepseek.New(deepseek.Config{
		APIKey:   "test-key",
		Model:    "mock-model",
		Endpoint: srv.ChatCompletionsURL(),
		HTTPClient: &http.Client{
			Timeout: 300 * time.Millisecond,
			Transport: headerInjectTransport{
				base: http.DefaultTransport,
				headers: map[string]string{
					HeaderTaskID:   "task-1",
					HeaderStepSeq:  "2",
					HeaderEpoch:    "3",
					HeaderIntentID: "intent-llm-1",
					HeaderWorkerID: "worker-a",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("deepseek.New: %v", err)
	}

	msgs := []agent.Message{{Role: agent.RoleUser, Content: "hello"}}

	// 1. Valid tool_calls reply
	reply, err := client.Complete(context.Background(), msgs, nil)
	if err != nil {
		t.Fatalf("call 1 failed: %v", err)
	}
	if reply.Finish != agent.FinishToolCalls || len(reply.ToolCalls) != 1 || reply.ToolCalls[0].Name != "read_file" {
		t.Fatalf("unexpected reply 1: %+v", reply)
	}
	if reply.Usage == nil || reply.Usage.TotalTokens != 75 {
		t.Fatalf("unexpected usage 1: %+v", reply.Usage)
	}

	// 2. HTTP 429
	_, err = client.Complete(context.Background(), msgs, nil)
	var httpErr *deepseek.HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 429 {
		t.Fatalf("call 2 expected HTTP 429, got %v", err)
	}

	// 3. HTTP 500
	_, err = client.Complete(context.Background(), msgs, nil)
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 500 {
		t.Fatalf("call 3 expected HTTP 500, got %v", err)
	}

	// 4. Drop after process -> ErrModelTransport
	_, err = client.Complete(context.Background(), msgs, nil)
	if !errors.Is(err, agent.ErrModelTransport) {
		t.Fatalf("call 4 expected ErrModelTransport, got %v", err)
	}

	// 5. Timeout -> client timeout / deadline exceeded
	_, err = client.Complete(context.Background(), msgs, nil)
	if err == nil {
		t.Fatalf("call 5 expected timeout error")
	}

	// 6. Normal stop reply
	reply, err = client.Complete(context.Background(), msgs, nil)
	if err != nil || reply.Finish != agent.FinishStop || reply.Content != "all done" {
		t.Fatalf("call 6 unexpected: reply=%+v err=%v", reply, err)
	}

	// Verify server recorded all 6 calls with full provenance headers.
	recs := srv.Requests()
	if len(recs) != 6 {
		t.Fatalf("expected 6 recorded requests, got %d", len(recs))
	}
	if recs[0].TaskID != "task-1" || recs[0].StepSeq != 2 || recs[0].Epoch != 3 || recs[0].IntentID != "intent-llm-1" || recs[0].WorkerID != "worker-a" {
		t.Fatalf("provenance mismatch: %+v", recs[0])
	}
	if recs[3].StatusCode != 0 || recs[3].Tokens != 50 || recs[3].Fault != string(LLMFaultDropAfter) {
		t.Fatalf("drop_after_process record mismatch: %+v", recs[3])
	}
}

func TestMockLLMSlidingWindowEnforcedRPM(t *testing.T) {
	srv := NewMockLLMServer(MockLLMConfig{
		EnforcedRPM:      2,
		RPMWindow:        200 * time.Millisecond,
		RetryAfterSecond: 1,
	})
	defer srv.Close()

	client, err := deepseek.New(deepseek.Config{
		APIKey:   "test-key",
		Model:    "mock-model",
		Endpoint: srv.ChatCompletionsURL(),
	})
	if err != nil {
		t.Fatal(err)
	}
	msgs := []agent.Message{{Role: agent.RoleUser, Content: "ping"}}

	// First 2 requests succeed; 3rd within 200ms window gets 429.
	for i := 0; i < 2; i++ {
		if _, err := client.Complete(context.Background(), msgs, nil); err != nil {
			t.Fatalf("req %d unexpected err: %v", i+1, err)
		}
	}
	_, err = client.Complete(context.Background(), msgs, nil)
	var httpErr *deepseek.HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 429 {
		t.Fatalf("req 3 expected 429, got %v", err)
	}

	// After window slides past 200ms, next request succeeds.
	time.Sleep(220 * time.Millisecond)
	if _, err := client.Complete(context.Background(), msgs, nil); err != nil {
		t.Fatalf("req 4 after window expiry failed: %v", err)
	}
}
