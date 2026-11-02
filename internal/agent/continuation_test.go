package agent

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/trace"
)

func jsonContinuation(t *testing.T, c Continuation) Continuation {
	t.Helper()
	raw, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	var out Continuation
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if err := ValidateContinuation(out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestContinuationResumesMiddleOfToolBatchAndDoneWithoutRepeating(t *testing.T) {
	ctx := context.Background()
	crash := errors.New("simulated host loss after commit")
	var saved Continuation
	modelCalls := 0
	executed := []string{}
	l := Loop{ModelName: "continuation-test", CompletionPolicy: FinalResponseV1, Tools: testTools(), Limits: Limits{3, 4}}
	l.Model = modelFunc(func(_ context.Context, messages []Message, _ []ToolSpec) (Reply, error) {
		modelCalls++
		if modelCalls == 1 {
			return calls("one", "two"), nil
		}
		if len(messages) != 6 || messages[3].ToolCallID != "one" || messages[4].ToolCallID != "two" {
			t.Fatalf("lost committed messages: %+v", messages)
		}
		return Reply{Content: "done", Finish: FinishStop}, nil
	})
	l.Executor = executorFunc(func(_ context.Context, c ToolCall) (ToolResult, error) {
		executed = append(executed, c.ID)
		return ToolResult{Content: c.ID}, nil
	})
	l.Checkpoint = func(_ context.Context, c Continuation) error {
		if c.Phase == PhaseToolsReady && c.NextTool == 1 {
			saved = jsonContinuation(t, c)
			return crash
		}
		return nil
	}
	if _, err := l.Run(ctx, testInitial()); !errors.Is(err, crash) {
		t.Fatal(err)
	}
	if modelCalls != 1 || !reflect.DeepEqual(executed, []string{"one"}) {
		t.Fatalf("continued past failed checkpoint: %d %v", modelCalls, executed)
	}
	var done Continuation
	l.Checkpoint = func(_ context.Context, c Continuation) error { done = jsonContinuation(t, c); return nil }
	result, err := l.Resume(ctx, saved)
	if err != nil || result.Reason != ExitCompleted || result.ModelCalls != 2 || result.ToolCalls != 2 || !reflect.DeepEqual(executed, []string{"one", "two"}) {
		t.Fatalf("result=%+v err=%v executed=%v", result, err, executed)
	}
	if err := ValidateCompletionResult(l.CompletionPolicy, l.Limits, result); err != nil {
		t.Fatal(err)
	}
	l.Model, l.Executor = nil, nil
	l.Checkpoint = func(context.Context, Continuation) error { t.Fatal("done replay wrote checkpoint"); return nil }
	got, err := l.Resume(ctx, done)
	if err != nil || !reflect.DeepEqual(got, result) || modelCalls != 2 {
		t.Fatalf("done resume=%+v err=%v", got, err)
	}
}

func TestContinuationLostModelAttemptRetainsCumulativeBudget(t *testing.T) {
	ctx := context.Background()
	crash := errors.New("stop before model dispatch")
	var saved Continuation
	called := 0
	l := Loop{ModelName: "m", CompletionPolicy: FinalResponseV1, Tools: testTools(), Limits: Limits{2, 3},
		Model: modelFunc(func(_ context.Context, messages []Message, tools []ToolSpec) (Reply, error) {
			called++
			if len(tools) != 0 || len(messages) != 3 {
				t.Fatalf("lost attempt reset budget or history: tools=%+v messages=%+v", tools, messages)
			}
			return Reply{Finish: FinishStop}, nil
		}), Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) {
			t.Fatal("unexpected tool")
			return ToolResult{}, nil
		}),
		Checkpoint: func(_ context.Context, c Continuation) error {
			if c.Phase == PhaseModelInFlight {
				saved = jsonContinuation(t, c)
				return crash
			}
			return nil
		}}
	if _, err := l.Run(ctx, testInitial()); !errors.Is(err, crash) || called != 0 {
		t.Fatalf("err=%v called=%d", err, called)
	}
	l.Checkpoint = nil
	if _, err := l.Resume(ctx, saved); !errors.Is(err, ErrInvalidInput) || called != 0 {
		t.Fatalf("in-flight resumed without host decision: %v", err)
	}
	resolved, err := ResolveModelInterruption(saved)
	if err != nil {
		t.Fatal(err)
	}
	resolved = jsonContinuation(t, resolved)
	result, err := l.Resume(ctx, resolved)
	if err != nil || result.ModelCalls != 2 || len(result.Usage) != 2 || result.Usage[0] != nil || called != 1 {
		t.Fatalf("result=%+v err=%v called=%d", result, err, called)
	}
	// At the absolute limit, resolving an interrupted final attempt cannot
	// create another call, even though no assistant response was committed.
	l.Limits.MaxModelCalls = 1
	l.Checkpoint = func(_ context.Context, c Continuation) error {
		if c.Phase == PhaseModelInFlight {
			saved = c
			return crash
		}
		return nil
	}
	_, _ = l.Run(ctx, testInitial())
	resolved, err = ResolveModelInterruption(saved)
	if err != nil {
		t.Fatal(err)
	}
	l.Checkpoint = nil
	result, err = l.Resume(ctx, resolved)
	if err != nil || result.Reason != ExitLimitReached || result.ModelCalls != 1 || called != 1 {
		t.Fatalf("absolute limit reset: %+v %v called=%d", result, err, called)
	}
}

func TestContinuationLostToolAttemptRequiresResolutionAndConsumesBudget(t *testing.T) {
	ctx := context.Background()
	crash := errors.New("stop before tool dispatch")
	for _, maxTools := range []int{1, 2} {
		t.Run(string(rune('0'+maxTools)), func(t *testing.T) {
			var saved Continuation
			modelCalls, toolCalls := 0, 0
			l := Loop{ModelName: "m", Tools: testTools(), Limits: Limits{2, maxTools},
				Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
					modelCalls++
					if modelCalls == 1 {
						return calls("read"), nil
					}
					return Reply{Finish: FinishStop}, nil
				}), Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) {
					toolCalls++
					return ToolResult{Content: "ok"}, nil
				}),
				Checkpoint: func(_ context.Context, c Continuation) error {
					if c.Phase == PhaseToolInFlight {
						saved = jsonContinuation(t, c)
						return crash
					}
					return nil
				}}
			if _, err := l.Run(ctx, testInitial()); !errors.Is(err, crash) {
				t.Fatal(err)
			}
			l.Checkpoint = nil
			if _, err := l.Resume(ctx, saved); !errors.Is(err, ErrInvalidInput) {
				t.Fatalf("unresolved tool resumed: %v", err)
			}
			resolved, err := ResolveToolInterruption(saved)
			if err != nil {
				t.Fatal(err)
			}
			result, err := l.Resume(ctx, jsonContinuation(t, resolved))
			if err != nil {
				t.Fatal(err)
			}
			if maxTools == 1 {
				if result.Reason != ExitLimitReached || result.ToolCalls != 1 || toolCalls != 0 || modelCalls != 1 {
					t.Fatalf("reset lost attempt: %+v %d %d", result, toolCalls, modelCalls)
				}
			} else if result.Reason != ExitCompleted || result.ToolCalls != 2 || toolCalls != 1 || modelCalls != 2 {
				t.Fatalf("retry not counted: %+v %d %d", result, toolCalls, modelCalls)
			}
		})
	}
}

func TestContinuationRejectsDriftAndMalformedStateWithoutCalls(t *testing.T) {
	l := Loop{ModelName: "m", Tools: testTools(), Limits: Limits{3, 4},
		Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
			t.Fatal("model called")
			return Reply{}, nil
		}),
		Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) { t.Fatal("tool called"); return ToolResult{}, nil })}
	initial := l.initialContinuation(testInitial())
	for _, mutate := range []func(*Continuation){
		func(c *Continuation) { c.Version++ },
		func(c *Continuation) { c.ModelName = "drift" },
		func(c *Continuation) { c.Tools[0].Description = "drift" },
		func(c *Continuation) { c.Tools[0].Parameters = json.RawMessage(`{"type":"array"}`) },
		func(c *Continuation) { c.Limits.MaxToolCalls++ },
		func(c *Continuation) { c.CompletionPolicy = FinalResponseV1 },
		func(c *Continuation) { c.Result.ModelCalls++ },
		func(c *Continuation) { c.Result.ToolCalls++ },
		func(c *Continuation) { c.Phase = PhaseToolsReady },
		func(c *Continuation) { c.Pending = []ToolCall{{ID: "made-up"}} },
		func(c *Continuation) { c.NextTool = -1 },
		func(c *Continuation) { c.InterruptedModels = []InterruptedModel{{1, 1}} },
		func(c *Continuation) {
			c.Result.Messages = append(c.Result.Messages, completionBudgetMessage(c.CompletionPolicy, c.Limits.MaxModelCalls, c.Limits.MaxToolCalls))
			c.InterruptedModels = []InterruptedModel{{1, len(c.Result.Messages)}}
		},
	} {
		c := cloneContinuation(initial)
		mutate(&c)
		if _, err := l.Resume(context.Background(), c); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("accepted malformed/drifted state: %+v err=%v", c, err)
		}
	}
}

func TestContinuationRepeatedToolInterruptionsDoNotRepeatCommittedPrefix(t *testing.T) {
	ctx := context.Background()
	crash := errors.New("host interrupted second tool")
	var saved Continuation
	executed := []string{}
	models := 0
	l := Loop{ModelName: "multiple-tool-interruptions", Tools: testTools(), Limits: Limits{3, 4},
		Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
			models++
			return calls("committed", "interrupted"), nil
		}), Executor: executorFunc(func(_ context.Context, c ToolCall) (ToolResult, error) {
			executed = append(executed, c.ID)
			return ToolResult{Content: c.ID}, nil
		}), Checkpoint: func(_ context.Context, c Continuation) error {
			saved = jsonContinuation(t, c)
			if c.Phase == PhaseToolInFlight && c.Pending[c.NextTool].ID == "interrupted" {
				return crash
			}
			return nil
		}}
	_, err := l.Run(ctx, testInitial())
	for round := 0; round < 3; round++ {
		if !errors.Is(err, crash) {
			t.Fatalf("round=%d err=%v", round, err)
		}
		resolved, resolveErr := ResolveToolInterruption(saved)
		if resolveErr != nil {
			t.Fatal(resolveErr)
		}
		_, err = l.Resume(ctx, resolved)
	}
	if err != nil || saved.Phase != PhaseDone || saved.Result.Reason != ExitLimitReached || saved.Result.ToolCalls != 4 || len(saved.InterruptedTools) != 3 || models != 1 || !reflect.DeepEqual(executed, []string{"committed"}) {
		t.Fatalf("state=%+v err=%v models=%d executed=%v", saved, err, models, executed)
	}
}

func TestContinuationRepeatedFinalResponseInterruptionsConsumeModelLimit(t *testing.T) {
	ctx := context.Background()
	crash := errors.New("final response lost")
	var saved Continuation
	models, tools := 0, 0
	l := Loop{ModelName: "lost-final", Tools: testTools(), Limits: Limits{4, 1}, CompletionPolicy: FinalResponseV1,
		Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
			models++
			return calls("read"), nil
		}), Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) { tools++; return ToolResult{Content: "read"}, nil }),
		Checkpoint: func(_ context.Context, c Continuation) error {
			saved = jsonContinuation(t, c)
			if c.Phase == PhaseModelInFlight && c.Result.ModelCalls > 1 {
				return crash
			}
			return nil
		}}
	_, err := l.Run(ctx, testInitial())
	for round := 0; round < 3; round++ {
		if !errors.Is(err, crash) {
			t.Fatalf("round=%d err=%v", round, err)
		}
		resolved, resolveErr := ResolveModelInterruption(saved)
		if resolveErr != nil {
			t.Fatal(resolveErr)
		}
		_, err = l.Resume(ctx, resolved)
	}
	if err != nil || saved.Phase != PhaseDone || saved.Result.Reason != ExitLimitReached || saved.Result.ModelCalls != 4 || len(saved.InterruptedModels) != 3 || models != 1 || tools != 1 || saved.Result.FinalResponseAttempt.ModelCall != 4 {
		t.Fatalf("state=%+v err=%v actual models=%d tools=%d", saved, err, models, tools)
	}
}

func TestContinuationUnknownToolResultIsCommittedWithoutExecution(t *testing.T) {
	var saved Continuation
	models := 0
	l := Loop{ModelName: "unknown", Tools: testTools(), Limits: Limits{2, 1},
		Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
			models++
			if models == 1 {
				reply := calls("unknown")
				reply.ToolCalls[0].Name = "not_advertised"
				return reply, nil
			}
			return Reply{Finish: FinishStop}, nil
		}), Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) {
			t.Fatal("unknown tool reached executor")
			return ToolResult{}, nil
		}),
		Checkpoint: func(_ context.Context, c Continuation) error { saved = jsonContinuation(t, c); return nil }}
	result, err := l.Run(context.Background(), testInitial())
	if err != nil || result.Reason != ExitCompleted || result.ToolCalls != 1 || !result.Messages[3].IsError {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if _, err := l.Resume(context.Background(), saved); err != nil || models != 2 {
		t.Fatalf("done unknown result retried: %v", err)
	}
}

func TestContinuationTraceReplayForInitialAndResumedLoop(t *testing.T) {
	ctx := context.Background()
	var ready Continuation
	count := 0
	l := Loop{ModelName: "trace-continuation", Tools: testTools(), Limits: Limits{3, 4},
		Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
			count++
			if count == 1 {
				return calls("read"), nil
			}
			return Reply{Finish: FinishStop}, nil
		}),
		Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) { return ToolResult{Content: "data"}, nil }),
		Checkpoint: func(_ context.Context, c Continuation) error {
			if c.Phase == PhaseModelReady && c.Result.ModelCalls == 1 {
				ready = c
			}
			return nil
		}}
	recording, _, runErr, _ := recordLoop(t, ctx, l)
	if runErr != nil {
		t.Fatal(runErr)
	}
	if _, err := ReplayRecording(ctx, recording); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "resumed.jsonl")
	recorder, err := trace.New(path, "resume")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Resume(trace.Context(ctx, recorder), ready); err != nil {
		t.Fatal(err)
	}
	if err := recorder.Close(); err != nil {
		t.Fatal(err)
	}
	log, err := trace.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	r, err := RecordingFromTrace(log)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReplayRecording(ctx, r); err != nil {
		t.Fatal(err)
	}
}

func TestContinuationPersistsReturnedModelAndToolFailuresAsTerminal(t *testing.T) {
	for _, failureKind := range []string{"budget", "model", "tool"} {
		t.Run(failureKind, func(t *testing.T) {
			var saved Continuation
			modelCalls, toolCalls := 0, 0
			want := errors.New(failureKind + " failed")
			if failureKind == "budget" {
				want = ErrModelBudget
			}
			l := Loop{ModelName: "terminal", Tools: testTools(), Limits: Limits{3, 3},
				Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
					modelCalls++
					if failureKind == "tool" {
						return calls("one", "two"), nil
					}
					return Reply{Usage: &Usage{TotalTokens: 1, InputTokens: 1}}, want
				}), Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) {
					toolCalls++
					return ToolResult{Content: "partial"}, want
				}),
				Checkpoint: func(_ context.Context, c Continuation) error { saved = jsonContinuation(t, c); return nil }}
			result, err := l.Run(context.Background(), testInitial())
			if !errors.Is(err, want) || saved.Phase != PhaseDone || !reflect.DeepEqual(result, saved.Result) {
				t.Fatalf("result=%+v err=%v checkpoint=%+v", result, err, saved)
			}
			if failureKind == "budget" && result.Reason != ExitLimitReached {
				t.Fatalf("budget reason=%s", result.Reason)
			}
			beforeModel, beforeTool := modelCalls, toolCalls
			got, gotErr := l.Resume(context.Background(), saved)
			if gotErr == nil || !reflect.DeepEqual(got, result) || beforeModel != modelCalls || beforeTool != toolCalls {
				t.Fatalf("terminal failure retried: %+v %v", got, gotErr)
			}
		})
	}
}

func TestCheckpointedFinalReplyCannotCompleteAfterCancellation(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			if mode == "deadline" {
				ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
			}
			defer cancel()
			l := Loop{ModelName: "late-final", Limits: Limits{3, 3}, Tools: testTools(),
				Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
					if mode == "cancel" {
						cancel()
					} else {
						<-ctx.Done()
					}
					return Reply{Content: "observed reply", Finish: FinishStop, Usage: &Usage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2}}, nil
				}), Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) {
					t.Fatal("unexpected tool")
					return ToolResult{}, nil
				}),
				Checkpoint: func(_ context.Context, c Continuation) error { return ValidateContinuation(c) }}
			r, err := l.Run(ctx, testInitial())
			want := ExitCancelled
			cause := context.Canceled
			if mode == "deadline" {
				want = ExitDeadlineExceeded
				cause = context.DeadlineExceeded
			}
			if r.Reason != want || !errors.Is(err, cause) || r.Messages[len(r.Messages)-1].Content != "observed reply" || len(r.Usage) != 1 || r.Usage[0].TotalTokens != 2 {
				t.Fatalf("late reply lost or completed: %+v %v", r, err)
			}
		})
	}
}
func TestReturnedTransportFailureWithLocalEvidenceErrorsCannotBeResolved(t *testing.T) {
	for _, local := range []error{ErrModelRecoveryBlocked, trace.ErrClosed, trace.ErrPersistence, trace.ErrInvalid} {
		var saved Continuation
		l := Loop{ModelName: "blocked-retry", Limits: Limits{2, 2}, Tools: testTools(), Model: modelFunc(func(context.Context, []Message, []ToolSpec) (Reply, error) {
			return Reply{}, errors.Join(ErrModelTransport, local)
		}), Executor: executorFunc(func(context.Context, ToolCall) (ToolResult, error) { return ToolResult{}, nil }), Checkpoint: func(_ context.Context, c Continuation) error { saved = c; return nil }}
		if _, err := l.Run(context.Background(), testInitial()); !errors.Is(err, local) {
			t.Fatal(err)
		}
		if _, err := ResolveModelFailure(saved); err == nil {
			t.Fatal("local failure treated as pure model transport", local)
		}
	}
}
