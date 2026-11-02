package stepresume

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
)

type returnedFailureModel struct {
	fixtureModel
	kind string
}

func (m returnedFailureModel) Complete(ctx context.Context, msgs []agent.Message, tools []agent.ToolSpec) (agent.Reply, error) {
	for _, msg := range msgs {
		if msg.ToolCallID == "edit-one" {
			switch m.kind {
			case "budget-persistence":
				if err := os.Chmod(filepath.Join(m.root, "session/generations/000001/budget"), 0500); err != nil {
					return agent.Reply{}, err
				}
				return agent.Reply{}, errors.Join(agent.ErrModelTransport, io.ErrUnexpectedEOF)
			case "transport":
				return agent.Reply{}, errors.Join(agent.ErrModelTransport, io.ErrUnexpectedEOF)
			case "untyped":
				return agent.Reply{}, io.ErrUnexpectedEOF
			case "budget":
				return agent.Reply{}, agent.ErrModelBudget
			}
		}
	}
	return m.fixtureModel.Complete(ctx, msgs, tools)
}
func failedTransportFixture(t *testing.T, kind string) (string, Config) {
	t.Helper()
	root, deadline := newFixture(t)
	c := fixtureConfig(t, root, "", deadline)
	c.Loop.Model = returnedFailureModel{fixtureModel{root, ""}, kind}
	if r, err := Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); err == nil || r.ModelCalls != 2 {
		t.Fatalf("fixture failed to reach second returned request: %+v %v", r, err)
	}
	c.Loop.Model = fixtureModel{root, ""}
	return root, c
}
func TestExplicitTransportRecoveryCanFailAgainWithoutRefundingUnknown(t *testing.T) {
	root, c := failedTransportFixture(t, "transport")
	c.Loop.Model = returnedFailureModel{fixtureModel{root, ""}, "transport"}
	if _, err := RetryModelFailure(context.Background(), c); !errors.Is(err, agent.ErrModelTransport) {
		t.Fatal(err)
	}
	c.Loop.Model = fixtureModel{root, ""}
	if r, err := RetryModelFailure(context.Background(), c); err != nil || r.Reason != agent.ExitCompleted || r.ModelCalls != 5 {
		t.Fatalf("recovery %+v %v", r, err)
	}
	var ledger budget.Snapshot
	if err := readRecord(filepath.Join(c.Directory, "generations/000003/budget/budget.json"), &ledger); err != nil {
		t.Fatal(err)
	}
	if ledger.Totals.Calls != 5 || ledger.Totals.KnownTokens != 30 || ledger.Totals.UnknownTokens != 320 || ledger.Totals.ReservedTokens != 0 {
		t.Fatal(ledger.Totals)
	}
	if _, err := Resume(context.Background(), c); err != nil {
		t.Fatal("retry chain failed validation", err)
	}
}
func TestExplicitTransportRecoveryRejectsUnsafeInputs(t *testing.T) {
	for _, kind := range []string{"workspace", "resources", "receipt", "untyped", "budget", "expired", "missing-receipt"} {
		t.Run(kind, func(t *testing.T) {
			failkind := "transport"
			if kind == "untyped" || kind == "budget" {
				failkind = kind
			}
			root, c := failedTransportFixture(t, failkind)
			switch kind {
			case "workspace":
				if err := os.WriteFile(filepath.Join(root, "workspace/value.txt"), []byte("drift"), 0600); err != nil {
					t.Fatal(err)
				}
			case "resources":
				c.CheckResources = func(context.Context) (ResourceEvidence, error) {
					return ResourceEvidence{Scope: c.ResourceScope, CheckedAt: time.Now(), Quiescent: false}, nil
				}
			case "receipt":
				p := filepath.Join(c.Directory, "generations/000001/result.json")
				var r receipt
				if err := readRecord(p, &r); err != nil {
					t.Fatal(err)
				}
				r.Error += " changed"
				if err := replaceTestJSON(p, r); err != nil {
					t.Fatal(err)
				}
			case "expired": // Keep stored identity unchanged; an already-expired caller prevents new activation.
				parent, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				defer cancel()
				if _, err := RetryModelFailure(parent, c); err == nil {
					t.Fatal("expired parent accepted")
				}
				return
			case "missing-receipt":
				if err := os.Remove(filepath.Join(c.Directory, "generations/000001/result.json")); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := RetryModelFailure(context.Background(), c); err == nil {
				t.Fatal("unsafe returned failure retried")
			}
			entries, err := os.ReadDir(filepath.Join(c.Directory, "generations"))
			if err != nil || len(entries) != 1 {
				t.Fatal("rejection activated another ledger", entries, err)
			}
		})
	}
}
func TestTransportRecoveryProvenanceCannotBeDowngraded(t *testing.T) {
	for _, kind := range []string{"receipt-deleted", "receipt-changed", "resolution-downgraded"} {
		t.Run(kind, func(t *testing.T) {
			_, c := failedTransportFixture(t, "transport")
			if _, err := RetryModelFailure(context.Background(), c); err != nil {
				t.Fatal(err)
			}
			previous := filepath.Join(c.Directory, "generations/000001/result.json")
			if kind == "receipt-changed" {
				var r receipt
				if err := readRecord(previous, &r); err != nil {
					t.Fatal(err)
				}
				r.Error += " corrupted"
				if err := replaceTestJSON(previous, r); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := os.Remove(previous); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "resolution-downgraded" {
				p := filepath.Join(c.Directory, "generations/000002/activation.json")
				var a activation
				if err := readRecord(p, &a); err != nil {
					t.Fatal(err)
				}
				a.Resolution = "continue"
				a.SourceResultSHA256 = ""
				if err := replaceTestJSON(p, a); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := Resume(context.Background(), c); err == nil {
				t.Fatal("lost source receipt provenance accepted")
			}
		})
	}
}
func TestExplicitTransportRecoveryCannotBypassModelOrTokenBudget(t *testing.T) {
	for _, which := range []string{"calls", "tokens", "model-attempts"} {
		t.Run(which, func(t *testing.T) {
			root, deadline := newFixture(t)
			c := fixtureConfig(t, root, "", deadline)
			if which == "calls" {
				c.BudgetLimits.MaxCalls = 2
			}
			if which == "tokens" {
				c.BudgetLimits.MaxTokens = 170
			}
			if which == "model-attempts" {
				c.Loop.Limits.MaxModelCalls = 2
			}
			c.Loop.Model = returnedFailureModel{fixtureModel{root, ""}, "transport"}
			if _, err := Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); !errors.Is(err, agent.ErrModelTransport) {
				t.Fatal(err)
			}
			c.Loop.Model = fixtureModel{root, ""}
			r, err := RetryModelFailure(context.Background(), c)
			if r.Reason != agent.ExitLimitReached {
				t.Fatalf("budget not stopped: %+v %v", r, err)
			}
			var ledger budget.Snapshot
			if err := readRecord(filepath.Join(c.Directory, "generations/000002/budget/budget.json"), &ledger); err != nil {
				t.Fatal(err)
			}
			if ledger.Totals.Calls != 2 || ledger.Totals.UnknownTokens != 160 || ledger.Totals.KnownTokens != 10 {
				t.Fatal(ledger.Totals)
			}
		})
	}
}
func replaceTestJSON(path string, v any) error {
	// Tests deliberately corrupt durable evidence; production never overwrites it.
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0600)
}

func TestReturnedEOFCannotHideBudgetPersistenceFailure(t *testing.T) {
	root, deadline := newFixture(t)
	c := fixtureConfig(t, root, "", deadline)
	path := filepath.Join(c.Directory, "generations/000001/budget")
	defer os.Chmod(path, 0700)
	c.Loop.Model = returnedFailureModel{fixtureModel{root, ""}, "budget-persistence"}
	_, err := Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}})
	if !errors.Is(err, budget.ErrPersistence) || !errors.Is(err, agent.ErrModelRecoveryBlocked) {
		t.Fatal("local settlement failure not retained", err)
	}
	if err := os.Chmod(path, 0700); err != nil {
		t.Fatal(err)
	}
	c.Loop.Model = fixtureModel{root, ""}
	if _, err := RetryModelFailure(context.Background(), c); !errors.Is(err, ErrUnsafeResume) {
		t.Fatal("persistence failure reopened as pure EOF", err)
	}
	entries, err := os.ReadDir(filepath.Join(c.Directory, "generations"))
	if err != nil || len(entries) != 1 {
		t.Fatal(entries, err)
	}
}
func TestReturnedEOFRecoveryCannotExtendOriginalDeadline(t *testing.T) {
	root, _ := newFixture(t)
	c := fixtureConfig(t, root, "", time.Now().UTC().Add(2*time.Second))
	c.Loop.Model = returnedFailureModel{fixtureModel{root, ""}, "transport"}
	if _, err := Start(context.Background(), c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); !errors.Is(err, agent.ErrModelTransport) {
		t.Fatal(err)
	}
	time.Sleep(time.Until(c.Deadline) + time.Millisecond)
	c.Loop.Model = fixtureModel{root, ""}
	if _, err := RetryModelFailure(context.Background(), c); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("original deadline was extended", err)
	}
	entries, err := os.ReadDir(filepath.Join(c.Directory, "generations"))
	if err != nil || len(entries) != 1 {
		t.Fatal(entries, err)
	}
}
func TestStartInitializationHonorsOriginalDeadline(t *testing.T) {
	root, _ := newFixture(t)
	c := fixtureConfig(t, root, "", time.Now().UTC().Add(50*time.Millisecond))
	c.CheckResources = func(ctx context.Context) (ResourceEvidence, error) {
		<-ctx.Done()
		return ResourceEvidence{}, ctx.Err()
	}
	started := time.Now()
	parent, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := Start(parent, c, []agent.Message{{Role: agent.RoleUser, Content: "two edits"}}); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > 500*time.Millisecond {
		t.Fatal("resource initialization escaped deadline", err, time.Since(started))
	}
}
