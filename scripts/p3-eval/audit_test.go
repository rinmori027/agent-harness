package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/stepresume"
	"github.com/secacy/agent-harness/internal/writer"
)

type auditModel struct{ profile budget.Profile }

func (m auditModel) BudgetProfile() (budget.Profile, error) { return m.profile, nil }
func (m auditModel) Complete(context.Context, []agent.Message, []agent.ToolSpec) (agent.Reply, error) {
	return agent.Reply{Content: "done", Finish: agent.FinishStop, Usage: &agent.Usage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2}}, nil
}

func auditFixture(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	workspace := t.TempDir()
	if err := os.WriteFile(filepath.Join(workspace, "value.txt"), []byte("fixed"), 0600); err != nil {
		t.Fatal(err)
	}
	lease, err := writer.Create(root)
	if err != nil {
		t.Fatal(err)
	}
	host := map[string]any{"purpose": "synthetic session audit"}
	if err := writeJSON(filepath.Join(root, "host.json"), host); err != nil {
		t.Fatal(err)
	}
	binding := auditDigest(host)
	tools, err := repotools.New(repotools.Config{Workspace: workspace})
	if err != nil {
		t.Fatal(err)
	}
	profile := budget.Profile{Provider: "controlled", Endpoint: "fixture://p3-audit", Model: "synthetic", ContextTokens: 64, MaxOutputTokens: 16, SourceSHA256: strings.Repeat("a", 64), VerifiedAt: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)}
	scope := "step-host-" + binding
	config := stepresume.Config{Directory: filepath.Join(root, "session"), Workspace: workspace, BindingSHA256: binding, ResourceScope: scope,
		Effects: map[string]stepresume.Effect{"list_files": stepresume.ReadOnly, "read_file": stepresume.ReadOnly, "search": stepresume.ReadOnly, "replace_text": stepresume.WorkspaceWrite},
		CheckResources: func(context.Context) (stepresume.ResourceEvidence, error) {
			return stepresume.ResourceEvidence{Scope: scope, Quiescent: true, CheckedAt: time.Now()}, nil
		}, Profile: profile, BudgetLimits: budget.Limits{MaxCalls: 2, MaxTokens: 1000}, Deadline: time.Now().Add(time.Minute),
		Loop: agent.Loop{ModelName: profile.Model, Model: auditModel{profile}, Executor: tools, Tools: tools.Specs(), Limits: agent.Limits{MaxModelCalls: 2, MaxToolCalls: 4}, CompletionPolicy: agent.FinalResponseV1}}
	result, err := stepresume.Start(context.Background(), config, []agent.Message{{Role: agent.RoleUser, Content: "complete without changing files"}})
	if err != nil || result.Reason != agent.ExitCompleted {
		t.Fatalf("synthetic session: %+v %v", result, err)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	return root, workspace
}

func TestP3SessionAuditBindsCurrentCandidateWithoutResuming(t *testing.T) {
	root, workspace := auditFixture(t)
	ledgerPath := filepath.Join(root, "session/generations/000001/budget/budget.json")
	before, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := auditSession(context.Background(), root, &output); err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if err := json.Unmarshal(output.Bytes(), &result); err != nil || result["valid"] != true || result["workspace_matches_checkpoint"] != true {
		t.Fatalf("audit: %s %v", output.String(), err)
	}
	after, _ := os.ReadFile(ledgerPath)
	if !bytes.Equal(before, after) {
		t.Fatal("audit changed the cumulative ledger")
	}
	entries, _ := os.ReadDir(filepath.Join(root, "session/generations"))
	if len(entries) != 1 {
		t.Fatal("audit activated another generation")
	}
	if err := os.WriteFile(filepath.Join(workspace, "value.txt"), []byte("changed after reference"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := auditSession(context.Background(), root, &output); err == nil {
		t.Fatal("changed current candidate accepted for clean receipt")
	}
}

func TestP3SessionAuditRejectsCheckpointAndDuplicateRecordMutation(t *testing.T) {
	root, _ := auditFixture(t)
	path := filepath.Join(root, "session/head.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Duplicate equal keys must not disappear through decoding into a struct.
	data = bytes.Replace(data, []byte("{\n"), []byte("{\n  \"version\": 1,\n"), 1)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := auditSession(context.Background(), root, new(bytes.Buffer)); err == nil {
		t.Fatal("noncanonical duplicate step record accepted")
	}
}
