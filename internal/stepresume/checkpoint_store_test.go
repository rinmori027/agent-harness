package stepresume

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
)

func TestFileCheckpointStoreRoundTripAndLoadChain(t *testing.T) {
	dir := t.TempDir()
	store := NewFileCheckpointStore(dir)
	if err := store.Init(); err != nil {
		t.Fatalf("Init: %v", err)
	}

	ws := Tree{
		{Path: ".", Mode: 0o755, Directory: true},
		{Path: "a.txt", Mode: 0o644, Data: []byte("hello")},
	}
	snap := budget.Snapshot{
		SchemaVersion: 1,
		CampaignID:    "step-test",
		Profile: budget.Profile{
			Provider:        "test",
			Endpoint:        "https://example.invalid",
			Model:           "m",
			ContextTokens:   100,
			MaxOutputTokens: 100,
			SourceSHA256:    "0000000000000000000000000000000000000000000000000000000000000000",
			VerifiedAt:      time.Unix(1700000000, 0).UTC(),
		},
		Limits:  budget.Limits{MaxCalls: 5, MaxTokens: 1000},
		Targets: map[string]budget.Account{"task": {Limits: budget.Limits{MaxCalls: 5, MaxTokens: 1000}}},
		Calls:   []budget.Call{},
	}
	cont := agent.Continuation{
		Phase: agent.PhaseModelReady,
		Result: agent.Result{
			Messages: []agent.Message{{Role: agent.RoleUser, Content: "hi"}},
		},
	}

	var stages []string
	cp1 := Checkpoint{
		Version:        1,
		Sequence:       1,
		Generation:     1,
		IdentitySHA256: "1111111111111111111111111111111111111111111111111111111111111111",
		Continuation:   cont,
		Workspace:      ws,
		Budget:         snap,
	}
	h1, err := store.Commit(context.Background(), cp1, func(kind string) { stages = append(stages, kind) })
	if err != nil {
		t.Fatalf("Commit 1: %v", err)
	}
	if h1.Sequence != 1 || h1.SHA256 != cp1.Digest() {
		t.Fatalf("unexpected head 1: %+v", h1)
	}
	if len(stages) != 8 {
		t.Fatalf("expected 8 observe stages (4 checkpoint + 4 head), got %d: %v", len(stages), stages)
	}

	cp2 := cp1
	cp2.Sequence = 2
	cp2.Previous = h1.SHA256
	h2, err := store.Commit(context.Background(), cp2, nil)
	if err != nil {
		t.Fatalf("Commit 2: %v", err)
	}

	gotHead, chain, err := LoadChain(context.Background(), store)
	if err != nil {
		t.Fatalf("LoadChain: %v", err)
	}
	if gotHead != h2 || len(chain) != 2 {
		t.Fatalf("unexpected chain: head=%+v len=%d", gotHead, len(chain))
	}
	if chain[0].Digest() != h1.SHA256 || chain[1].Digest() != h2.SHA256 {
		t.Fatalf("digest mismatch in chain")
	}
	if _, err := store.LoadCheckpoint(context.Background(), "../bad"); err == nil {
		t.Fatalf("expected invalid sha rejection")
	}
	if filepath.Base(dir) == "" {
		t.Fatalf("unexpected empty dir")
	}
}
