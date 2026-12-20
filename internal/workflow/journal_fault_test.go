package workflow

import (
	"context"
	"errors"
	"os"
	"testing"
)

func TestFileJournal_FsyncFailurePoisonsWriterAndPreservesIntegrity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	j, err := OpenFileJournal(dir)
	if err != nil {
		t.Fatalf("OpenFileJournal: %v", err)
	}
	ev1, err := NewEvent(EventChangeSetCreated, ChangeSetCreatedPayload{
		ChangeSetID: "cs-fsync",
		TopoOrder:   []string{"a"},
		Nodes:       []NodeInitSpec{{RepoID: "a", Kind: KindAgentManaged}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.Append(ctx, ev1); err != nil {
		t.Fatalf("Append 1: %v", err)
	}

	// Inject fsync failure on append 2!
	j.syncFn = func(*os.File) error { return errors.New("simulated EIO on fsync") }
	ev2, _ := NewEvent(EventNodeStarted, NodeStartedPayload{RepoID: "a", Attempt: 1})
	if _, err := j.Append(ctx, ev2); err == nil {
		t.Fatal("expected fsync error on Append 2")
	}

	// Subsequent Append on the same poisoned writer MUST fail closed with ErrJournalPoisoned
	// instead of reusing seq=2 over dirty disk bytes!
	j.syncFn = func(f *os.File) error { return f.Sync() }
	if _, err := j.Append(ctx, ev2); !errors.Is(err, ErrJournalPoisoned) {
		t.Fatalf("expected ErrJournalPoisoned on subsequent append, got %v", err)
	}
	_ = j.Close()

	// Reopening the journal cleanly MUST load ev1 without ErrJournalCorrupt and accept seq=2!
	j2, err := OpenFileJournal(dir)
	if err != nil {
		t.Fatalf("reopen after fsync failure: %v", err)
	}
	defer func() { _ = j2.Close() }()
	loaded, err := j2.Load(ctx)
	if err != nil || len(loaded) != 1 || loaded[0].Seq != 1 {
		t.Fatalf("expected 1 clean event on reopen, got len=%d err=%v", len(loaded), err)
	}
	committed2, err := j2.Append(ctx, ev2)
	if err != nil || committed2.Seq != 2 {
		t.Fatalf("expected clean seq=2 after reopen, got seq=%d err=%v", committed2.Seq, err)
	}
}
