package cas

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestCASPutRestoreEpochIsolationAndGC(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := NewStore(filepath.Join(root, "cas"))
	if err != nil {
		t.Fatal(err)
	}

	// Create initial workspace and snapshot it.
	srcDir := filepath.Join(root, "init")
	if err := os.MkdirAll(filepath.Join(srcDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "sub", "v.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	snap1, err := store.PutWorkspace(ctx, srcDir)
	if err != nil {
		t.Fatal(err)
	}
	if !store.HasSnapshot(snap1) {
		t.Fatalf("expected snap1 present")
	}

	// Worker 1 (epoch 1) restores into (task-1, epoch-1) and mutates it (simulating zombie write).
	workRoot := filepath.Join(root, "work")
	ws1 := EpochWorkspaceDir(workRoot, "task-1", 1)
	if err := store.RestoreToNewDir(ctx, snap1, ws1); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws1, "sub", "v.txt"), []byte("zombie-uncommitted"), 0o644); err != nil {
		t.Fatal(err)
	}
	zombieSnap, err := store.PutWorkspace(ctx, ws1)
	if err != nil {
		t.Fatal(err)
	}

	// Worker 2 (epoch 2) restores snap1 into brand-new (task-1, epoch-2): completely isolated from ws1!
	ws2 := EpochWorkspaceDir(workRoot, "task-1", 2)
	if err := store.RestoreToNewDir(ctx, snap1, ws2); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(ws2, "sub", "v.txt"))
	if err != nil || string(got) != "v1" {
		t.Fatalf("expected v1 in isolated epoch-2 workspace, got %q err=%v", string(got), err)
	}
	gotHash, err := WorkspaceSnapshotHash(ctx, ws2)
	if err != nil || gotHash != snap1 {
		t.Fatalf("restored workspace hash %q != snap1 %q (err=%v)", gotHash, snap1, err)
	}

	// Re-restoring into existing epoch dir must fail (prevents accidental reuse).
	if err := store.RestoreToNewDir(ctx, snap1, ws2); err == nil {
		t.Fatalf("expected error restoring into already existing epoch workspace")
	}

	// GC keeps only snap1, reclaiming zombieSnap and its unreferenced blob without touching snap1's blobs.
	gcStats, err := store.GC(map[string]bool{snap1: true})
	if err != nil {
		t.Fatal(err)
	}
	if gcStats.LiveSnapshots != 1 || gcStats.DeletedSnapshots != 1 || gcStats.DeletedBlobs != 1 {
		t.Fatalf("unexpected GC stats: %+v", gcStats)
	}
	if store.HasSnapshot(zombieSnap) {
		t.Fatalf("zombie snapshot should have been reclaimed by GC")
	}
	if !store.HasSnapshot(snap1) {
		t.Fatalf("live snapshot snap1 must survive GC")
	}
}
