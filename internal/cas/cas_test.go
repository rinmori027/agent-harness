package cas_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/secacy/agent-harness/internal/cas"
)

func TestLocalFSStore_BlobAndWorkspaceStatCacheAndGC(t *testing.T) {
	ctx := context.Background()
	store, err := cas.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalFSStore: %v", err)
	}

	// 1. Standalone blob round-trip (used by contextmgr offloading).
	payload := []byte("large compiler diagnostic output\nline 2\n")
	blobSHA, err := store.PutBlob(ctx, payload)
	if err != nil {
		t.Fatalf("PutBlob: %v", err)
	}
	got, err := store.GetBlob(ctx, blobSHA)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("GetBlob mismatch: got=%q err=%v", got, err)
	}

	// 2. Workspace capture & stat-cache hit verification.
	wsDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(wsDir, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	f1 := filepath.Join(wsDir, "pkg", "a.go")
	f2 := filepath.Join(wsDir, "pkg", "b.go")
	if err := os.WriteFile(f1, []byte("package pkg\nfunc A() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, []byte("package pkg\nfunc B() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	snap1, err := store.PutWorkspace(ctx, wsDir)
	if err != nil {
		t.Fatalf("PutWorkspace 1: %v", err)
	}
	st1 := store.StatCacheStats()
	if st1.Misses != 2 || st1.Hits != 0 {
		t.Fatalf("expected 2 misses / 0 hits on first capture, got %+v", st1)
	}

	// Second capture with no modifications -> 2 stat-cache hits, identical snapshot hash!
	snap2, err := store.PutWorkspace(ctx, wsDir)
	if err != nil {
		t.Fatalf("PutWorkspace 2: %v", err)
	}
	if snap2 != snap1 {
		t.Fatalf("expected identical snapshot hash, got %s vs %s", snap2, snap1)
	}
	st2 := store.StatCacheStats()
	if st2.Hits != 2 || st2.Misses != 2 {
		t.Fatalf("expected 2 hits / 2 misses after unchanged capture, got %+v", st2)
	}

	// Modify f2 (change content & advance mtime) -> 1 hit (f1) + 1 miss (f2), new snapshot hash!
	future := time.Now().Add(2 * time.Second)
	if err := os.WriteFile(f2, []byte("package pkg\nfunc B() { println(1) }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(f2, future, future)

	snap3, err := store.PutWorkspace(ctx, wsDir)
	if err != nil {
		t.Fatalf("PutWorkspace 3: %v", err)
	}
	if snap3 == snap1 {
		t.Fatal("expected distinct snapshot hash after editing f2")
	}
	st3 := store.StatCacheStats()
	if st3.Hits != 3 || st3.Misses != 3 {
		t.Fatalf("expected 3 hits / 3 misses after editing 1 of 2 files, got %+v", st3)
	}

	// 3. Restore snap3 into a fresh directory and verify hash matches WorkspaceSnapshotHash.
	restored := filepath.Join(t.TempDir(), "restored")
	if err := store.RestoreToNewDir(ctx, snap3, restored); err != nil {
		t.Fatalf("RestoreToNewDir: %v", err)
	}
	computedHash, err := cas.WorkspaceSnapshotHash(ctx, restored)
	if err != nil || computedHash != snap3 {
		t.Fatalf("restored hash mismatch: got %s want %s err=%v", computedHash, snap3, err)
	}

	// 4. GC keeping snap3 AND standalone blobSHA -> deletes snap1 and old f2 blob, preserves blobSHA!
	gcStats, err := store.GC(map[string]bool{snap3: true}, map[string]bool{blobSHA: true})
	if err != nil {
		t.Fatalf("GC: %v", err)
	}
	if gcStats.DeletedSnapshots != 1 || gcStats.DeletedBlobs != 1 {
		t.Fatalf("expected 1 deleted snapshot and 1 deleted blob, got %+v", gcStats)
	}
	if ok, _ := store.HasBlob(ctx, blobSHA); !ok {
		t.Fatal("GC unexpectedly deleted live standalone offloaded blob")
	}
	if !store.HasSnapshot(ctx, snap3) {
		t.Fatal("GC unexpectedly damaged live snapshot snap3")
	}
}

func TestLocalFSStore_ConcurrentPutBlobSafety(t *testing.T) {
	ctx := context.Background()
	store, err := cas.NewLocalFSStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	data := []byte("shared concurrent blob payload")
	var wg sync.WaitGroup
	hashes := make([]string, 16)
	errs := make([]error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			hashes[idx], errs[idx] = store.PutBlob(ctx, data)
		}(i)
	}
	wg.Wait()
	for i := 0; i < 16; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d PutBlob failed: %v", i, errs[i])
		}
		if hashes[i] != hashes[0] {
			t.Fatalf("hash mismatch: %s vs %s", hashes[i], hashes[0])
		}
	}
}
