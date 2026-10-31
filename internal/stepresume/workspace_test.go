package stepresume

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func wsTestWrite(t *testing.T, root, name, content string, mode os.FileMode) {
	t.Helper()
	full := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(full), 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(full, mode); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceRestorePreservesBytesDirectoriesPermissionsAndOriginal(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "work")
	if err := os.Mkdir(root, 0750); err != nil {
		t.Fatal(err)
	}
	wsTestWrite(t, root, "sub/keep", "initial\x00bytes\n", 0640)
	wsTestWrite(t, root, "executable", "#!/bin/sh\n", 0751)
	if err := os.Mkdir(filepath.Join(root, "empty"), 0710); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(root, "sub"), 0751); err != nil {
		t.Fatal(err)
	}
	saved, err := Capture(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	if err := saved.Matches(ctx, root); err != nil {
		t.Fatal(err)
	}
	if saved[0].Path != "." || saved[0].Mode != 0750 || len(saved.Digest()) != 64 {
		t.Fatal(saved)
	}
	wsTestWrite(t, root, "sub/keep", "changed", 0600)
	wsTestWrite(t, root, "extra", "extra", 0600)
	if err := os.Remove(filepath.Join(root, "executable")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "empty")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	beforeRestore, err := Capture(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	if err := saved.Matches(ctx, root); err == nil {
		t.Fatal("drift was accepted")
	}
	if err := saved.Restore(ctx, root); err != nil {
		t.Fatal(err)
	}
	actual, err := Capture(ctx, root)
	if err != nil || !reflect.DeepEqual(saved, actual) {
		t.Fatalf("restored tree differs: %v\nwant %+v\ngot %+v", err, saved, actual)
	}
	backups, err := filepath.Glob(filepath.Join(filepath.Dir(root), ".work-backup-*", "original"))
	if err != nil || len(backups) != 1 {
		t.Fatalf("original backup not retained: %v %v", backups, err)
	}
	if err := beforeRestore.Matches(ctx, backups[0]); err != nil {
		t.Fatalf("backup does not preserve the original: %v", err)
	}
	staged, err := filepath.Glob(filepath.Join(filepath.Dir(root), ".work-restore-*"))
	if err != nil || len(staged) != 0 {
		t.Fatalf("successful publication left a staged root: %v %v", staged, err)
	}
}

func TestWorkspaceMatchesRejectsMetadataOnlyAndSameSizeDrift(t *testing.T) {
	for _, mode := range []string{"same-size-bytes", "file-mode", "directory-mode", "extra-empty-directory"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			wsTestWrite(t, root, "d/f", "aaaa", 0640)
			saved, err := Capture(context.Background(), root)
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "same-size-bytes":
				info, _ := os.Stat(filepath.Join(root, "d/f"))
				wsTestWrite(t, root, "d/f", "bbbb", 0640)
				if err := os.Chtimes(filepath.Join(root, "d/f"), info.ModTime(), info.ModTime()); err != nil {
					t.Fatal(err)
				}
			case "file-mode":
				if err := os.Chmod(filepath.Join(root, "d/f"), 0600); err != nil {
					t.Fatal(err)
				}
			case "directory-mode":
				if err := os.Chmod(filepath.Join(root, "d"), 0700); err != nil {
					t.Fatal(err)
				}
			case "extra-empty-directory":
				if err := os.Mkdir(filepath.Join(root, "new"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := saved.Matches(context.Background(), root); err == nil {
				t.Fatal("workspace drift accepted")
			}
		})
	}
}

func TestWorkspaceRejectsLinksAndUnsafeRoots(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	root := filepath.Join(parent, "real")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	wsTestWrite(t, root, "f", "safe", 0600)
	saved, err := Capture(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(parent, "link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", string(filepath.Separator), link, filepath.Join(parent, "missing"), filepath.Join(root, "f")} {
		if _, err := Capture(ctx, name); err == nil {
			t.Fatalf("unsafe root accepted by Capture: %q", name)
		}
		if err := saved.Restore(ctx, name); err == nil {
			t.Fatalf("unsafe root accepted by Restore: %q", name)
		}
	}
	if err := os.Symlink("f", filepath.Join(root, "inner-link")); err != nil {
		t.Fatal(err)
	}
	if _, err := Capture(ctx, root); err == nil {
		t.Fatal("inner symlink accepted")
	}
	if err := saved.Matches(ctx, root); err == nil {
		t.Fatal("inner symlink drift accepted")
	}
}

func TestWorkspaceRejectsSpecialFiles(t *testing.T) {
	root, err := os.MkdirTemp("", "ws-socket-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	listener, err := net.Listen("unix", filepath.Join(root, "socket"))
	if err != nil {
		t.Skip("Unix sockets unavailable:", err)
	}
	defer listener.Close()
	if _, err := Capture(context.Background(), root); err == nil {
		t.Fatal("socket accepted as a workspace file")
	}
}

func TestWorkspaceInvalidTreesCannotModifyRoot(t *testing.T) {
	rootEntry := File{Path: ".", Directory: true, Mode: 0700}
	cases := map[string]Tree{
		"empty":            nil,
		"no-root":          {{Path: "file", Mode: 0600}},
		"root-file":        {{Path: ".", Mode: 0600}},
		"root-data":        {{Path: ".", Directory: true, Data: []byte("x")}},
		"absolute":         {rootEntry, {Path: "/outside", Mode: 0600}},
		"traversal":        {rootEntry, {Path: "../outside", Mode: 0600}},
		"unclean":          {rootEntry, {Path: "a/../outside", Mode: 0600}},
		"backslash":        {rootEntry, {Path: "a\\b", Mode: 0600}},
		"nul":              {rootEntry, {Path: "a\x00b", Mode: 0600}},
		"duplicate":        {rootEntry, {Path: "a", Mode: 0600}, {Path: "a", Mode: 0600}},
		"unsorted":         {rootEntry, {Path: "b", Mode: 0600}, {Path: "a", Mode: 0600}},
		"missing-parent":   {rootEntry, {Path: "a/b", Mode: 0600}},
		"file-parent":      {rootEntry, {Path: "a", Mode: 0600}, {Path: "a/b", Mode: 0600}},
		"unsupported-mode": {rootEntry, {Path: "a", Mode: uint32(os.ModeSymlink)}},
		"directory-data":   {rootEntry, {Path: "a", Directory: true, Data: []byte("x")}},
	}
	for name, tree := range cases {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			wsTestWrite(t, root, "original", "unique original bytes", 0600)
			before, err := Capture(context.Background(), root)
			if err != nil {
				t.Fatal(err)
			}
			if tree.Validate() == nil || tree.Restore(context.Background(), root) == nil {
				t.Fatal("invalid tree accepted")
			}
			if err := before.Matches(context.Background(), root); err != nil {
				t.Fatal("invalid restore modified original", err)
			}
		})
	}
}

func TestWorkspaceLimitsAndCancellation(t *testing.T) {
	tooMany := make(Tree, MaxWorkspaceFiles+1)
	tooMany[0] = File{Path: ".", Directory: true}
	if err := tooMany.Validate(); err == nil {
		t.Fatal("entry limit ignored")
	}
	// Reuse one slice across entries to test the aggregate byte bound without
	// allocating the full limit in a unit test.
	chunk := make([]byte, 1<<20)
	tooLarge := Tree{{Path: ".", Directory: true}}
	for i := 0; i <= MaxWorkspaceBytes/len(chunk); i++ {
		tooLarge = append(tooLarge, File{Path: strings.Repeat("a", i+1), Data: chunk})
	}
	if err := tooLarge.Validate(); err == nil {
		t.Fatal("aggregate byte limit ignored")
	}
	root := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Capture(ctx, root); !errors.Is(err, context.Canceled) {
		t.Fatalf("capture cancellation lost: %v", err)
	}
	valid := Tree{{Path: ".", Directory: true, Mode: 0700}}
	if err := valid.Restore(ctx, root); !errors.Is(err, context.Canceled) {
		t.Fatalf("restore cancellation lost: %v", err)
	}
}
