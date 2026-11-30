package stepresume

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

// Workspace snapshots are intentionally bounded: the representation is held in
// memory and embedded in recovery evidence. Larger workspaces need another
// snapshot backend, rather than unbounded allocation by this implementation.
const (
	MaxWorkspaceFiles = 20000 // Includes directories and the root entry.
	MaxWorkspaceBytes = 128 << 20
)

const wsPermissions = os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky

type File struct {
	Path      string `json:"path"`
	Mode      uint32 `json:"mode"`
	Data      []byte `json:"data,omitempty"`
	Directory bool   `json:"directory,omitempty"`
}

// Tree includes the root directory as "." and is sorted by slash-separated
// relative path. It preserves regular-file bytes, empty directories and Unix
// permission bits, not ownership, timestamps, ACLs or extended attributes.
type Tree []File

// Capture requires the caller's exclusive writer ownership and stopped execution
// resources. It rejects links and special files instead of following them.
func Capture(ctx context.Context, root string) (Tree, error) {
	root, err := wsRoot(root)
	if err != nil {
		return nil, err
	}
	var tree Tree
	var bytes int64
	err = filepath.WalkDir(root, func(name string, entry fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			return walkErr
		}
		if len(tree) >= MaxWorkspaceFiles {
			return fmt.Errorf("workspace exceeds %d entries", MaxWorkspaceFiles)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("unsupported workspace entry %s: %s", name, info.Mode())
		}
		rel, err := filepath.Rel(root, name)
		if err != nil {
			return err
		}
		item := File{Path: filepath.ToSlash(rel), Mode: uint32(info.Mode() & wsPermissions), Directory: info.IsDir()}
		if !item.Directory {
			file, err := os.Open(name)
			if err != nil {
				return err
			}
			opened, statErr := file.Stat()
			if statErr != nil || !opened.Mode().IsRegular() {
				return errors.Join(fmt.Errorf("workspace file changed type: %s", name), statErr, file.Close())
			}
			item.Data, err = io.ReadAll(io.LimitReader(wsContextReader{ctx, file}, int64(MaxWorkspaceBytes)-bytes+1))
			err = errors.Join(err, file.Close())
			if err != nil {
				return err
			}
			bytes += int64(len(item.Data))
			if bytes > MaxWorkspaceBytes {
				return fmt.Errorf("workspace exceeds %d content bytes", MaxWorkspaceBytes)
			}
		}
		tree = append(tree, item)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("capture workspace: %w", err)
	}
	sort.Slice(tree, func(i, j int) bool { return tree[i].Path < tree[j].Path })
	if err := tree.Validate(); err != nil {
		return nil, err
	}
	return tree, nil
}

func (t Tree) Validate() error {
	if len(t) == 0 || len(t) > MaxWorkspaceFiles || t[0].Path != "." || !t[0].Directory {
		return errors.New("workspace tree needs a root directory and bounded entry count")
	}
	seen := make(map[string]bool, len(t))
	var bytes int64
	for i, item := range t {
		if item.Path == "" || strings.ContainsAny(item.Path, "\\\x00") || path.IsAbs(item.Path) || filepath.VolumeName(filepath.FromSlash(item.Path)) != "" || path.Clean(item.Path) != item.Path || item.Path == ".." || strings.HasPrefix(item.Path, "../") || i > 0 && item.Path <= t[i-1].Path {
			return fmt.Errorf("invalid or unsorted workspace path %q", item.Path)
		}
		if item.Mode & ^uint32(wsPermissions) != 0 || item.Directory && len(item.Data) != 0 {
			return fmt.Errorf("invalid workspace mode or directory content: %s", item.Path)
		}
		if i > 0 {
			parent := path.Dir(item.Path)
			if directory, ok := seen[parent]; !ok || !directory {
				return fmt.Errorf("workspace path has no directory parent: %s", item.Path)
			}
		}
		if int64(len(item.Data)) > int64(MaxWorkspaceBytes)-bytes {
			return fmt.Errorf("workspace exceeds %d content bytes", MaxWorkspaceBytes)
		}
		bytes += int64(len(item.Data))
		seen[item.Path] = item.Directory
	}
	return nil
}

// Digest binds the complete canonical Tree. Call Validate before accepting a
// digest from untrusted or decoded data.
func (t Tree) Digest() string {
	data, _ := json.Marshal(t) // File contains only JSON-supported value types.
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (t Tree) Matches(ctx context.Context, root string) error {
	if err := t.Validate(); err != nil {
		return err
	}
	actual, err := Capture(ctx, root)
	if err != nil {
		return err
	}
	if t.Digest() != actual.Digest() {
		return errors.New("workspace content or permissions differ from the checkpoint")
	}
	return nil
}

// restoreObserve is an optional package-internal hook for crash-during-restore
// fault injection tests (F7). Nil in production.
var restoreObserve func(stage string)

// Restore requires exclusive ownership and stopped execution resources. It
// constructs a sibling staging tree, moves the original to a retained sibling
// .<root>-backup-*/original, and publishes the new tree.
//
// Invariant for omitting per-file fsync during staging:
//   - Restore is idempotent: source checkpoint blobs are immutable and already
//     durable on disk.
//   - Session recovery persists the new generation's completion/activation
//     marker (activation.json, fsynced) BEFORE any new tool execution starts.
//   - If a crash occurs mid-staging, root is untouched and Resume retries
//     Restore cleanly; if a crash occurs after publish but before activation,
//     Resume re-verifies/re-restores from the same committed head.
//
// The two renames are NOT one atomic transaction. An interruption can leave
// root missing: the outer session must inspect retained backup/staging material
// before proceeding. Restore never deletes the original backup, including on
// success, and refuses to operate when root is already missing.
func (t Tree) Restore(ctx context.Context, root string) (err error) {
	if err = t.Validate(); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	root, err = wsRoot(root)
	if err != nil {
		return err
	}
	parent, base := filepath.Dir(root), filepath.Base(root)
	stage, err := os.MkdirTemp(parent, "."+base+"-restore-")
	if err != nil {
		return err
	}
	backupDir := ""
	moved := false
	defer func() {
		if !moved {
			// Before the first rename the original is still authoritative.
			_ = os.RemoveAll(stage)
			if backupDir != "" {
				_ = os.Remove(backupDir) // Empty container only; never recursive.
			}
		} else if err != nil {
			err = fmt.Errorf("workspace publication incomplete; original retained at %s, staged tree at %s, destination %s: %w", filepath.Join(backupDir, "original"), stage, root, err)
		}
	}()
	for _, item := range t {
		if err = ctx.Err(); err != nil {
			return err
		}
		if item.Path == "." {
			continue
		}
		name := filepath.Join(stage, filepath.FromSlash(item.Path))
		if item.Directory {
			if err = os.Mkdir(name, 0700); err != nil {
				return err
			}
			continue
		}
		file, openErr := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if openErr != nil {
			return openErr
		}
		_, writeErr := file.Write(item.Data)
		if writeErr == nil {
			writeErr = file.Chmod(os.FileMode(item.Mode))
		}
		if err = errors.Join(writeErr, file.Close()); err != nil {
			return err
		}
		if restoreObserve != nil {
			restoreObserve("staging_file_written")
		}
	}
	// Apply recorded directory permissions bottom-up after children are written.
	for i := len(t) - 1; i >= 0; i-- {
		if err = ctx.Err(); err != nil {
			return err
		}
		item := t[i]
		if !item.Directory {
			continue
		}
		dir, openErr := os.Open(filepath.Join(stage, filepath.FromSlash(item.Path)))
		if openErr != nil {
			return openErr
		}
		chmodErr := dir.Chmod(os.FileMode(item.Mode))
		if err = errors.Join(chmodErr, dir.Close()); err != nil {
			return err
		}
	}
	if restoreObserve != nil {
		restoreObserve("staging_complete")
	}
	backupDir, err = os.MkdirTemp(parent, "."+base+"-backup-")
	if err != nil {
		return err
	}
	if err = wsSyncDir(parent); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = os.Rename(root, filepath.Join(backupDir, "original")); err != nil {
		return err
	}
	moved = true
	if err = errors.Join(wsSyncDir(backupDir), wsSyncDir(parent)); err != nil {
		return err
	}
	if restoreObserve != nil {
		restoreObserve("after_backup_rename")
	}
	if err = os.Rename(stage, root); err != nil {
		return err
	}
	return wsSyncDir(parent)
}

func wsSyncDir(name string) error {
	dir, err := os.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

type wsContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r wsContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func wsRoot(root string) (string, error) {
	if root == "" {
		return "", errors.New("workspace root is required")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	if filepath.Dir(abs) == abs {
		return "", errors.New("filesystem root cannot be a workspace")
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("workspace root must be an existing real directory")
	}
	return abs, nil
}
