// Package cas provides a shared content-addressed immutable snapshot object
// store and (task_id, epoch) isolated workspace materialization for distributed
// workers. Because snapshot objects are content-addressed and immutable, writes
// from zombie workers are harmless and reclaimed by GC.
package cas

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/secacy/agent-harness/internal/stepresume"
)

var sha256Re = regexp.MustCompile(`^[a-f0-9]{64}$`)

// ManifestEntry records one file or directory in a workspace snapshot.
type ManifestEntry struct {
	Path       string `json:"path"`
	Mode       uint32 `json:"mode"`
	BlobSHA256 string `json:"blob_sha256,omitempty"`
	Size       int64  `json:"size,omitempty"`
	Directory  bool   `json:"directory,omitempty"`
}

// Manifest is the canonical immutable snapshot descriptor stored under manifests/<hash>.json.
type Manifest struct {
	Version int             `json:"version"`
	Entries []ManifestEntry `json:"entries"`
}

// GCStats reports reclaimed unreferenced manifests and blobs.
type GCStats struct {
	LiveSnapshots    int
	LiveBlobs        int
	DeletedSnapshots int
	DeletedBlobs     int
	DeletedTemps     int
}

// Store is a filesystem-backed shared CAS object store safe for concurrent
// multi-process writers (via atomic temp + fsync + os.Link).
type Store struct {
	root string
}

// NewStore initializes the blobs/ and manifests/ directories under root.
func NewStore(root string) (*Store, error) {
	if root == "" {
		return nil, errors.New("cas root is required")
	}
	s := &Store{root: root}
	for _, dir := range []string{s.blobsDir(), s.manifestsDir()} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) blobsDir() string     { return filepath.Join(s.root, "blobs") }
func (s *Store) manifestsDir() string { return filepath.Join(s.root, "manifests") }

// EpochWorkspaceDir returns the isolated workspace path keyed by (task_id, epoch).
func EpochWorkspaceDir(workRoot, taskID string, epoch int64) string {
	safeTask := strings.ReplaceAll(taskID, "/", "_")
	return filepath.Join(workRoot, safeTask, fmt.Sprintf("epoch-%d", epoch))
}

// PutWorkspace captures a local workspace directory via stepresume.Capture,
// writes all unseen file blobs and the immutable manifest, and returns the
// canonical snapshot hash.
func (s *Store) PutWorkspace(ctx context.Context, workspaceDir string) (string, error) {
	tree, err := stepresume.Capture(ctx, workspaceDir)
	if err != nil {
		return "", err
	}
	entries := make([]ManifestEntry, len(tree))
	wroteBlob := false
	for i, item := range tree {
		entry := ManifestEntry{
			Path:      item.Path,
			Mode:      item.Mode,
			Directory: item.Directory,
		}
		if !item.Directory {
			sum := sha256.Sum256(item.Data)
			blobHash := hex.EncodeToString(sum[:])
			entry.BlobSHA256 = blobHash
			entry.Size = int64(len(item.Data))
			created, err := s.putImmutable(s.blobsDir(), blobHash, item.Data)
			if err != nil {
				return "", fmt.Errorf("put blob %s: %w", blobHash[:12], err)
			}
			if created {
				wroteBlob = true
			}
		}
		entries[i] = entry
	}
	if wroteBlob {
		if err := syncDir(s.blobsDir()); err != nil {
			return "", err
		}
	}

	manifest := Manifest{Version: 1, Entries: entries}
	raw, err := json.Marshal(manifest)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	snapHash := hex.EncodeToString(sum[:])
	created, err := s.putImmutable(s.manifestsDir(), snapHash+".json", raw)
	if err != nil {
		return "", fmt.Errorf("put manifest %s: %w", snapHash[:12], err)
	}
	if created {
		if err := syncDir(s.manifestsDir()); err != nil {
			return "", err
		}
	}
	return snapHash, nil
}

// RestoreToNewDir materializes snapshotHash into a brand-new directory targetDir.
// Creating a fresh (task_id, epoch) directory eliminates in-place rename windows
// and isolates takeover workers from zombie workers still holding old directories.
func (s *Store) RestoreToNewDir(ctx context.Context, snapshotHash, targetDir string) error {
	if !sha256Re.MatchString(snapshotHash) {
		return fmt.Errorf("invalid snapshot hash %q", snapshotHash)
	}
	manifest, err := s.loadManifest(snapshotHash)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(targetDir), 0o755); err != nil {
		return err
	}
	if err := os.Mkdir(targetDir, 0o755); err != nil {
		return fmt.Errorf("create fresh epoch workspace %s: %w", targetDir, err)
	}

	for _, entry := range manifest.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Path == "." {
			continue
		}
		dst := filepath.Join(targetDir, filepath.FromSlash(entry.Path))
		if entry.Directory {
			if err := os.MkdirAll(dst, 0o755); err != nil {
				return err
			}
			continue
		}
		data, err := s.readBlob(entry.BlobSHA256, entry.Size)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return err
		}
		mode := os.FileMode(entry.Mode)
		if mode == 0 {
			mode = 0o644
		}
		if err := os.WriteFile(dst, data, mode); err != nil {
			return err
		}
	}
	return nil
}

// WorkspaceSnapshotHash computes the exact snapshot hash of a local directory
// without writing anything to the object store (used for I2 verification).
func WorkspaceSnapshotHash(ctx context.Context, workspaceDir string) (string, error) {
	tree, err := stepresume.Capture(ctx, workspaceDir)
	if err != nil {
		return "", err
	}
	entries := make([]ManifestEntry, len(tree))
	for i, item := range tree {
		entry := ManifestEntry{
			Path:      item.Path,
			Mode:      item.Mode,
			Directory: item.Directory,
		}
		if !item.Directory {
			sum := sha256.Sum256(item.Data)
			entry.BlobSHA256 = hex.EncodeToString(sum[:])
			entry.Size = int64(len(item.Data))
		}
		entries[i] = entry
	}
	raw, err := json.Marshal(Manifest{Version: 1, Entries: entries})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// HasSnapshot reports whether snapshotHash and all its blobs exist and verify.
func (s *Store) HasSnapshot(snapshotHash string) bool {
	if !sha256Re.MatchString(snapshotHash) {
		return false
	}
	m, err := s.loadManifest(snapshotHash)
	if err != nil {
		return false
	}
	for _, e := range m.Entries {
		if e.Directory {
			continue
		}
		if _, err := s.readBlob(e.BlobSHA256, e.Size); err != nil {
			return false
		}
	}
	return true
}

// ListSnapshots returns a map of all valid snapshot hashes present in the store.
func (s *Store) ListSnapshots() (map[string]bool, error) {
	entries, err := os.ReadDir(s.manifestsDir())
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(entries))
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		hash := strings.TrimSuffix(name, ".json")
		if s.HasSnapshot(hash) {
			out[hash] = true
		}
	}
	return out, nil
}

// GC deletes manifests not in referencedSnapshots and blobs not referenced by
// any live manifest, plus crashed temporary files.
func (s *Store) GC(referencedSnapshots map[string]bool) (GCStats, error) {
	var stats GCStats
	liveBlobs := make(map[string]bool)

	mEntries, err := os.ReadDir(s.manifestsDir())
	if err != nil {
		return stats, err
	}
	for _, e := range mEntries {
		name := e.Name()
		p := filepath.Join(s.manifestsDir(), name)
		if strings.HasPrefix(name, ".cas-tmp-") {
			_ = os.Remove(p)
			stats.DeletedTemps++
			continue
		}
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		hash := strings.TrimSuffix(name, ".json")
		if referencedSnapshots[hash] {
			stats.LiveSnapshots++
			if m, err := s.loadManifest(hash); err == nil {
				for _, me := range m.Entries {
					if !me.Directory && me.BlobSHA256 != "" {
						liveBlobs[me.BlobSHA256] = true
					}
				}
			}
			continue
		}
		if err := os.Remove(p); err == nil {
			stats.DeletedSnapshots++
		}
	}

	bEntries, err := os.ReadDir(s.blobsDir())
	if err != nil {
		return stats, err
	}
	stats.LiveBlobs = len(liveBlobs)
	for _, e := range bEntries {
		name := e.Name()
		p := filepath.Join(s.blobsDir(), name)
		if strings.HasPrefix(name, ".cas-tmp-") {
			_ = os.Remove(p)
			stats.DeletedTemps++
			continue
		}
		if liveBlobs[name] {
			continue
		}
		if err := os.Remove(p); err == nil {
			stats.DeletedBlobs++
		}
	}
	return stats, nil
}

func (s *Store) loadManifest(snapshotHash string) (Manifest, error) {
	p := filepath.Join(s.manifestsDir(), snapshotHash+".json")
	raw, err := os.ReadFile(p)
	if err != nil {
		return Manifest{}, err
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != snapshotHash {
		return Manifest{}, fmt.Errorf("manifest %s digest mismatch", snapshotHash[:12])
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func (s *Store) readBlob(sha string, expectedSize int64) ([]byte, error) {
	if !sha256Re.MatchString(sha) {
		return nil, fmt.Errorf("invalid blob hash %q", sha)
	}
	raw, err := os.ReadFile(filepath.Join(s.blobsDir(), sha))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != expectedSize {
		return nil, fmt.Errorf("blob %s size mismatch: got %d want %d", sha[:12], len(raw), expectedSize)
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != sha {
		return nil, fmt.Errorf("blob %s digest mismatch", sha[:12])
	}
	return raw, nil
}

func (s *Store) putImmutable(dir, name string, data []byte) (created bool, err error) {
	dst := filepath.Join(dir, name)
	if info, statErr := os.Lstat(dst); statErr == nil && info.Mode().IsRegular() {
		return false, nil
	}
	f, err := os.CreateTemp(dir, ".cas-tmp-")
	if err != nil {
		return false, err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(data); err != nil {
		return false, errors.Join(err, f.Close())
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return false, err
	}
	if err := os.Link(tmp, dst); err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		return false, err
	}
	_ = os.Remove(tmp)
	return true, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
