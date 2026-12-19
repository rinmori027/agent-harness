// Package cas provides the unified content-addressed immutable object store
// used for workspace snapshots, patch blobs, and offloaded large tool outputs.
//
// Deployment scope: LocalFSStore supports single-host multi-process recovery on
// a shared local filesystem (atomic CreateTemp + fsync + os.Link + syncDir).
// Cross-host failover requires swapping BlobStore to a shared object store
// backend (e.g. S3/MinIO).
package cas

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

var sha256Re = regexp.MustCompile(`^[a-f0-9]{64}$`)

// ErrBlobNotFound is returned when a requested blob hash does not exist.
var ErrBlobNotFound = errors.New("cas blob not found")

// BlobStore is the minimal immutable content-addressed blob interface.
type BlobStore interface {
	PutBlob(ctx context.Context, data []byte) (string, error)
	GetBlob(ctx context.Context, sha string) ([]byte, error)
	HasBlob(ctx context.Context, sha string) (bool, error)
}

// ManifestEntry records one regular file or directory in a workspace snapshot.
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

// GCStats reports reclaimed unreferenced manifests, blobs, and crashed temps.
type GCStats struct {
	LiveSnapshots    int
	LiveBlobs        int
	DeletedSnapshots int
	DeletedBlobs     int
	DeletedTemps     int
}

// CacheStats exposes mtime/size stat-cache efficiency for workspace capture.
type CacheStats struct {
	Hits   int64
	Misses int64
}

type statCacheEntry struct {
	size            int64
	modTimeUnixNano int64
	sha256          string
}

// LocalFSStore implements BlobStore and workspace snapshotting on a shared local
// filesystem safe for concurrent multi-process writers.
type LocalFSStore struct {
	root string

	mu        sync.RWMutex
	statCache map[string]statCacheEntry

	cacheHits   atomic.Int64
	cacheMisses atomic.Int64
}

var _ BlobStore = (*LocalFSStore)(nil)

// NewLocalFSStore initializes blobs/ and manifests/ under root.
func NewLocalFSStore(root string) (*LocalFSStore, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("cas root is required")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	s := &LocalFSStore{
		root:      abs,
		statCache: make(map[string]statCacheEntry),
	}
	for _, dir := range []string{s.blobsDir(), s.manifestsDir()} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *LocalFSStore) Root() string         { return s.root }
func (s *LocalFSStore) blobsDir() string     { return filepath.Join(s.root, "blobs") }
func (s *LocalFSStore) manifestsDir() string { return filepath.Join(s.root, "manifests") }

// StatCacheStats returns the cumulative mtime/size stat-cache hit/miss counts.
func (s *LocalFSStore) StatCacheStats() CacheStats {
	return CacheStats{
		Hits:   s.cacheHits.Load(),
		Misses: s.cacheMisses.Load(),
	}
}

// EpochWorkspaceDir returns the isolated workspace path keyed by (nodeID, epoch).
func EpochWorkspaceDir(workRoot, nodeID string, epoch int64) string {
	safe := strings.ReplaceAll(nodeID, "/", "_")
	return filepath.Join(workRoot, safe, fmt.Sprintf("epoch-%d", epoch))
}

// PutBlob persists raw bytes content-addressed by SHA-256 and syncs the blob
// directory when a new object is created.
func (s *LocalFSStore) PutBlob(ctx context.Context, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	hash := hex.EncodeToString(sum[:])
	created, err := s.putImmutable(s.blobsDir(), hash, data)
	if err != nil {
		return "", fmt.Errorf("put blob %s: %w", hash[:12], err)
	}
	if created {
		if err := syncDir(s.blobsDir()); err != nil {
			return "", err
		}
	}
	return hash, nil
}

// GetBlob reads and integrity-checks the blob identified by sha.
func (s *LocalFSStore) GetBlob(ctx context.Context, sha string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !sha256Re.MatchString(sha) {
		return nil, fmt.Errorf("invalid blob hash %q", sha)
	}
	raw, err := os.ReadFile(filepath.Join(s.blobsDir(), sha))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrBlobNotFound, sha)
		}
		return nil, err
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != sha {
		return nil, fmt.Errorf("blob %s digest mismatch", sha[:12])
	}
	return raw, nil
}

// HasBlob reports whether sha exists as a regular file in the blob store.
func (s *LocalFSStore) HasBlob(ctx context.Context, sha string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !sha256Re.MatchString(sha) {
		return false, nil
	}
	info, err := os.Lstat(filepath.Join(s.blobsDir(), sha))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return info.Mode().IsRegular(), nil
}

// PutWorkspace captures workspaceDir (skipping .git), deduplicating unchanged
// files via the (path, size, mtime) stat cache, persisting unseen blobs and the
// canonical manifest, and returning the snapshot hash.
func (s *LocalFSStore) PutWorkspace(ctx context.Context, workspaceDir string) (string, error) {
	resolved, err := resolveRealDir(workspaceDir)
	if err != nil {
		return "", err
	}

	var entries []ManifestEntry
	wroteBlob := false

	err = filepath.WalkDir(resolved, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			entries = append(entries, ManifestEntry{
				Path:      filepath.ToSlash(rel),
				Mode:      0o755,
				Directory: true,
			})
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("non-regular file in workspace: %s", rel)
		}

		size := info.Size()
		mtime := info.ModTime().UnixNano()
		blobHash, hit := s.lookupStatCache(p, size, mtime)
		if hit {
			exists, _ := s.HasBlob(ctx, blobHash)
			if !exists {
				hit = false
			}
		}
		if hit {
			s.cacheHits.Add(1)
		} else {
			s.cacheMisses.Add(1)
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			blobHash = hex.EncodeToString(sum[:])
			created, err := s.putImmutable(s.blobsDir(), blobHash, data)
			if err != nil {
				return fmt.Errorf("put blob %s: %w", blobHash[:12], err)
			}
			if created {
				wroteBlob = true
			}
			s.updateStatCache(p, statCacheEntry{
				size:            int64(len(data)),
				modTimeUnixNano: mtime,
				sha256:          blobHash,
			})
		}

		entries = append(entries, ManifestEntry{
			Path:       filepath.ToSlash(rel),
			Mode:       uint32(info.Mode().Perm()),
			BlobSHA256: blobHash,
			Size:       size,
		})
		return nil
	})
	if err != nil {
		return "", err
	}

	if wroteBlob {
		if err := syncDir(s.blobsDir()); err != nil {
			return "", err
		}
	}

	slices.SortFunc(entries, func(a, b ManifestEntry) int {
		return strings.Compare(a.Path, b.Path)
	})
	raw, err := json.Marshal(Manifest{Version: 1, Entries: entries})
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

// RestoreToNewDir materializes snapshotHash into a brand-new targetDir.
func (s *LocalFSStore) RestoreToNewDir(ctx context.Context, snapshotHash, targetDir string) error {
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
		return fmt.Errorf("create fresh snapshot dir %s: %w", targetDir, err)
	}

	for _, entry := range manifest.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Path == "." || entry.Path == "" {
			continue
		}
		dst := filepath.Join(targetDir, filepath.FromSlash(entry.Path))
		if entry.Directory {
			if err := os.MkdirAll(dst, 0o755); err != nil {
				return err
			}
			continue
		}
		data, err := s.GetBlob(ctx, entry.BlobSHA256)
		if err != nil {
			return err
		}
		if int64(len(data)) != entry.Size {
			return fmt.Errorf("blob %s size mismatch: got %d want %d", entry.BlobSHA256[:12], len(data), entry.Size)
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

// WorkspaceSnapshotHash computes the exact canonical snapshot hash of
// workspaceDir without writing to disk.
func WorkspaceSnapshotHash(ctx context.Context, workspaceDir string) (string, error) {
	resolved, err := resolveRealDir(workspaceDir)
	if err != nil {
		return "", err
	}
	var entries []ManifestEntry
	err = filepath.WalkDir(resolved, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(resolved, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			entries = append(entries, ManifestEntry{
				Path:      filepath.ToSlash(rel),
				Mode:      0o755,
				Directory: true,
			})
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("non-regular file in workspace: %s", rel)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		entries = append(entries, ManifestEntry{
			Path:       filepath.ToSlash(rel),
			Mode:       uint32(info.Mode().Perm()),
			BlobSHA256: hex.EncodeToString(sum[:]),
			Size:       int64(len(data)),
		})
		return nil
	})
	if err != nil {
		return "", err
	}
	slices.SortFunc(entries, func(a, b ManifestEntry) int {
		return strings.Compare(a.Path, b.Path)
	})
	raw, err := json.Marshal(Manifest{Version: 1, Entries: entries})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// HasSnapshot reports whether snapshotHash and all its blobs exist and verify.
func (s *LocalFSStore) HasSnapshot(ctx context.Context, snapshotHash string) bool {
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
		data, err := s.GetBlob(ctx, e.BlobSHA256)
		if err != nil || int64(len(data)) != e.Size {
			return false
		}
	}
	return true
}

// GC deletes manifests not in referencedSnapshots and blobs not referenced by
// either any live manifest OR referencedStandaloneBlobs (e.g. offloaded tool
// outputs), plus crashed temporary files.
func (s *LocalFSStore) GC(referencedSnapshots, referencedStandaloneBlobs map[string]bool) (GCStats, error) {
	var stats GCStats
	liveBlobs := make(map[string]bool, len(referencedStandaloneBlobs))
	for h, ok := range referencedStandaloneBlobs {
		if ok {
			liveBlobs[h] = true
		}
	}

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

func (s *LocalFSStore) lookupStatCache(absPath string, size, mtime int64) (string, bool) {
	s.mu.RLock()
	e, ok := s.statCache[absPath]
	s.mu.RUnlock()
	if !ok || e.size != size || e.modTimeUnixNano != mtime {
		return "", false
	}
	return e.sha256, true
}

func (s *LocalFSStore) updateStatCache(absPath string, entry statCacheEntry) {
	s.mu.Lock()
	s.statCache[absPath] = entry
	s.mu.Unlock()
}

func (s *LocalFSStore) loadManifest(snapshotHash string) (Manifest, error) {
	raw, err := os.ReadFile(filepath.Join(s.manifestsDir(), snapshotHash+".json"))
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

func (s *LocalFSStore) putImmutable(dir, name string, data []byte) (created bool, err error) {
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

func resolveRealDir(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%q is not a directory", resolved)
	}
	return resolved, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
