package stepresume

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
)

const (
	journalFileName = "commits.log"
	objectsDirName  = "objects"
	maxJournalLine  = 64 << 20 // 64 MiB safety cap per NDJSON frame.
)

// ManifestEntry records a workspace entry by content hash instead of embedding
// raw file bytes in every checkpoint frame.
type ManifestEntry struct {
	Path       string `json:"path"`
	Mode       uint32 `json:"mode"`
	BlobSHA256 string `json:"blob_sha256,omitempty"`
	Size       int64  `json:"size,omitempty"`
	Directory  bool   `json:"directory,omitempty"`
}

// JournalFrame is one NDJSON line in commits.log.
type JournalFrame struct {
	Version        int                `json:"version"`
	Sequence       int                `json:"sequence"`
	Generation     int                `json:"generation"`
	Previous       string             `json:"previous"`
	IdentitySHA256 string             `json:"identity_sha256"`
	Continuation   agent.Continuation `json:"continuation"`
	Manifest       []ManifestEntry    `json:"manifest"`
	Budget         budget.Snapshot    `json:"budget"`
	TraceEvents    []json.RawMessage  `json:"trace_events,omitempty"`
	FrameSHA256    string             `json:"frame_sha256"`
}

// CommitStats reports actual persistence work performed by a single Commit.
type CommitStats struct {
	NewBlobs   int   `json:"new_blobs"`
	FsyncCount int   `json:"fsync_count"`
	FrameBytes int64 `json:"frame_bytes"`
	BlobBytes  int64 `json:"blob_bytes"`
}

// GCStats reports mark-and-sweep garbage collection results on objects/.
type GCStats struct {
	LiveBlobs     int   `json:"live_blobs"`
	DeletedBlobs  int   `json:"deleted_blobs"`
	DeletedTemps  int   `json:"deleted_temps"`
	ReclaimedBytes int64 `json:"reclaimed_bytes"`
}

// ChainVerifier is an optional interface implemented by stores that can verify
// the full hash-linked checkpoint chain without hydrating historical workspace
// payloads, hydrating only the latest head checkpoint.
type ChainVerifier interface {
	VerifyChain(ctx context.Context) (Head, Checkpoint, int, error)
}

// JournalCASStore persists checkpoints into a single append-only NDJSON journal
// (commits.log) backed by independent content-addressed raw blob files under
// objects/<sha256>.
//
// Crash consistency invariant:
//   1. Any new blobs referenced by a frame are written, fsynced, linked into
//      objects/, and objects/ is dir-synced BEFORE the frame is appended to
//      commits.log.
//   2. commits.log is appended with one compact NDJSON line ending in '\n' and
//      fsynced once.
//   3. On recovery, a torn last line (missing newline, invalid JSON, or
//      frame_sha256 mismatch) is ignored and truncated on the next commit; any
//      corruption in a non-final line or missing blob referenced by head fails
//      with ErrUnsafeResume.
type JournalCASStore struct {
	mu           sync.Mutex
	dir          string
	logFile      *os.File
	knownBlobs   map[string]struct{}
	lastStats    CommitStats
	pendingTrace []json.RawMessage
}

func NewJournalCASStore(dir string) *JournalCASStore {
	return &JournalCASStore{
		dir:        dir,
		knownBlobs: make(map[string]struct{}),
	}
}

func (s *JournalCASStore) objectsDir() string { return filepath.Join(s.dir, objectsDirName) }
func (s *JournalCASStore) logPath() string    { return filepath.Join(s.dir, journalFileName) }

// Init creates objects/ and commits.log durably.
func (s *JournalCASStore) Init() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := mkdir(s.objectsDir()); err != nil {
		return err
	}
	f, err := os.OpenFile(s.logPath(), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := syncDir(s.dir); err != nil {
		_ = f.Close()
		return err
	}
	s.logFile = f
	return nil
}

// Close closes the underlying commits.log descriptor if open.
func (s *JournalCASStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.logFile == nil {
		return nil
	}
	err := s.logFile.Close()
	s.logFile = nil
	return err
}

// BufferTrace queues a non-critical trace event to be persisted atomically with
// the next commit frame (avoiding per-event fsync).
func (s *JournalCASStore) BufferTrace(event json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := append(json.RawMessage(nil), event...)
	s.pendingTrace = append(s.pendingTrace, cp)
}

// LastCommitStats returns exact fsync and byte counts from the most recent Commit.
func (s *JournalCASStore) LastCommitStats() CommitStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastStats
}

func (s *JournalCASStore) ensureLogOpenForAppend() error {
	if s.logFile != nil {
		return nil
	}
	// Scan existing log first to detect & heal any torn tail before appending.
	_, validEnd, torn, err := s.scanFramesLocked()
	if err != nil {
		return err
	}
	f, err := os.OpenFile(s.logPath(), os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if torn {
		if err := f.Truncate(validEnd); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
	}
	if _, err := f.Seek(validEnd, io.SeekStart); err != nil {
		_ = f.Close()
		return err
	}
	s.logFile = f
	return nil
}

// Commit writes any unseen workspace blobs as independent files, then appends
// one compact NDJSON frame to commits.log and fsyncs it.
//
// Fsync count:
//   - 0 new blobs: 1 fsync (commits.log)
//   - k > 0 new blobs: k + 2 fsyncs (k blob files + 1 objects/ dir + 1 commits.log)
func (s *JournalCASStore) Commit(ctx context.Context, cp Checkpoint, observe func(eventKind string)) (Head, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureLogOpenForAppend(); err != nil {
		return Head{}, err
	}

	var stats CommitStats
	manifest := make([]ManifestEntry, len(cp.Workspace))
	for i, item := range cp.Workspace {
		entry := ManifestEntry{
			Path:      item.Path,
			Mode:      item.Mode,
			Directory: item.Directory,
		}
		if !item.Directory {
			sum := sha256.Sum256(item.Data)
			blobSHA := hex.EncodeToString(sum[:])
			entry.BlobSHA256 = blobSHA
			entry.Size = int64(len(item.Data))
			if err := s.ensureBlobLocked(blobSHA, item.Data, &stats, observe); err != nil {
				return Head{}, err
			}
		}
		manifest[i] = entry
	}
	if stats.NewBlobs > 0 {
		if err := syncDir(s.objectsDir()); err != nil {
			return Head{}, err
		}
		stats.FsyncCount++
		if observe != nil {
			observe("blob_published")
		}
	}

	var traces []json.RawMessage
	if len(s.pendingTrace) > 0 {
		traces = s.pendingTrace
		s.pendingTrace = nil
	}

	frame := JournalFrame{
		Version:        1,
		Sequence:       cp.Sequence,
		Generation:     cp.Generation,
		Previous:       cp.Previous,
		IdentitySHA256: cp.IdentitySHA256,
		Continuation:   cp.Continuation,
		Manifest:       manifest,
		Budget:         cp.Budget,
		TraceEvents:    traces,
	}
	frameSHA, err := computeFrameSHA(frame)
	if err != nil {
		return Head{}, err
	}
	frame.FrameSHA256 = frameSHA

	line, err := json.Marshal(frame)
	if err != nil {
		return Head{}, err
	}
	line = append(line, '\n')
	if len(line) > maxJournalLine {
		return Head{}, fmt.Errorf("journal frame exceeds %d bytes", maxJournalLine)
	}

	if observe != nil {
		cut := len(line) / 2
		if _, err := s.logFile.Write(line[:cut]); err != nil {
			return Head{}, err
		}
		observe("frame_partial")
		if _, err := s.logFile.Write(line[cut:]); err != nil {
			return Head{}, err
		}
		observe("frame_written")
	} else {
		if _, err := s.logFile.Write(line); err != nil {
			return Head{}, err
		}
	}
	if err := s.logFile.Sync(); err != nil {
		return Head{}, err
	}
	stats.FsyncCount++
	stats.FrameBytes = int64(len(line))
	if observe != nil {
		observe("frame_durable")
	}

	s.lastStats = stats
	return Head{Version: 1, Sequence: cp.Sequence, SHA256: frameSHA}, nil
}

func (s *JournalCASStore) ensureBlobLocked(sha string, data []byte, stats *CommitStats, observe func(string)) error {
	if _, ok := s.knownBlobs[sha]; ok {
		return nil
	}
	dst := filepath.Join(s.objectsDir(), sha)
	if info, err := os.Lstat(dst); err == nil && info.Mode().IsRegular() {
		s.knownBlobs[sha] = struct{}{}
		return nil
	}
	f, err := os.CreateTemp(s.objectsDir(), ".blob-pending-")
	if err != nil {
		return err
	}
	tmpName := f.Name()
	defer os.Remove(tmpName)
	if err := f.Chmod(0600); err != nil {
		return errors.Join(err, f.Close())
	}
	if observe != nil && len(data) > 1 {
		cut := len(data) / 2
		if _, err := f.Write(data[:cut]); err != nil {
			return errors.Join(err, f.Close())
		}
		observe("blob_partial")
		if _, err := f.Write(data[cut:]); err != nil {
			return errors.Join(err, f.Close())
		}
	} else {
		if _, err := f.Write(data); err != nil {
			return errors.Join(err, f.Close())
		}
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	stats.FsyncCount++
	if observe != nil {
		observe("blob_staged")
	}
	if err := os.Link(tmpName, dst); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	_ = os.Remove(tmpName)
	stats.NewBlobs++
	stats.BlobBytes += int64(len(data))
	s.knownBlobs[sha] = struct{}{}
	return nil
}

func computeFrameSHA(f JournalFrame) (string, error) {
	f.FrameSHA256 = ""
	raw, err := json.Marshal(f)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// scanFramesLocked reads commits.log sequentially, verifying sequence
// contiguity, previous links, and frame_sha256. A torn final line is tolerated
// (torn=true, validEnd points to the byte offset right after the last valid
// newline). Any corruption in a non-final line returns ErrUnsafeResume.
func (s *JournalCASStore) scanFramesLocked() (frames []JournalFrame, validEnd int64, torn bool, err error) {
	f, err := os.Open(s.logPath())
	if err != nil {
		return nil, 0, false, err
	}
	defer f.Close()

	reader := bufio.NewReaderSize(f, 256*1024)
	var offset int64
	var prevSHA string
	expectedSeq := 1

	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, 0, false, readErr
		}
		hasNewline := len(line) > 0 && line[len(line)-1] == '\n'
		isAtEOF := errors.Is(readErr, io.EOF)
		if !isAtEOF {
			// Peek to see if this is actually the final line.
			_, peekErr := reader.Peek(1)
			if errors.Is(peekErr, io.EOF) {
				isAtEOF = true
			}
		}

		frame, parseErr := parseAndVerifyFrame(line)
		if !hasNewline || parseErr != nil {
			if isAtEOF {
				// Torn tail on the last line: safely stop at validEnd.
				torn = true
				break
			}
			return nil, 0, false, errors.Join(ErrUnsafeResume, errors.New("corrupt mid-log journal frame"), parseErr)
		}
		if frame.Version != 1 || frame.Sequence != expectedSeq || frame.Previous != prevSHA {
			if isAtEOF && expectedSeq > 1 {
				torn = true
				break
			}
			return nil, 0, false, errors.Join(ErrUnsafeResume, errors.New("broken journal sequence or hash chain"))
		}
		frames = append(frames, frame)
		prevSHA = frame.FrameSHA256
		expectedSeq++
		offset += int64(len(line))
		validEnd = offset
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	return frames, validEnd, torn, nil
}

func parseAndVerifyFrame(line []byte) (JournalFrame, error) {
	trimmed := bytes.TrimRight(line, "\r\n")
	if len(trimmed) == 0 {
		return JournalFrame{}, errors.New("empty frame")
	}
	var f JournalFrame
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return JournalFrame{}, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return JournalFrame{}, errors.New("trailing data in journal frame")
	}
	if !sha256Pattern.MatchString(f.FrameSHA256) {
		return JournalFrame{}, errors.New("invalid frame_sha256")
	}
	want, err := computeFrameSHA(f)
	if err != nil || want != f.FrameSHA256 {
		return JournalFrame{}, errors.New("frame_sha256 mismatch")
	}
	return f, nil
}

func (s *JournalCASStore) hydrateFrameLocked(f JournalFrame) (Checkpoint, error) {
	tree := make(Tree, len(f.Manifest))
	for i, m := range f.Manifest {
		item := File{
			Path:      m.Path,
			Mode:      m.Mode,
			Directory: m.Directory,
		}
		if !m.Directory {
			if !sha256Pattern.MatchString(m.BlobSHA256) {
				return Checkpoint{}, errors.Join(ErrUnsafeResume, errors.New("invalid blob sha in manifest"))
			}
			data, err := s.readBlobLocked(m.BlobSHA256, m.Size)
			if err != nil {
				return Checkpoint{}, errors.Join(ErrUnsafeResume, err)
			}
			item.Data = data
		}
		tree[i] = item
	}
	if err := tree.Validate(); err != nil {
		return Checkpoint{}, errors.Join(ErrUnsafeResume, err)
	}
	return Checkpoint{
		Version:        f.Version,
		Sequence:       f.Sequence,
		Generation:     f.Generation,
		Previous:       f.Previous,
		IdentitySHA256: f.IdentitySHA256,
		Continuation:   f.Continuation,
		Workspace:      tree,
		Budget:         f.Budget,
	}, nil
}

func (s *JournalCASStore) readBlobLocked(sha string, expectedSize int64) ([]byte, error) {
	p := filepath.Join(s.objectsDir(), sha)
	info, err := os.Lstat(p)
	if err != nil {
		return nil, fmt.Errorf("missing blob %s: %w", sha[:12], err)
	}
	if !info.Mode().IsRegular() || info.Size() > MaxWorkspaceBytes {
		return nil, fmt.Errorf("invalid blob file %s", sha[:12])
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != expectedSize {
		return nil, fmt.Errorf("blob %s size mismatch", sha[:12])
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != sha {
		return nil, fmt.Errorf("blob %s content digest mismatch", sha[:12])
	}
	return data, nil
}

func (s *JournalCASStore) LoadHead(_ context.Context) (Head, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	frames, _, _, err := s.scanFramesLocked()
	if err != nil {
		return Head{}, err
	}
	if len(frames) == 0 {
		return Head{}, os.ErrNotExist
	}
	last := frames[len(frames)-1]
	return Head{Version: 1, Sequence: last.Sequence, SHA256: last.FrameSHA256}, nil
}

func (s *JournalCASStore) LoadCheckpoint(_ context.Context, sha string) (Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !sha256Pattern.MatchString(sha) {
		return Checkpoint{}, ErrUnsafeResume
	}
	frames, _, _, err := s.scanFramesLocked()
	if err != nil {
		return Checkpoint{}, err
	}
	for i := len(frames) - 1; i >= 0; i-- {
		if frames[i].FrameSHA256 == sha {
			return s.hydrateFrameLocked(frames[i])
		}
	}
	return Checkpoint{}, os.ErrNotExist
}

// VerifyChain validates all frames in commits.log (sequence, hash chain,
// continuation, budget) without hydrating historical workspace blobs, and
// hydrates only the head checkpoint.
func (s *JournalCASStore) VerifyChain(_ context.Context) (Head, Checkpoint, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	frames, _, _, err := s.scanFramesLocked()
	if err != nil {
		return Head{}, Checkpoint{}, 0, err
	}
	if len(frames) == 0 {
		return Head{}, Checkpoint{}, 0, errors.Join(ErrUnsafeResume, os.ErrNotExist)
	}
	for _, f := range frames {
		if err := agent.ValidateContinuation(f.Continuation); err != nil {
			return Head{}, Checkpoint{}, 0, errors.Join(ErrUnsafeResume, err)
		}
		if err := budget.ValidateSnapshot(f.Budget); err != nil {
			return Head{}, Checkpoint{}, 0, errors.Join(ErrUnsafeResume, err)
		}
	}
	last := frames[len(frames)-1]
	cp, err := s.hydrateFrameLocked(last)
	if err != nil {
		return Head{}, Checkpoint{}, 0, err
	}
	return Head{Version: 1, Sequence: last.Sequence, SHA256: last.FrameSHA256}, cp, len(frames), nil
}

// GC performs mark-and-sweep over objects/, removing unreferenced blobs and
// crashed temporary files while preserving all blobs referenced by valid frames
// in commits.log. Caller must hold exclusive session ownership.
func (s *JournalCASStore) GC(_ context.Context) (GCStats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	frames, _, _, err := s.scanFramesLocked()
	if err != nil {
		return GCStats{}, err
	}
	live := make(map[string]struct{})
	for _, f := range frames {
		for _, m := range f.Manifest {
			if !m.Directory && m.BlobSHA256 != "" {
				live[m.BlobSHA256] = struct{}{}
			}
		}
	}
	entries, err := os.ReadDir(s.objectsDir())
	if err != nil {
		return GCStats{}, err
	}
	stats := GCStats{LiveBlobs: len(live)}
	for _, e := range entries {
		name := e.Name()
		if _, ok := live[name]; ok {
			continue
		}
		p := filepath.Join(s.objectsDir(), name)
		info, statErr := e.Info()
		var sz int64
		if statErr == nil {
			sz = info.Size()
		}
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return stats, err
		}
		if strings.HasPrefix(name, ".blob-pending-") {
			stats.DeletedTemps++
		} else {
			stats.DeletedBlobs++
		}
		stats.ReclaimedBytes += sz
		delete(s.knownBlobs, name)
	}
	if stats.DeletedBlobs > 0 || stats.DeletedTemps > 0 {
		if err := syncDir(s.objectsDir()); err != nil {
			return stats, err
		}
	}
	return stats, nil
}
