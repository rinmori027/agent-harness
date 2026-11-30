package stepresume

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
)

// Checkpoint is the immutable per-step state record persisted by a CheckpointStore.
type Checkpoint struct {
	Version        int                `json:"version"`
	Sequence       int                `json:"sequence"`
	Generation     int                `json:"generation"`
	Previous       string             `json:"previous"`
	IdentitySHA256 string             `json:"identity_sha256"`
	Continuation   agent.Continuation `json:"continuation"`
	Workspace      Tree               `json:"workspace"`
	Budget         budget.Snapshot    `json:"budget"`
}

// Digest returns the canonical SHA-256 digest of the checkpoint record.
func (c Checkpoint) Digest() string { return digest(c) }

// Head points to the latest durably committed checkpoint in a session.
type Head struct {
	Version  int    `json:"version"`
	Sequence int    `json:"sequence"`
	SHA256   string `json:"sha256"`
}

// CheckpointStore persists immutable checkpoints and atomically advances the
// committed head. Implementations must guarantee crash consistency: a
// checkpoint and any referenced payloads are durable before head is updated.
type CheckpointStore interface {
	Init() error
	Commit(ctx context.Context, cp Checkpoint, observe func(eventKind string)) (Head, error)
	LoadHead(ctx context.Context) (Head, error)
	LoadCheckpoint(ctx context.Context, sha string) (Checkpoint, error)
}

// FileCheckpointStore is the baseline full-JSON-per-checkpoint store.
type FileCheckpointStore struct {
	dir string
}

func NewFileCheckpointStore(dir string) *FileCheckpointStore {
	return &FileCheckpointStore{dir: dir}
}

func (s *FileCheckpointStore) Init() error {
	return mkdir(filepath.Join(s.dir, "checkpoints"))
}

func (s *FileCheckpointStore) Commit(_ context.Context, cp Checkpoint, observe func(eventKind string)) (Head, error) {
	sha := cp.Digest()
	var cpObserve, headObserve func(string)
	if observe != nil {
		cpObserve = func(stage string) { observe("checkpoint_" + stage) }
		headObserve = func(stage string) { observe("head_" + stage) }
	}
	path := filepath.Join(s.dir, "checkpoints", sha+".json")
	if err := publish(path, cp, false, cpObserve); err != nil {
		return Head{}, err
	}
	h := Head{Version: 1, Sequence: cp.Sequence, SHA256: sha}
	if err := publish(filepath.Join(s.dir, "head.json"), h, true, headObserve); err != nil {
		return Head{}, err
	}
	return h, nil
}

func (s *FileCheckpointStore) LoadHead(_ context.Context) (Head, error) {
	var h Head
	if err := readRecord(filepath.Join(s.dir, "head.json"), &h); err != nil {
		return Head{}, err
	}
	return h, nil
}

func (s *FileCheckpointStore) LoadCheckpoint(_ context.Context, sha string) (Checkpoint, error) {
	if !sha256Pattern.MatchString(sha) {
		return Checkpoint{}, ErrUnsafeResume
	}
	var cp Checkpoint
	if err := readRecord(filepath.Join(s.dir, "checkpoints", sha+".json"), &cp); err != nil {
		return Checkpoint{}, err
	}
	return cp, nil
}

// LoadChain loads and verifies the full hash-linked checkpoint chain from head
// back to sequence 1, returning checkpoints ordered from sequence 1 to head.
func LoadChain(ctx context.Context, store CheckpointStore) (Head, []Checkpoint, error) {
	h, err := store.LoadHead(ctx)
	if err != nil {
		return Head{}, nil, errors.Join(ErrUnsafeResume, err)
	}
	if h.Version != 1 || h.Sequence < 1 || !sha256Pattern.MatchString(h.SHA256) {
		return Head{}, nil, ErrUnsafeResume
	}
	chain := make([]Checkpoint, h.Sequence)
	sha := h.SHA256
	for i := h.Sequence; i >= 1; i-- {
		cp, err := store.LoadCheckpoint(ctx, sha)
		if err != nil {
			return Head{}, nil, err
		}
		if cp.Version != 1 || cp.Sequence != i || cp.Digest() != sha {
			return Head{}, nil, ErrUnsafeResume
		}
		chain[i-1] = cp
		sha = cp.Previous
	}
	if sha != "" {
		return Head{}, nil, ErrUnsafeResume
	}
	return h, chain, nil
}
