package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/secacy/agent-harness/internal/stepresume"
)

// compactLegacyStore is identical to FileCheckpointStore except it uses compact
// json.Marshal instead of json.MarshalIndent, isolating the pure serialization
// gain of removing indentation while keeping 4 fsyncs/commit and full workspace
// embedding.
type compactLegacyStore struct {
	dir string
}

func (s *compactLegacyStore) Init() error {
	if err := os.Mkdir(filepath.Join(s.dir, "checkpoints"), 0o700); err != nil {
		return err
	}
	return benchSyncDir(s.dir)
}

func (s *compactLegacyStore) Commit(_ context.Context, cp stepresume.Checkpoint, _ func(string)) (stepresume.Head, error) {
	sha := cp.Digest()
	if err := publishCompact(filepath.Join(s.dir, "checkpoints", sha+".json"), cp, false); err != nil {
		return stepresume.Head{}, err
	}
	h := stepresume.Head{Version: 1, Sequence: cp.Sequence, SHA256: sha}
	if err := publishCompact(filepath.Join(s.dir, "head.json"), h, true); err != nil {
		return stepresume.Head{}, err
	}
	return h, nil
}

func (s *compactLegacyStore) LoadHead(_ context.Context) (stepresume.Head, error) {
	b, err := os.ReadFile(filepath.Join(s.dir, "head.json"))
	if err != nil {
		return stepresume.Head{}, err
	}
	var h stepresume.Head
	if err := json.Unmarshal(b, &h); err != nil {
		return stepresume.Head{}, err
	}
	return h, nil
}

func (s *compactLegacyStore) LoadCheckpoint(_ context.Context, sha string) (stepresume.Checkpoint, error) {
	b, err := os.ReadFile(filepath.Join(s.dir, "checkpoints", sha+".json"))
	if err != nil {
		return stepresume.Checkpoint{}, err
	}
	var cp stepresume.Checkpoint
	if err := json.Unmarshal(b, &cp); err != nil {
		return stepresume.Checkpoint{}, err
	}
	return cp, nil
}

func publishCompact(path string, v any, replace bool) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	f, err := os.CreateTemp(filepath.Dir(path), ".step-pending-")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err := f.Chmod(0o600); err != nil {
		return errors.Join(err, f.Close())
	}
	if _, err := f.Write(b); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if replace {
		if err := os.Rename(name, path); err != nil {
			return err
		}
	} else {
		if err := os.Link(name, path); err != nil {
			return err
		}
		if err := os.Remove(name); err != nil {
			return err
		}
	}
	return benchSyncDir(filepath.Dir(path))
}
