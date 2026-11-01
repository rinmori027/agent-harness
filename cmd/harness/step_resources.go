package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/stepresume"
	"github.com/secacy/agent-harness/internal/writer"
)

const stepResourceRun = "targets/session/runs/session-tools"

func stepOwner(h stepHost) execution.ResourceOwner {
	return execution.ResourceOwner{Root: h.Request.RootDirectory, Registry: *h.Resources, TargetID: "session", RunID: "session-tools", RunDirectory: stepResourceRun}
}

func stepValidateResources(h stepHost, entries []execution.ResourceEntry) error {
	if h.Resources == nil {
		return errors.New("step session has no Docker resource registry")
	}
	expected := map[string]bool{h.Request.Workspace: true}
	for _, root := range h.Request.ReadOnlyRoots {
		expected[root] = true
	}
	for _, entry := range entries {
		if err := execution.ValidateResourceEntry(entry, *h.Resources); err != nil {
			return err
		}
		i, owner := entry.Intent, entry.Intent.Owner
		if owner.Registry != *h.Resources || owner.TargetID != "session" || owner.RunID != "session-tools" || owner.RunDirectory != stepResourceRun || i.Image != h.Backend.Image {
			return errors.New("resource owner or image differs from the step host")
		}
		if len(i.Mounts) != len(expected) {
			return errors.New("step resource mount count differs")
		}
		seen := map[string]bool{}
		for _, mount := range i.Mounts {
			if !expected[mount.Source] || seen[mount.Source] || !mount.ReadOnly || mount.Destination != "/workspace/"+filepath.Base(mount.Source) {
				return errors.New("step resource mounts differ from the configured read-only roots")
			}
			seen[mount.Source] = true
		}
	}
	return nil
}

func stepResources(h stepHost, docker *execution.Docker, lease *writer.Lease, cleanup bool, scope string) stepresumeResourceCheck {
	return func(ctx context.Context) (stepresume.ResourceEvidence, error) {
		evidence := stepresume.ResourceEvidence{Scope: scope}
		if err := lease.Verify(); err != nil {
			return evidence, err
		}
		if docker == nil {
			if _, err := os.Lstat(filepath.Join(h.Request.RootDirectory, "resources")); !errors.Is(err, os.ErrNotExist) {
				return evidence, errors.Join(errors.New("file-only session has unexpected execution resource records"), err)
			}
			evidence.Quiescent, evidence.CheckedAt = true, time.Now().UTC()
			return evidence, nil
		}
		entries, err := execution.ReadResources(h.Request.RootDirectory, *h.Resources)
		if err != nil {
			return evidence, err
		}
		if err := stepValidateResources(h, entries); err != nil {
			return evidence, err
		}
		report, err := docker.ReconcileResources(ctx, h.Request.RootDirectory, *h.Resources, false)
		if saveErr := stepSaveResourceCheck(h.Request.RootDirectory, "read_only", report, err); saveErr != nil {
			return evidence, errors.Join(err, saveErr)
		}
		if err != nil && cleanup {
			// Static ownership of the complete inventory was checked above under
			// root + session locks. Reconcile authenticates the exact live ID,
			// image, labels and mounts before any removal.
			cleaned, cleanErr := docker.ReconcileResources(ctx, h.Request.RootDirectory, *h.Resources, true)
			if saveErr := stepSaveResourceCheck(h.Request.RootDirectory, "cleanup", cleaned, cleanErr); saveErr != nil {
				return evidence, errors.Join(cleanErr, saveErr)
			}
			if cleanErr != nil {
				return evidence, cleanErr
			}
			report, err = docker.ReconcileResources(ctx, h.Request.RootDirectory, *h.Resources, false)
			if saveErr := stepSaveResourceCheck(h.Request.RootDirectory, "after_cleanup", report, err); saveErr != nil {
				return evidence, errors.Join(err, saveErr)
			}
		}
		if err != nil || !report.Stopped {
			return evidence, errors.Join(execution.ErrResourcesUnknown, err)
		}
		evidence.Quiescent, evidence.CheckedAt = true, time.Now().UTC()
		return evidence, nil
	}
}

// Named locally to keep the resource callback signature visible at the CLI
// boundary without introducing another runtime abstraction.
type stepresumeResourceCheck = func(context.Context) (stepresume.ResourceEvidence, error)

func stepSaveResourceCheck(root, action string, report execution.ResourceReport, observed error) error {
	dir, err := os.MkdirTemp(filepath.Join(root, "resource-checks"), "check-")
	if err != nil {
		return err
	}
	if err := syncBatchDirectory(filepath.Dir(dir)); err != nil {
		return err
	}
	message := ""
	if observed != nil {
		message = observed.Error()
	}
	return stepWriteJSON(filepath.Join(dir, "report.json"), struct {
		Action string                   `json:"action"`
		At     time.Time                `json:"at"`
		Report execution.ResourceReport `json:"report"`
		Error  string                   `json:"error,omitempty"`
	}{action, time.Now().UTC(), report, message})
}
