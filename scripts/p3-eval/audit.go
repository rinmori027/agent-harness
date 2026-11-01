package main

import (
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
	"reflect"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/stepresume"
	"github.com/secacy/agent-harness/internal/writer"
)

// These are read-only views of the frozen step-session v1 wire schema. No
// Start/Resume/Recover/Activate or model/tool execution is used by this audit.
type auditIdentity struct {
	Version          int                          `json:"version"`
	Directory        string                       `json:"directory"`
	Workspace        string                       `json:"workspace"`
	BindingSHA256    string                       `json:"binding_sha256"`
	ResourceScope    string                       `json:"resource_scope"`
	Effects          map[string]stepresume.Effect `json:"effects"`
	ModelName        string                       `json:"model_name"`
	Tools            []agent.ToolSpec             `json:"tools"`
	Limits           agent.Limits                 `json:"limits"`
	CompletionPolicy agent.CompletionPolicy       `json:"completion_policy"`
	Profile          budget.Profile               `json:"profile"`
	BudgetLimits     budget.Limits                `json:"budget_limits"`
	Deadline         time.Time                    `json:"deadline"`
}

type auditCheckpoint struct {
	Version        int                `json:"version"`
	Sequence       int                `json:"sequence"`
	Generation     int                `json:"generation"`
	Previous       string             `json:"previous"`
	IdentitySHA256 string             `json:"identity_sha256"`
	Continuation   agent.Continuation `json:"continuation"`
	Workspace      stepresume.Tree    `json:"workspace"`
	Budget         budget.Snapshot    `json:"budget"`
}

type auditReceipt struct {
	Version          int             `json:"version"`
	Generation       int             `json:"generation"`
	IdentitySHA256   string          `json:"identity_sha256"`
	CheckpointSHA256 string          `json:"checkpoint_sha256"`
	Result           agent.Result    `json:"result"`
	Error            string          `json:"error,omitempty"`
	Budget           budget.Snapshot `json:"budget"`
}

func auditDigest(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func readCanonical(path string, v any) error {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 256<<20 {
		return errors.Join(errors.New("unsafe or oversized audit record"), err)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(f, (256<<20)+1))
	err = errors.Join(err, f.Close())
	if err != nil || len(data) > 256<<20 {
		return errors.Join(errors.New("cannot read bounded audit record"), err)
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if err := d.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("trailing audit JSON")
	}
	canonical, err := json.MarshalIndent(v, "", "  ")
	if err != nil || !bytes.Equal(data, append(canonical, '\n')) {
		return errors.Join(errors.New("noncanonical audit JSON"), err)
	}
	return nil
}

func auditBudgetExtension(old, current budget.Snapshot, id auditIdentity) error {
	if budget.ValidateSnapshot(old) != nil || budget.ValidateSnapshot(current) != nil || current.Revision < old.Revision || !reflect.DeepEqual(current.Profile, id.Profile) || current.Limits != id.BudgetLimits || current.CampaignID != "step-"+auditDigest(id)[:32] || current.CampaignID != old.CampaignID || len(current.Targets) != 1 || current.Targets["task"].Limits != id.BudgetLimits || len(current.Calls) < len(old.Calls) {
		return errors.New("budget does not extend the checkpoint")
	}
	for i, before := range old.Calls {
		after := current.Calls[i]
		if before.State == budget.StateReserved {
			if before.ID != after.ID || before.TargetID != after.TargetID || before.RunID != after.RunID || before.InputSHA256 != after.InputSHA256 || before.ReservedTokens != after.ReservedTokens || !before.CreatedAt.Equal(after.CreatedAt) {
				return errors.New("reserved call identity changed")
			}
		} else if !reflect.DeepEqual(before, after) {
			return errors.New("settled call changed after checkpoint")
		}
	}
	return nil
}

func auditSession(ctx context.Context, root string, out io.Writer) error {
	root, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	outer, err := writer.Open(root)
	if err != nil {
		return err
	}
	defer outer.Close()
	directory := filepath.Join(root, "session")
	inner, err := writer.Open(directory)
	if err != nil {
		return err
	}
	defer inner.Close()
	var id auditIdentity
	if err := readCanonical(filepath.Join(directory, "session.json"), &id); err != nil {
		return err
	}
	if id.Version != 1 || id.Directory != directory {
		return errors.New("session identity/path mismatch")
	}
	// The host is a different concrete schema. Compact its original canonical
	// JSON without reordering fields, matching stepDigest(host) exactly.
	host, err := os.ReadFile(filepath.Join(root, "host.json"))
	if err != nil {
		return err
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, host); err != nil {
		return err
	}
	hash := sha256.Sum256(compact.Bytes())
	if id.BindingSHA256 != hex.EncodeToString(hash[:]) || id.ResourceScope != "step-host-"+id.BindingSHA256 {
		return errors.New("session is not bound to the original step host")
	}
	entries, err := os.ReadDir(filepath.Join(directory, "generations"))
	if err != nil || len(entries) != 1 || entries[0].Name() != "000001" || !entries[0].IsDir() {
		return errors.New("formal session must have exactly the original generation")
	}
	var ledger budget.Snapshot
	if err := readCanonical(filepath.Join(directory, "generations/000001/budget/budget.json"), &ledger); err != nil {
		return err
	}
	var head struct {
		Version  int    `json:"version"`
		Sequence int    `json:"sequence"`
		SHA256   string `json:"sha256"`
	}
	if err := readCanonical(filepath.Join(directory, "head.json"), &head); err != nil {
		return err
	}
	if head.Version != 1 || head.Sequence < 1 {
		return errors.New("invalid step head")
	}
	var latest auditCheckpoint
	sha := head.SHA256
	for sequence := head.Sequence; sequence >= 1; sequence-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		decoded, err := hex.DecodeString(sha)
		if err != nil || len(decoded) != 32 {
			return errors.New("invalid checkpoint digest")
		}
		var checkpoint auditCheckpoint
		if err := readCanonical(filepath.Join(directory, "checkpoints", sha+".json"), &checkpoint); err != nil {
			return err
		}
		if checkpoint.Version != 1 || checkpoint.Sequence != sequence || checkpoint.Generation != 1 || auditDigest(checkpoint) != sha || checkpoint.IdentitySHA256 != auditDigest(id) || agent.ValidateContinuation(checkpoint.Continuation) != nil || checkpoint.Workspace.Validate() != nil || auditBudgetExtension(checkpoint.Budget, ledger, id) != nil {
			return fmt.Errorf("invalid checkpoint chain at sequence %d", sequence)
		}
		continuation := checkpoint.Continuation
		if continuation.ModelName != id.ModelName || continuation.Limits != id.Limits || continuation.CompletionPolicy != id.CompletionPolicy || auditDigest(continuation.Tools) != auditDigest(id.Tools) {
			return errors.New("checkpoint configuration differs from session identity")
		}
		if sequence == head.Sequence {
			latest = checkpoint
		}
		sha = checkpoint.Previous
	}
	if sha != "" {
		return errors.New("checkpoint chain has an unexpected predecessor")
	}
	var receipt auditReceipt
	if err := readCanonical(filepath.Join(directory, "generations/000001/result.json"), &receipt); err != nil {
		return err
	}
	if receipt.Version != 1 || receipt.Generation != 1 || receipt.IdentitySHA256 != auditDigest(id) || receipt.CheckpointSHA256 != head.SHA256 || !reflect.DeepEqual(receipt.Budget, ledger) || ledger.SchemaVersion != 1 || auditBudgetExtension(latest.Budget, ledger, id) != nil {
		return errors.New("terminal receipt/budget/checkpoint binding differs")
	}
	current, err := stepresume.Capture(ctx, id.Workspace)
	if err != nil {
		return err
	}
	matches := current.Digest() == latest.Workspace.Digest()
	if receipt.Error == "" && (latest.Continuation.Phase != agent.PhaseDone || auditDigest(latest.Continuation.Result) != auditDigest(receipt.Result) || !matches) {
		return errors.New("clean terminal receipt does not match its checkpoint/workspace")
	}
	return json.NewEncoder(out).Encode(map[string]any{"valid": true, "workspace": id.Workspace, "workspace_sha256": current.Digest(), "workspace_matches_checkpoint": matches,
		"checkpoint_sha256": head.SHA256, "checkpoints_verified": head.Sequence, "identity_sha256": auditDigest(id), "initial": latest.Continuation.Initial,
		"receipt": receipt, "budget": ledger, "checked_at": time.Now().UTC()})
}

func auditCheck(ctx context.Context, root string, out io.Writer) error {
	root, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	lease, err := writer.Open(root)
	if err != nil {
		return err
	}
	defer lease.Close()
	var report checkReport
	var request checkConfig
	if err := readCanonical(filepath.Join(root, "report.json"), &report); err != nil {
		return err
	}
	if err := readCanonical(filepath.Join(root, "request.json"), &request); err != nil {
		return err
	}
	if report.Version != 1 || !reflect.DeepEqual(report.Config, request) || report.InputSHA256 != report.AfterSHA256 || report.Error != "" || !report.Resources.Stopped || report.Passed != (report.Result.ExitCode == 0) || report.Result.OOMKilled || report.Result.OutputLimit {
		return errors.New("reference report/config or execution status is inconsistent")
	}
	for name, expected := range map[string][]byte{"stdout.log": report.Result.Stdout, "stderr.log": report.Result.Stderr} {
		actual, err := os.ReadFile(filepath.Join(root, name))
		if err != nil || !bytes.Equal(expected, actual) {
			return errors.Join(errors.New("reference log differs from raw execution result"), err)
		}
	}
	tree, err := stepresume.Capture(ctx, request.Workspace)
	if err != nil || tree.Digest() != report.InputSHA256 {
		return errors.Join(errors.New("reference execution input changed"), err)
	}
	registry := report.Resources.Registry
	plan := execution.ResourceDigest(request)
	if registry.SchemaVersion != 1 || registry.PlanSHA256 != plan || registry.CampaignID != "p3-"+plan[:32] {
		return errors.New("reference resource registry is not bound to this request")
	}
	entries, err := execution.ReadResources(root, registry)
	if err != nil || len(entries) != 1 {
		return errors.Join(errors.New("expected exactly one tracked reference command"), err)
	}
	entry := entries[0]
	if entry.Dispatch == nil || entry.Created == nil || entry.Removed == nil || entry.Intent.Owner.TargetID != "reference" || entry.Intent.Owner.RunID != "check" || entry.Intent.Image != report.Backend.Image {
		return errors.New("reference command lacks completed creation/removal provenance")
	}
	expectedMounts := map[string]bool{}
	for _, source := range append([]string{request.Workspace}, request.ReadOnlyDirs...) {
		resolved, err := filepath.EvalSymlinks(source)
		if err != nil {
			return err
		}
		expectedMounts[resolved] = true
	}
	if len(entry.Intent.Mounts) != len(expectedMounts) {
		return errors.New("reference mounts differ from configured input roots")
	}
	for _, mount := range entry.Intent.Mounts {
		if !expectedMounts[mount.Source] || !mount.ReadOnly || mount.Destination != "/workspace/"+filepath.Base(mount.Source) {
			return errors.New("reference mount identity differs")
		}
		delete(expectedMounts, mount.Source)
	}
	backend, err := execution.NewDocker(ctx, execution.DockerConfig{Image: report.Backend.Image, CPUs: report.Backend.CPUs, MemoryBytes: report.Backend.MemoryBytes, Pids: report.Backend.Pids})
	if err != nil {
		return err
	}
	if backend.Info() != report.Backend {
		return errors.New("reference backend identity changed")
	}
	resources, err := backend.ReconcileResources(ctx, root, registry, false)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(map[string]any{"valid": true, "resources": resources, "input_tree_sha256": tree.Digest(), "checked_at": time.Now().UTC()})
}
