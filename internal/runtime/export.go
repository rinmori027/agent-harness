package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/secacy/agent-harness/internal/workflow"
)

// ExportRepoEntry describes one repository's exported deliverable artifact and
// review metadata inside ExportManifest.
type ExportRepoEntry struct {
	RepoID             string   `json:"repo_id"`
	Kind               string   `json:"kind"`
	Status             string   `json:"status"`
	ArtifactCAS        string   `json:"artifact_cas,omitempty"`
	TargetVersion      string   `json:"target_version,omitempty"`
	BaselineCommit     string   `json:"baseline_commit,omitempty"`
	BaselineResolution string   `json:"baseline_resolution,omitempty"`
	MergePrerequisites []string `json:"merge_prerequisites,omitempty"`
	PatchFile          string   `json:"patch_file,omitempty"`
	SnapshotDir        string   `json:"snapshot_dir,omitempty"`
	EvidenceRef        string   `json:"evidence_ref,omitempty"`
}

// ExportManifest is the self-contained, zero-external-dependency deliverable
// produced by Coordinator.Export (`harness export`).
type ExportManifest struct {
	GeneratedAt         time.Time                       `json:"generated_at"`
	ChangeSetID         string                          `json:"changeset_id"`
	ChangeSetStatus     workflow.ChangeSetStatus        `json:"changeset_status"`
	Repos               []ExportRepoEntry               `json:"repos"`
	CompatibilityStatus string                          `json:"compatibility_status,omitempty"`
	RolloutOrder        []string                        `json:"rollout_order,omitempty"`
	SimultaneousGroups  [][]string                      `json:"simultaneous_groups,omitempty"`
	Overrides           []workflow.RollingOverrideAudit `json:"overrides,omitempty"`
	ManifestPath        string                          `json:"manifest_path,omitempty"`
	MarkdownPath        string                          `json:"markdown_path,omitempty"`
}

// Export writes each AgentManaged repository's unified patch (against baseline)
// and full deliverable tree to outDir, together with manifest.json and
// MANIFEST.md containing merge/tag prerequisites, rollout order, and evidence.
func (c *Coordinator) Export(ctx context.Context, outDir string) (ExportManifest, error) {
	if strings.TrimSpace(outDir) == "" {
		return ExportManifest{}, errors.New("export output directory is required")
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return ExportManifest{}, err
	}
	st := c.State()
	man := ExportManifest{
		GeneratedAt:     time.Now().UTC(),
		ChangeSetID:     st.ChangeSetID,
		ChangeSetStatus: st.Status,
	}
	if st.ContractMatrix != nil {
		man.CompatibilityStatus = st.ContractMatrix.CompatibilityStatus
		man.RolloutOrder = st.ContractMatrix.RolloutOrder
		man.SimultaneousGroups = st.ContractMatrix.SimultaneousGroups
		man.Overrides = st.ContractMatrix.Overrides
	}

	patchesDir := filepath.Join(outDir, "patches")
	snapsDir := filepath.Join(outDir, "snapshots")
	if err := os.MkdirAll(patchesDir, 0o755); err != nil {
		return ExportManifest{}, err
	}
	if err := os.MkdirAll(snapsDir, 0o755); err != nil {
		return ExportManifest{}, err
	}

	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if n == nil {
			continue
		}
		entry := ExportRepoEntry{
			RepoID:         id,
			Kind:           string(n.Kind),
			Status:         string(n.Status),
			ArtifactCAS:    n.ActiveArtifactID,
			BaselineCommit: n.BaselineCommit,
		}
		if st.Release != nil {
			entry.TargetVersion = st.Release.PublishedVersions[id]
			entry.BaselineResolution = st.Release.BaselineResolution[id]
		}
		if n.LastGate != nil {
			entry.EvidenceRef = n.LastGate.EvidenceRef
		}
		for _, depID := range c.dag.TransitiveCompileDeps(id) {
			ver := ""
			if st.Release != nil && st.Release.PublishedVersions[depID] != "" {
				ver = "@" + st.Release.PublishedVersions[depID]
			}
			entry.MergePrerequisites = append(entry.MergePrerequisites, depID+ver)
		}

		if n.Kind == workflow.KindAgentManaged && n.ActiveArtifactID != "" {
			snapDst := filepath.Join(snapsDir, id)
			_ = os.RemoveAll(snapDst)
			if err := c.cas.RestoreToNewDir(ctx, n.ActiveArtifactID, snapDst); err != nil {
				return ExportManifest{}, fmt.Errorf("export snapshot %s: %w", id, err)
			}
			entry.SnapshotDir = filepath.Join("snapshots", id)

			baseTmp := filepath.Join(outDir, ".tmp-base-"+id)
			_ = os.RemoveAll(baseTmp)
			baseSrc := c.repos[id].BaselineDir
			if n.BaselineArtifact != "" {
				if err := c.cas.RestoreToNewDir(ctx, n.BaselineArtifact, baseTmp); err == nil {
					baseSrc = baseTmp
				}
			}
			patchBytes, err := generateUnifiedPatch(ctx, baseSrc, snapDst)
			_ = os.RemoveAll(baseTmp)
			if err != nil {
				return ExportManifest{}, fmt.Errorf("generate patch %s: %w", id, err)
			}
			patchPath := filepath.Join(patchesDir, id+".patch")
			if err := os.WriteFile(patchPath, patchBytes, 0o644); err != nil {
				return ExportManifest{}, err
			}
			entry.PatchFile = filepath.Join("patches", id+".patch")
		}
		man.Repos = append(man.Repos, entry)
	}

	jsonPath := filepath.Join(outDir, "manifest.json")
	mdPath := filepath.Join(outDir, "MANIFEST.md")
	man.ManifestPath = jsonPath
	man.MarkdownPath = mdPath

	rawJSON, err := json.MarshalIndent(man, "", "  ")
	if err != nil {
		return ExportManifest{}, err
	}
	if err := os.WriteFile(jsonPath, rawJSON, 0o644); err != nil {
		return ExportManifest{}, err
	}
	if err := os.WriteFile(mdPath, []byte(FormatExportManifestMarkdown(man)), 0o644); err != nil {
		return ExportManifest{}, err
	}
	return man, nil
}

// FormatExportManifestMarkdown renders a human-reviewable ChangeSet checklist.
func FormatExportManifestMarkdown(man ExportManifest) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# ChangeSet Export Manifest: `%s`\n\n", man.ChangeSetID)
	fmt.Fprintf(&b, "- Status: `%s`\n", man.ChangeSetStatus)
	fmt.Fprintf(&b, "- Generated: `%s`\n\n", man.GeneratedAt.Format(time.RFC3339))

	b.WriteString("## Repositories (Topological Merge & Tag Order)\n\n")
	b.WriteString("| Repo | Kind | Status | Version | Baseline Resolution | Artifact CAS | Patch |\n")
	b.WriteString("|---|---|---|---|---|---|---|\n")
	for _, r := range man.Repos {
		artShort := r.ArtifactCAS
		if len(artShort) > 12 {
			artShort = artShort[:12]
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | `%s` | `%s` | `%s` |\n",
			r.RepoID, r.Kind, r.Status, r.TargetVersion, r.BaselineResolution, artShort, r.PatchFile)
	}

	b.WriteString("\n> Note: Synthetic `go.sum` hashes are stripped from predictive-release snapshots. Merge and tag upstream repositories in topological order, then run `go mod tidy` against real upstream tags.\n")

	if man.CompatibilityStatus != "" || len(man.RolloutOrder) > 0 || len(man.SimultaneousGroups) > 0 || len(man.Overrides) > 0 {
		b.WriteString("\n## Cross-Service Compatibility & Rollout Order\n\n")
		if man.CompatibilityStatus != "" {
			fmt.Fprintf(&b, "- Compatibility status: `%s`\n", man.CompatibilityStatus)
		}
		if len(man.RolloutOrder) > 0 {
			fmt.Fprintf(&b, "- Directed rollout order (topologically sorted): `%s`\n", strings.Join(man.RolloutOrder, " -> "))
		}
		for _, grp := range man.SimultaneousGroups {
			fmt.Fprintf(&b, "- **Simultaneous cutover required** (both mixed directions incompatible): `[%s]`\n", strings.Join(grp, ", "))
		}
		for _, ov := range man.Overrides {
			fmt.Fprintf(&b, "- Override (self-asserted CLI operator `%s`) on `%s`: %s\n", ov.ApprovedBy, ov.Edge, ov.Reason)
		}
	}
	return b.String()
}

func generateUnifiedPatch(ctx context.Context, baseDir, candDir string) ([]byte, error) {
	// git diff --no-index exits 0 when identical, 1 when differences exist, >1 on error.
	cmd := exec.CommandContext(ctx, "git", "diff", "--no-index", "--no-color", "--", baseDir, candDir)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
			return stdout.Bytes(), nil
		}
		return nil, fmt.Errorf("git diff --no-index: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}
