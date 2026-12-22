package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/workflow"
)

// replayEvidence holds the downstream candidate and unaffected inputs fixed.
// Only upstreams with pending obligations revert to their earliest pinned CAS
// versions. Never substitute the repository checkout for a missing pin.
func (c *Coordinator) replayEvidence(ctx context.Context, m nodeRunRequest, dir string, ups map[string]string) (evidenceCheck, error) {
	bases := m.PendingImpact.ReplayBases
	if len(bases) == 0 {
		return evidenceCheck{}, fmt.Errorf("missing upstream replay basis")
	}
	root, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "replay-*")
	if err != nil {
		return evidenceCheck{}, err
	}
	defer os.RemoveAll(root)
	// HTTP service inputs belong to the probe, not to the Go test overlay.
	current := maps.Clone(ups)
	for _, id := range sortedKeys(m.PinnedUpstreams) {
		if id == workflow.SpecNodeID || current[id] != "" {
			continue
		}
		dst := filepath.Join(root, "services", id)
		if err := c.cas.RestoreToNewDir(ctx, m.PinnedUpstreams[id], dst); err != nil {
			return evidenceCheck{}, err
		}
		current[id] = dst
	}
	old := maps.Clone(current)
	for _, id := range sortedKeys(bases) {
		if current[id] == "" {
			return evidenceCheck{}, fmt.Errorf("missing replay dependency %s", id)
		}
		dst := filepath.Join(root, "old", id)
		if err := c.cas.RestoreToNewDir(ctx, bases[id], dst); err != nil {
			return evidenceCheck{}, err
		}
		old[id] = dst
	}
	manifest := c.ActiveChangeSpec()
	baseline := maps.Clone(old)
	baseline[m.RepoID] = dir
	report, err := changespec.Replay(func(candidate bool) (changespec.Observation, error) {
		deps := old
		if candidate {
			deps = current
		}
		compile := map[string]string{}
		for id := range ups {
			compile[id] = deps[id]
		}
		in := gate.Input{Backend: c.backend, Blobs: c.cas, TargetRepoID: m.RepoID, CandidateDir: dir, UpstreamDirs: compile, GoCacheSeedDir: c.goCacheSeedDir, BaselinePassed: m.BaselinePassed, Phase: gate.PhaseRepair}
		var obs changespec.Observation
		test, err := (gate.GoTestGate{}).Run(ctx, in)
		if err != nil {
			return obs, err
		}
		raw, err := c.cas.GetBlob(ctx, test.EvidenceRef)
		if err != nil {
			return obs, err
		}
		obs.Evidence = []string{test.EvidenceRef}
		obs.Failed = test.Status != gate.StatusPass
		obs.Tests = map[string][]string{}
		summary := gate.ParseGoTestJSON(raw, nil)
		for k := range summary.Passed {
			obs.Tests[k.String()] = []string{"pass"}
		}
		for k := range summary.Failed {
			obs.Tests[k.String()] = []string{"fail"}
		}
		for k := range summary.Skipped {
			obs.Tests[k.String()] = []string{"skip"}
		}
		for k, lines := range summary.TestOutputs {
			for _, line := range lines {
				if strings.HasPrefix(strings.TrimSpace(line), "--- ") {
					continue
				}
				obs.Tests[k.String()] = append(obs.Tests[k.String()], line)
			}
		}
		if !obs.Failed && manifest != nil && manifest.Approved && len(changespec.SelectClauses(*manifest, "repair", nil, m.RepoID)) > 0 {
			probe := gate.SpecGate{RecordExchanges: true, Manifest: *manifest, RepoScope: m.RepoID, Services: c.spec.Services, BaselineRepos: baseline, CandidateRepos: deps, Seed: 1001, Samples: 8, OnResult: func(res changespec.SpecRunResult) { obs.Clauses = res.Clauses }}
			result, err := probe.Run(ctx, in)
			if err != nil {
				return obs, err
			}
			if len(obs.Clauses) == 0 {
				return obs, fmt.Errorf("boundary replay unavailable: %s", result.Detail)
			}
			obs.Evidence = append(obs.Evidence, result.EvidenceRef)
			obs.Failed = result.Status != gate.StatusPass
		}
		return obs, nil
	})
	if err != nil {
		return evidenceCheck{}, err
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return evidenceCheck{}, err
	}
	ref, err := c.cas.PutBlob(ctx, raw)
	if err != nil {
		return evidenceCheck{}, err
	}
	reason := "Reachable change unobserved by downstream tests and available probes. Add a preserve or delta clause."
	if len(report.Differences) > 0 {
		reason = "Observed downstream differences: " + strings.Join(report.Differences, "; ")
	}
	if len(report.Candidate.Clauses) == 0 {
		reason += " Tests only; no eligible boundary probe."
	}
	if len(reason) > 1500 {
		reason = reason[:1500] + "..."
	}
	reason += " Evidence: " + ref + "; paths: " + strings.Join(m.PendingImpact.Paths, ", ")
	return evidenceCheck{Review: reason, Failed: report.Candidate.Failed, EvidenceRef: ref}, nil
}
