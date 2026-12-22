package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/graph"
	"github.com/secacy/agent-harness/internal/workflow"
)

// Interface-first speculative parallelism (runtime side; the kernel rules live
// in workflow/speculation.go).
//
//   - An upstream work unit with agent-managed downstreams gets a
//     publish_interface tool. Calling it runs purity + compile gates on every
//     member, snapshots each member and records interface_published with the
//     snapshot's exported-API digest. The coordinator is woken and starts
//     downstreams speculatively against that snapshot.
//   - A speculative attempt is accepted by compile-level gates (build, vet, test
//     compilation): an interface promises types, not behavior. Its result is
//     provisional.
//   - When the upstream finalizes, the kernel settles the provisional node into
//     reverify_required: the confirmation is the FULL gate pipeline against the
//     final upstream, with zero model calls. If the upstream's final API differs
//     from the interface and the confirmation fails, the repair session is told
//     exactly which exported symbols changed after it speculated.

const (
	PublicationStaged         = "staged"
	SpeculationOff            = "off"
	SpeculationInterfaceFirst = "interface_first"

	toolPublishInterface = "publish_interface"
)

func (c *Coordinator) speculationEnabled() bool {
	return c.spec.Speculation == SpeculationInterfaceFirst
}

// signalWake nudges the scheduling loop (e.g. after an interface publication).
func (c *Coordinator) signalWake() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// workspaceSpecs returns a go.work-style repo set: overrides first, then the
// baseline of every other repo.
func (c *Coordinator) workspaceSpecs(overrides map[string]string) []graph.RepoSpec {
	out := make([]graph.RepoSpec, 0, len(c.dag.TopoOrder))
	for _, id := range c.dag.TopoOrder {
		dir := c.repos[id].BaselineDir
		if d, ok := overrides[id]; ok && d != "" {
			dir = d
		}
		out = append(out, graph.RepoSpec{ID: id, Dir: dir})
	}
	return out
}

func (c *Coordinator) extractAPI(ctx context.Context, repoID, dir string, ups map[string]string) (*graph.ModuleAPI, error) {
	over := map[string]string{}
	for k, v := range ups {
		over[k] = v
	}
	over[repoID] = dir
	return graph.ExtractModuleAPI(ctx, graph.RepoSpec{ID: repoID, Dir: dir}, c.workspaceSpecs(over))
}

// apiDigest returns the exported-API digest of dir (empty when speculation is
// off or the API cannot be extracted: the kernel treats unknown as a miss).
func (c *Coordinator) apiDigest(ctx context.Context, repoID, dir string, ups map[string]string) string {
	if !c.speculationEnabled() {
		return ""
	}
	api, err := c.extractAPI(ctx, repoID, dir, ups)
	if err != nil {
		return ""
	}
	return api.SigSHA256
}

// interfaceDownstreams lists agent-managed repos outside members that directly
// depend on a member.
func (c *Coordinator) interfaceDownstreams(st workflow.State, members []string) []string {
	if !c.speculationEnabled() {
		return nil
	}
	in := map[string]bool{}
	for _, m := range members {
		in[m] = true
	}
	var out []string
	for _, id := range st.TopoOrder {
		n := st.Nodes[id]
		if n == nil || in[id] || n.Kind != workflow.KindAgentManaged {
			continue
		}
		for _, d := range n.Deps {
			if in[d] {
				out = append(out, id)
				break
			}
		}
	}
	return out
}

func publishInterfaceSpec() agent.ToolSpec {
	params, _ := json.Marshal(map[string]any{
		"type":                 "object",
		"properties":           map[string]any{"note": map[string]any{"type": "string"}},
		"additionalProperties": false,
	})
	return agent.ToolSpec{
		Name: toolPublishInterface,
		Description: "Publish the current exported interface (types, function signatures) of your repository so downstream repositories can start adapting in parallel. " +
			"The workspace must compile (build, vet and test compilation are checked). Call it as soon as the exported API is settled, then finish the implementation.",
		Parameters: params,
	}
}

// interfaceExecutor intercepts publish_interface.
type interfaceExecutor struct {
	inner   agent.ToolExecutor
	publish func(ctx context.Context) (string, bool, error)
}

func (e *interfaceExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if call.Name != toolPublishInterface {
		return e.inner.Execute(ctx, call)
	}
	msg, ok, err := e.publish(ctx)
	if err != nil {
		return agent.ToolResult{Content: msg, IsError: true}, err
	}
	return agent.ToolResult{Content: msg, IsError: !ok}, nil
}

// publishUnitInterface compile-gates every member of the running unit, then
// journals one interface_published per member and wakes the scheduler.
func (c *Coordinator) publishUnitInterface(ctx context.Context, u unitRunRequest, ws unitWorkspace, memberUp func(string) map[string]string) (string, bool, error) {
	var fb []string
	for _, m := range u.Members {
		rep, err := gate.RunPipeline(ctx, gate.Input{
			Backend:        c.backend,
			Blobs:          c.cas,
			TargetRepoID:   m.RepoID,
			BaselineDir:    m.BaselineDir,
			CandidateDir:   ws.dirs[m.RepoID],
			UpstreamDirs:   memberUp(m.RepoID),
			ProtectedPaths: m.ProtectedPaths,
			BaselinePassed: m.BaselinePassed,
			GoCacheSeedDir: c.goCacheSeedDir,
		}, gate.SpeculativeGates())
		if err != nil {
			return fmt.Sprintf("interface check for %s could not run: %v", m.RepoID, err), false, nil
		}
		if !rep.Passed {
			fb = append(fb, fmt.Sprintf("[%s]\n%s", m.RepoID, rep.Feedback))
		}
	}
	if len(fb) > 0 {
		return "Interface NOT published: the workspace must compile first.\n" + strings.Join(fb, "\n\n"), false, nil
	}
	var digests []string
	for _, m := range u.Members {
		art, err := c.cas.PutWorkspace(ctx, ws.dirs[m.RepoID])
		if err != nil {
			return "snapshot failed", false, err
		}
		digest := c.apiDigest(ctx, m.RepoID, ws.dirs[m.RepoID], memberUp(m.RepoID))
		if err := c.appendEvent(ctx, workflow.EventInterfacePublished, workflow.InterfacePublishedPayload{
			RepoID: m.RepoID, Attempt: m.Attempt, ArtifactID: art, APIDigest: digest,
		}); err != nil {
			return "interface publication rejected", false, err
		}
		short := digest
		if len(short) > 12 {
			short = short[:12]
		}
		digests = append(digests, fmt.Sprintf("%s (api %s)", m.RepoID, short))
	}
	c.signalWake()
	down := u.Members[0].InterfaceFor
	return fmt.Sprintf("Interface published for %s. Downstream repositories (%s) may now start against it. "+
		"Finish the implementation and tests; avoid further exported API changes: every change after publication forces downstream rework.",
		strings.Join(digests, ", "), strings.Join(down, ", ")), true, nil
}

// interfaceFirstPrompt is appended to the system prompt of a publisher attempt.
func interfaceFirstPrompt(down []string) string {
	return fmt.Sprintf(`INTERFACE-FIRST: downstream repositories %s depend on your exported API and are waiting for it.
First make the exported API changes this migration needs (types, function signatures, constants) and make the code compile (go_check kind="build").
Then call publish_interface immediately, so downstream work starts in parallel, and only afterwards finish the implementation and tests.
Do not change the exported API again after publishing unless it is unavoidable.`, strings.Join(quoteAll(down), ", "))
}

// speculativePrompt is appended to the system prompt of a speculative attempt.
func speculativePrompt(basis map[string]workflow.SpecPin) string {
	ups := make([]string, 0, len(basis))
	for k := range basis {
		ups = append(ups, k)
	}
	slices.Sort(ups)
	return fmt.Sprintf(`SPECULATIVE START: upstream(s) %s are still being implemented; you are building against their PUBLISHED INTERFACE (final exported API, possibly incomplete behavior).
Adapt your code to that interface so that build, vet and test compilation pass. Tests that exercise the upstream's behavior may fail for now: do not work around upstream behavior.
Your repository will be re-verified with the full test suite against the final upstream.`, strings.Join(quoteAll(ups), ", "))
}

// specMissFeedback explains a failed confirmation: which upstream exported
// symbols changed between the interface this node speculated on and the
// upstream's final artifact.
func (c *Coordinator) specMissFeedback(ctx context.Context, m nodeRunRequest, finalUps map[string]string) string {
	if len(m.SpecMisses) == 0 {
		return ""
	}
	var b strings.Builder
	for _, upID := range sortedPinKeys(m.SpecMisses) {
		pin := m.SpecMisses[upID]
		fmt.Fprintf(&b, "Upstream %s changed its exported API after you speculatively built against its published interface.\n", upID)
		finalDir := finalUps[upID]
		if finalDir == "" || pin.ArtifactID == "" {
			continue
		}
		tmp, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), "specmiss-*")
		if err != nil {
			continue
		}
		basisDir := filepath.Join(tmp, upID)
		if c.cas.RestoreToNewDir(ctx, pin.ArtifactID, basisDir) == nil {
			before, err1 := c.extractAPI(ctx, upID, basisDir, finalUps)
			after, err2 := c.extractAPI(ctx, upID, finalDir, finalUps)
			if err1 == nil && err2 == nil {
				if d := graph.DiffModuleAPI(before, after); d.HasAnyChanges() {
					fmt.Fprintf(&b, "Changes since the interface you built on:\n%s\n", d.FormatMigrationContract())
				}
			}
		}
		_ = os.RemoveAll(tmp)
	}
	return strings.TrimSpace(b.String())
}

func sortedPinKeys(m map[string]workflow.SpecPin) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

const interfaceStagePrompt = `INTERFACE-FIRST: In this first submission change only the exported API and the minimum call sites needed for compilation. Use compiling stubs for unfinished behavior. Do not implement the full change or run the test suite yet. Stop when the API builds. The harness will compile and publish it automatically, then request implementation in this conversation.`
