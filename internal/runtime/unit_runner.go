package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/changespec"
	"github.com/secacy/agent-harness/internal/contextmgr"
	"github.com/secacy/agent-harness/internal/execution"
	"github.com/secacy/agent-harness/internal/gate"
	"github.com/secacy/agent-harness/internal/repotools"
	"github.com/secacy/agent-harness/internal/workflow"
)

// unitRunRequest is one attempt of a work unit. Members are in topological
// order; Members[0] is the lead, whose request carries the unit-wide fields
// (attempt, checkpoint, model factory, guides). A singleton unit (Multi=false)
// runs exactly the per-repo layout, prompts and tools.
type unitRunRequest struct {
	UnitID  string
	Multi   bool
	Members []nodeRunRequest
}

// unitOutcome is the per-member terminal result of one unit attempt plus the
// unit's aggregated agent statistics.
type unitOutcome struct {
	Members      map[string]NodeOutcome
	LLMCalls     int
	ToolCalls    int
	Rounds       int
	ContextStats contextmgr.Stats
}

func (u unitRunRequest) memberIDs() []string {
	ids := make([]string, len(u.Members))
	for i, m := range u.Members {
		ids[i] = m.RepoID
	}
	return ids
}

// unitWorkspace is the agent-editable layout: for a singleton it is the repo
// directory itself; for a multi-member unit it is a parent directory holding
// one subdirectory per member repo.
type unitWorkspace struct {
	root string
	dirs map[string]string
}

const baseSystemSingle = `You are a Go microservice engineer updating a single repository as part of a coordinated multi-repo change.
Rules:
1. Inspect the Upstream Migration Contract and Known Affected Call Sites carefully.
2. Only modify files inside your target repository workspace. Never create go.work or add local replace directives to go.mod.
3. Keep all existing tests meaningful; update test call sites/fakes only as required by the upstream contract change without deleting or skipping tests.
4. Run go_check (kind="test") after editing to verify compilation and tests before finishing.
5. If an upstream repository is genuinely missing a required exported API/field that blocks adaptation, call report_upstream_gap with concrete details.`

const baseSystemUnit = `You are a Go microservice engineer updating a WORK UNIT of several repositories together as part of a coordinated multi-repo change.
The workspace root contains one directory per unit repository; always use paths prefixed with the repository directory (for example "<repo>/internal/x.go").
Rules:
1. Inspect each repository's Upstream Migration Contract and Known Affected Call Sites carefully.
2. The unit repositories are edited by you in this one session: if you change an exported API of one unit repository, update its users in the other unit repositories before finishing.
3. Only modify files inside the unit repositories. Never create go.work or add local replace directives to go.mod.
4. Keep all existing tests meaningful; update test call sites/fakes only as required by the contract change without deleting or skipping tests.
5. Run go_check (kind="test") after editing: it builds and tests every unit repository against the others' current workspace.
6. If a repository OUTSIDE this unit is genuinely missing a required exported API/field, call report_upstream_gap with concrete details.`

func (c *Coordinator) executeUnitAttempt(ctx context.Context, u unitRunRequest) (unitOutcome, error) {
	if len(u.Members) == 0 {
		return unitOutcome{}, errors.New("work unit has no members")
	}
	lead := u.Members[0]
	ids := u.memberIDs()
	inUnit := make(map[string]bool, len(ids))
	for _, id := range ids {
		inUnit[id] = true
	}

	runRoot, err := os.MkdirTemp(filepath.Join(c.spec.StateDir, "runs"), fmt.Sprintf("%s-a%d-*", fsSafe(u.UnitID), lead.Attempt))
	if err != nil {
		return unitOutcome{}, err
	}
	defer func() { _ = os.RemoveAll(runRoot) }()

	// 1. Materialize pinned read-only upstreams OUTSIDE the unit from CAS: the
	// union of every member's transitive compile closure (zero drift).
	upDirs := map[string]string{}
	for _, m := range u.Members {
		for _, upID := range c.dag.TransitiveCompileDeps(m.RepoID) {
			if inUnit[upID] || upDirs[upID] != "" {
				continue
			}
			artID := m.PinnedUpstreams[upID]
			if artID == "" {
				if stNode := c.State().Nodes[upID]; stNode != nil {
					artID = stNode.ActiveArtifactID
				}
			}
			if artID == "" {
				return unitOutcome{}, fmt.Errorf("missing pinned artifact for transitive compile dep %s of %s", upID, m.RepoID)
			}
			dir := filepath.Join(runRoot, "upstreams", upID)
			if err := c.cas.RestoreToNewDir(ctx, artID, dir); err != nil {
				return unitOutcome{}, fmt.Errorf("restore pinned upstream %s (%s): %w", upID, artID, err)
			}
			upDirs[upID] = dir
		}
	}

	// 2. Materialize the editable workspace.
	ws, restoredFrom, err := c.materializeUnitWorkspace(ctx, u, runRoot)
	if err != nil {
		return unitOutcome{}, err
	}
	// Each member's gate sees out-of-unit upstreams pinned, in-unit upstreams LIVE.
	memberUp := func(id string) map[string]string {
		out := map[string]string{}
		for _, dep := range c.dag.TransitiveCompileDeps(id) {
			if inUnit[dep] {
				out[dep] = ws.dirs[dep]
			} else {
				out[dep] = upDirs[dep]
			}
		}
		return out
	}
	vc := c.spec.Verification
	activeSpec := c.ActiveChangeSpec()
	allBaselineRepos := make(map[string]string, len(c.repos))
	for rid, mr := range c.repos {
		allBaselineRepos[rid] = mr.BaselineDir
	}
	// A node sees only its own candidate, its compile dependencies and
	// external services at their active revisions. Managed downstreams have
	// no candidate until the release barrier.
	external := map[string]string{}
	if activeSpec != nil {
		st := c.State()
		for id, r := range c.repos {
			if r.Source.Kind != workflow.KindExternal {
				continue
			}
			if dir := upDirs[id]; dir != "" {
				external[id] = dir
				continue
			}
			dir := filepath.Join(runRoot, "external", id)
			if err := c.cas.RestoreToNewDir(ctx, st.Nodes[id].ActiveArtifactID, dir); err != nil {
				return unitOutcome{}, fmt.Errorf("restore service %s: %w", id, err)
			}
			external[id] = dir
		}
	}
	buildCandRepos := func(m nodeRunRequest) map[string]string {
		cand := memberUp(m.RepoID)
		for id, dir := range external {
			cand[id] = dir
		}
		cand[m.RepoID] = ws.dirs[m.RepoID]
		return cand
	}

	frozenNames := map[string][]string{}
	recordFrozen := func(m nodeRunRequest, rep gate.PipelineReport) error {
		if vc == nil || !(vc.TrackFeedbackExposure || vc.JudgeOnlyFrozenTests) {
			return nil
		}
		for _, g := range rep.Outcomes {
			if g.Gate != gate.GateFrozenTests {
				continue
			}
			frozenNames[m.RepoID] = g.FrozenNames
			var names []string
			for _, d := range rep.Disclosed {
				if d.Stage != gate.GateFrozenTests {
					continue
				}
				name, _, _ := strings.Cut(d.TestName, "/")
				if name != "" && slices.Contains(g.FrozenNames, name) && !slices.Contains(names, name) {
					names = append(names, name)
				}
			}
			if len(names) > 0 {
				mode := m.FrozenFeedback
				if mode == "" {
					mode = gate.FrozenFeedbackNames
				}
				return c.appendEvent(ctx, workflow.EventFeedbackExposed, workflow.FeedbackExposedPayload{RepoID: m.RepoID, Attempt: m.Attempt, Examples: names, Granularity: string(mode)})
			}
		}
		return nil
	}
	gateEvidence := map[string]map[string]string{}
	lastRepairSpecPass := make(map[string]float64)
	runGates := func(round int, phase gate.EvalPhase) (bool, string, map[string]string, map[string]string, error) {
		allPassed := true
		var fb []string
		evRefs := map[string]string{}
		humanAttn := map[string]string{}
		for _, m := range u.Members {
			gList := gatesForPhase(m, vc, phase)
			// Attach the repair gate only for resampleable clauses (feedback seed
			// returning concrete counterexamples) when ChangeSpec is active.
			var specRes *changespec.SpecRunResult
			if activeSpec != nil && !m.Speculative && phase == gate.PhaseRepair {
				if len(changespec.SelectClauses(*activeSpec, "repair", nil, m.RepoID)) > 0 {
					sg := gate.SpecGate{
						Manifest:       *activeSpec,
						BaselineRepos:  allBaselineRepos,
						CandidateRepos: buildCandRepos(m),
						Services:       c.spec.Services,
						RepoScope:      m.RepoID,
						Seed:           int64(1000 + round*97),
						Samples:        6,
						OnResult: func(r changespec.SpecRunResult) {
							cp := r
							specRes = &cp
						},
					}
					if gList == nil {
						gList = gate.DefaultGates(len(m.FrozenTests) > 0)
					}
					gList = append(gList, sg)
				}
			}
			in := gate.Input{
				Backend:        c.backend,
				Blobs:          c.cas,
				TargetRepoID:   m.RepoID,
				BaselineDir:    m.BaselineDir,
				CandidateDir:   ws.dirs[m.RepoID],
				UpstreamDirs:   memberUp(m.RepoID),
				ProtectedPaths: m.ProtectedPaths,
				FrozenTests:    m.FrozenTests,
				FrozenFeedback: m.FrozenFeedback,
				BaselinePassed: m.BaselinePassed,
				GoCacheSeedDir: c.goCacheSeedDir,
				Phase:          phase,
			}
			if vc != nil {
				in.LeakLiterals = append(slices.Clone(vc.LeakLiterals), c.State().Nodes[m.RepoID].FeedbackLiterals...)
				if activeSpec != nil && activeSpec.Approved {
					for _, cl := range activeSpec.Clauses {
						if cl.Kind == changespec.KindDelta && slices.Contains(cl.Scope, m.RepoID) {
							in.ChangedTests = append(in.ChangedTests, cl.ChangedTests...)
						}
					}
				}
			}
			gateStart := time.Now()
			rep, err := gate.RunPipeline(ctx, in, gList)
			gateDur := time.Since(gateStart)
			if err != nil {
				return false, "", nil, nil, fmt.Errorf("gates for %s: %w", m.RepoID, err)
			}
			if specRes != nil {
				lastRepairSpecPass[m.RepoID] = specRes.PassRate()
			}
			gateEvidence[m.RepoID] = rep.EvidenceRefs
			evRefs[m.RepoID] = firstEvidenceRef(rep.EvidenceRefs)
			var disclosed []string
			if specRes != nil && phase == gate.PhaseRepair {
				for _, cr := range specRes.Clauses {
					if !cr.Passed && cr.Counterexample != nil && slices.ContainsFunc(rep.Disclosed, func(d gate.Diagnostic) bool { return d.Stage == gate.GateSpec && d.TestName == cr.ClauseID }) {
						disclosed = append(disclosed, gate.CounterexampleLiterals(cr.Counterexample.Input)...)
					}
				}
			}
			if err := c.appendEvent(ctx, workflow.EventNodeGateReported, workflow.NodeGateReportedPayload{
				FeedbackLiterals: disclosed,
				RepoID:           m.RepoID,
				Attempt:          m.Attempt,
				Round:            round,
				Passed:           rep.Passed,
				EvidenceRef:      evRefs[m.RepoID],
				Feedback:         rep.Feedback,
				FailedGates:      rep.FailedGates,
				DurationMs:       gateDur.Milliseconds(),
			}); err != nil {
				return false, "", nil, nil, err
			}
			if err := recordFrozen(m, rep); err != nil {
				return false, "", nil, nil, err
			}
			if !rep.Passed {
				// Per verification design section 3.3: when core build/test/purity
				// pass and only test_edit or leak_scan flags a violation, route to
				// human review with exact AST/literal evidence.
				if vc != nil && onlyHumanReviewGatesFailed(rep.FailedGates) {
					humanAttn[m.RepoID] = rep.Feedback
					continue
				}
				allPassed = false
				if u.Multi {
					fb = append(fb, fmt.Sprintf("[%s]\n%s", m.RepoID, rep.Feedback))
				} else {
					fb = append(fb, rep.Feedback)
				}
			}
		}
		return allPassed, strings.Join(fb, "\n\n"), evRefs, humanAttn, nil
	}
	digestOf := func(id string) string {
		if len(lead.InterfaceFor) == 0 {
			return ""
		}
		return c.apiDigest(ctx, id, ws.dirs[id], memberUp(id))
	}
	snapshot := func(id string) (string, error) {
		if art := restoredFrom[id]; art != "" {
			return art, nil
		}
		return c.cas.PutWorkspace(ctx, ws.dirs[id])
	}

	// All non-speculative completions pass through the same judgment, including
	// confirmation of a provisional artifact against its final upstream pins.
	judge := func(round int, out unitOutcome, refs, attention map[string]string) (unitOutcome, error) {
		for _, m := range u.Members {
			id := m.RepoID
			var art string
			var err error
			if lead.ReverifyOnly {
				art, err = snapshot(id)
			} else {
				art, err = c.cas.PutWorkspace(ctx, ws.dirs[id])
			}
			if err != nil {
				return unitOutcome{}, err
			}
			o := NodeOutcome{Status: workflow.StatusVerified, ArtifactID: art, EvidenceRef: refs[id], APIDigest: digestOf(id)}
			if m.Speculative {
				out.Members[id] = o
				continue
			}
			var judges []gate.Gate
			var res *changespec.SpecRunResult
			if vc != nil && vc.JudgeOnlyFrozenTests && len(m.FrozenTests) > 0 {
				judges = append(judges, gate.FrozenTestGate{})
			}
			if activeSpec != nil && len(changespec.SelectClauses(*activeSpec, "judge", nil, id)) > 0 {
				judges = append(judges, gate.SpecGate{Manifest: *activeSpec, BaselineRepos: allBaselineRepos, CandidateRepos: buildCandRepos(m), Services: c.spec.Services, RepoScope: id, Samples: 8, OnResult: func(r changespec.SpecRunResult) { res = &r }})
			}
			if len(judges) > 0 {
				rep, err := gate.RunPipeline(ctx, gate.Input{Backend: c.backend, Blobs: c.cas, TargetRepoID: id, BaselineDir: m.BaselineDir, CandidateDir: ws.dirs[id], UpstreamDirs: memberUp(id), BaselinePassed: m.BaselinePassed, FrozenTests: m.FrozenTests, FrozenFeedback: m.FrozenFeedback, GoCacheSeedDir: c.goCacheSeedDir, Phase: gate.PhaseJudge}, judges)
				if err != nil {
					return unitOutcome{}, err
				}
				if err := recordFrozen(m, rep); err != nil {
					return unitOutcome{}, err
				}
				for name, ref := range rep.EvidenceRefs {
					gateEvidence[id][name] = ref
				}
				o.EvidenceRef = firstEvidenceRef(rep.EvidenceRefs)
				if err := c.appendEvent(ctx, workflow.EventNodeGateReported, workflow.NodeGateReportedPayload{RepoID: id, Attempt: m.Attempt, Round: round, Passed: rep.Passed, EvidenceRef: o.EvidenceRef, Feedback: rep.Feedback, FailedGates: rep.FailedGates}); err != nil {
					return unitOutcome{}, err
				}
				if !rep.Passed {
					for _, member := range u.Members {
						out.Members[member.RepoID] = NodeOutcome{Status: workflow.StatusFailed, Reason: fmt.Sprintf("final judgment failed for %s: %s", id, rep.Feedback), EvidenceRef: o.EvidenceRef}
					}
					return out, nil
				}
			}
			fixed := frozenNames[id]
			if res != nil {
				o.JudgePassRate = res.PassRate()
				if rate, ok := lastRepairSpecPass[id]; ok {
					o.RepairPassRate = rate
					o.FreshSampleGap = rate - o.JudgePassRate
				}
				for _, cl := range changespec.SelectClauses(*activeSpec, "judge", nil, id) {
					if cl.IsFixedExample() {
						fixed = append(fixed, "spec:"+cl.ID)
					}
				}
			}
			reason := attention[id]
			strict := c.spec.EvidenceMode == EvidenceStatement || c.spec.EvidenceMode == EvidenceDifferential
			if reason == "" && m.PendingImpact != nil && m.PendingImpact.HasSemanticRisk && (lead.ReverifyOnly || (strict && m.PendingImpact.Grade == workflow.GradeUnknown && !m.Speculative)) {
				reason = fmt.Sprintf("reverify passed but static analysis flagged semantic risk from %s (symbols: %s)", m.PendingImpact.UpstreamRepoID, strings.Join(m.PendingImpact.ReferencedSymbols, ", "))
				if m.PendingImpact.Grade == workflow.GradeUnknown {
					reason = fmt.Sprintf("reverify passed but the impact of %s could not be graded: %s", m.PendingImpact.UpstreamRepoID, m.PendingImpact.Summary)
				}
			}
			if len(fixed) > 0 {
				if exposed, has := workflow.HasExposedFixedExample(c.State(), id, fixed); has {
					reason = fmt.Sprintf("I10: previously exposed fixed examples %v require review. %s", exposed, reason)
				}
			}
			if reason != "" {
				o.Status = workflow.StatusNeedsAttention
				o.Reason = reason
			} else {
				o.FixedExamples = fixed
			}
			out.Members[id] = o
		}
		c.applyEvidence(ctx, u, out, ws.dirs, memberUp)
		if vc != nil && vc.EnableRiskTriage && !lead.Speculative {
			c.applyRiskTriageAndEvidenceBundle(ctx, u, out, ws.dirs, memberUp, round, activeSpec, gateEvidence)
			holdOnHeldDeps(u, out, c.dag.TransitiveDeps)
		}
		return out, nil
	}

	// 3. Reverify-first path (0 LLM calls).
	if lead.ReverifyOnly {
		passed, feedback, evRefs, humanAttn, err := runGates(0, gate.PhaseDefault)
		if err != nil {
			return unitOutcome{}, fmt.Errorf("reverify %s: %w", u.UnitID, err)
		}
		out := unitOutcome{Members: map[string]NodeOutcome{}}
		if !passed {
			for _, m := range u.Members {
				fb := feedback
				if miss := c.specMissFeedback(ctx, m, memberUp(m.RepoID)); miss != "" {
					fb = miss + "\n\n" + fb
				}
				out.Members[m.RepoID] = NodeOutcome{Status: workflow.StatusStale, EvidenceRef: evRefs[m.RepoID], Feedback: fb}
			}
			return out, nil
		}
		return judge(0, out, evRefs, humanAttn)
	}

	// 4. Agent repair path.
	if lead.ModelFactory == nil {
		return unitOutcome{}, errors.New("ModelFactory is required for agent-managed node execution")
	}
	migrationContext := func() (string, []string) {
		if !u.Multi {
			return c.buildMigrationContext(ctx, lead.RepoID, ws.dirs[lead.RepoID], upDirs, lead.MigrationGuides)
		}
		var b strings.Builder
		var sites []string
		for _, m := range u.Members {
			mc, ms := c.buildMigrationContext(ctx, m.RepoID, ws.dirs[m.RepoID], memberUp(m.RepoID), lead.MigrationGuides)
			if mc != "" {
				fmt.Fprintf(&b, "## Repository %s\n%s\n\n", m.RepoID, mc)
			}
			for _, s := range ms {
				sites = append(sites, m.RepoID+"/"+s)
			}
		}
		return strings.TrimSpace(b.String()), sites
	}
	migrationContract, callSites := migrationContext()

	toolExec, toolSpecs, closeTools, err := c.openUnitTools(ctx, u, ws, upDirs, memberUp, runRoot)
	if err != nil {
		return unitOutcome{}, err
	}
	defer closeTools()

	var summarizer contextmgr.Summarizer
	if lead.CompactionModel != nil {
		summarizer = makeModelSummarizer(lead.CompactionModel)
	}
	ctxMgr := contextmgr.New(contextmgr.Config{
		Blobs:           c.cas,
		MaxWindowTokens: c.spec.ContextWindowTokens,
		Summarizer:      summarizer,
	})
	if lead.ResumeCP != nil && lead.ResumeCP.CompactionCAS != "" {
		if rawCP, err := c.cas.GetBlob(ctx, lead.ResumeCP.CompactionCAS); err == nil {
			var cp contextmgr.CompactionCheckpoint
			if json.Unmarshal(rawCP, &cp) == nil {
				ctxMgr.RestoreCheckpoint(&cp)
			}
		}
	}

	var gapMu sync.Mutex
	gapReason := ""
	gapKind := ""
	setGap := func(kind, reason string) {
		gapMu.Lock()
		gapKind = kind
		gapReason = reason
		gapMu.Unlock()
	}
	getGap := func() (string, string) {
		gapMu.Lock()
		defer gapMu.Unlock()
		return gapKind, gapReason
	}
	var inner agent.ToolExecutor = &gapAwareExecutor{inner: toolExec, onGap: setGap}
	tools := append(toolSpecs, contextmgr.ReadArtifactToolSpec(), reportUpstreamGapSpec())
	if activeSpec != nil {
		tools = append(tools, reportSpecGapSpec())
	}
	publisher := len(lead.InterfaceFor) > 0
	staged := publisher && c.spec.InterfacePublication == PublicationStaged
	if publisher && !staged {
		inner = &interfaceExecutor{inner: inner, publish: func(pctx context.Context) (string, bool, error) {
			return c.publishUnitInterface(pctx, u, ws, memberUp)
		}}
		tools = append(tools, publishInterfaceSpec())
	}
	managedExec := &contextmgr.ManagedExecutor{Manager: ctxMgr, Inner: inner}

	baseSystem, target, userPrompt := baseSystemSingle, lead.RepoID, ""
	if u.Multi {
		baseSystem, target = baseSystemUnit, strings.Join(ids, " + ")
		userPrompt = fmt.Sprintf("Adapt the repositories %s (one work unit) to the updated upstream contracts and ensure all builds and tests pass in every one of them.", strings.Join(quoteAll(ids), ", "))
	} else {
		userPrompt = fmt.Sprintf("Adapt repository %q to the updated upstream contracts and ensure all builds and tests pass.", lead.RepoID)
	}
	if staged {
		userPrompt += "\n\n" + interfaceStagePrompt
	} else if publisher {
		baseSystem += "\n\n" + interfaceFirstPrompt(lead.InterfaceFor)
	}
	if basis := unitSpecBasis(u); len(basis) > 0 {
		baseSystem += "\n\n" + speculativePrompt(basis)
	}
	if fb := unitReviewFeedback(u); fb != "" {
		userPrompt += "\n\nPrior feedback / failure context:\n" + fb
	}
	if activeSpec != nil {
		// Principle: hide samples, NEVER hide requirements! Give implementer the full ChangeSpec clauses.
		userPrompt += "\n\nChangeSpec requirements: implement the obligations of your repositories. Node checks run locally. Changeset checks run at release after downstream migrations. Pending downstream work is expected. Call report_spec_gap for ambiguous or unsatisfiable requirements:\n" + activeSpec.RenderMarkdown()
	}
	history := []agent.Message{
		{Role: agent.RoleSystem, Content: contextmgr.BuildSystemPrefix(baseSystem, target, migrationContract, callSites)},
		{Role: agent.RoleUser, Content: userPrompt},
	}

	// Resume from an interrupted Continuation (mid-round or between rounds).
	// Round zero is a compile-only submission. Its checkpoint cannot be
	// mistaken for a completed implementation when a worker is restarted.
	firstRound := 1
	if staged {
		firstRound = 0
	}
	startRound := firstRound
	skipLLMFirstRound := false
	var resumeCont *agent.Continuation
	if lead.ResumeCP != nil && lead.ResumeCP.ContinuationCAS != "" {
		rawCont, err := c.cas.GetBlob(ctx, lead.ResumeCP.ContinuationCAS)
		if err != nil {
			return unitOutcome{}, fmt.Errorf("load checkpoint continuation %s: %w", lead.ResumeCP.ContinuationCAS, err)
		}
		var cont agent.Continuation
		if err := json.Unmarshal(rawCont, &cont); err != nil {
			return unitOutcome{}, fmt.Errorf("unmarshal checkpoint continuation: %w", err)
		}
		switch cont.Phase {
		case agent.PhaseModelInFlight:
			if cont, err = agent.ResolveModelInterruption(cont); err != nil {
				return unitOutcome{}, fmt.Errorf("resolve model interruption: %w", err)
			}
			startRound = max(firstRound, lead.ResumeCP.Round)
			resumeCont = &cont
		case agent.PhaseToolInFlight:
			// Workspace was restored to the exact pre-tool snapshot, so replay is safe.
			if cont, err = agent.ResolveToolInterruption(cont); err != nil {
				return unitOutcome{}, fmt.Errorf("resolve tool interruption: %w", err)
			}
			startRound = max(firstRound, lead.ResumeCP.Round)
			resumeCont = &cont
		case agent.PhaseDone:
			cpRound := max(firstRound, lead.ResumeCP.Round)
			if failed, fb := unitGateFailedAt(u, cpRound); cpRound > 0 && failed {
				// Round cpRound finished and failed its gates before the crash.
				startRound = cpRound + 1
				history = append(sanitizeHistoryForNextRound(cont.Result.Messages), agent.Message{
					Role:    agent.RoleUser,
					Content: fmt.Sprintf("Independent verification failed after round %d.\n%s\nPlease fix these issues and re-run go_check.", cpRound, fb),
				})
			} else {
				// Round cpRound finished before its gates did: re-run only the gates.
				startRound = cpRound
				skipLLMFirstRound = true
				history = sanitizeHistoryForNextRound(cont.Result.Messages)
			}
		default:
			startRound = max(firstRound, lead.ResumeCP.Round)
			resumeCont = &cont
		}
	}

	out := unitOutcome{Members: map[string]NodeOutcome{}}
	var lastEvRefs map[string]string
	all := func(st workflow.NodeStatus, reason, feedback string) unitOutcome {
		for _, id := range ids {
			out.Members[id] = NodeOutcome{Status: st, Reason: reason, Feedback: feedback, EvidenceRef: lastEvRefs[id]}
		}
		out.ContextStats = ctxMgr.Stats()
		return out
	}
	var lastFeedback string

	var publisherModel agent.Model
	for round := startRound; round <= c.spec.MaxRoundsPerNode; round++ {
		if err := ctx.Err(); err != nil {
			return unitOutcome{}, err
		}
		out.Rounds = round

		var resMessages []agent.Message
		if skipLLMFirstRound {
			skipLLMFirstRound = false
			resMessages = history
		} else {
			if round > startRound {
				if _, freshSites := migrationContext(); len(freshSites) > 0 && len(history) > 0 && history[0].Role == agent.RoleSystem {
					history[0].Content = contextmgr.BuildSystemPrefix(baseSystem, target, migrationContract, freshSites)
				}
			}
			managedModel := publisherModel
			if managedModel == nil {
				managedModel, err = c.unitModel(ctx, lead, round, ctxMgr)
				if err != nil {
					return unitOutcome{}, err
				}
			}
			publisherModel = nil
			if round == 0 {
				publisherModel = managedModel
			}
			curRound := round
			loop := agent.Loop{
				ModelName: lead.RepoID,
				Model:     managedModel,
				Executor:  managedExec,
				Tools:     tools,
				// Per-round limits are per repo: a unit of k repos gets k times the
				// allowance (the ChangeSet-wide total budget is unchanged).
				Limits: agent.Limits{
					MaxModelCalls: c.spec.MaxModelCallsPerRound * len(u.Members),
					MaxToolCalls:  c.spec.MaxToolCallsPerRound * len(u.Members),
				},
				Checkpoint: func(cpCtx context.Context, cont agent.Continuation) error {
					return c.checkpointUnit(cpCtx, lead, curRound, ws.root, cont, ctxMgr)
				},
			}
			var res agent.Result
			if resumeCont != nil {
				res, err = loop.Resume(ctx, *resumeCont)
				resumeCont = nil
			} else {
				res, err = loop.Run(ctx, history)
			}
			out.LLMCalls += res.ModelCalls
			out.ToolCalls += res.ToolCalls
			resMessages = res.Messages

			if gKind, gap := getGap(); gap != "" {
				resOut := all(workflow.StatusBlocked, gap, "")
				for _, id := range ids {
					mo := resOut.Members[id]
					mo.GapKind = gKind
					resOut.Members[id] = mo
				}
				return resOut, nil
			}
			if err != nil {
				if errors.Is(err, agent.ErrModelBudget) {
					return all(workflow.StatusFailed, fmt.Sprintf("budget exhausted: %v", err), ""), nil
				}
				return unitOutcome{}, fmt.Errorf("agent loop round %d failed: %w", round, err)
			}
		}

		if round == 0 {
			msg, ok, err := c.publishUnitInterface(ctx, u, ws, memberUp)
			if err != nil {
				return unitOutcome{}, err
			}
			if !ok {
				// A broken stub must never become a speculation source. Continue
				// without overlap so a compile failure cannot block normal repair.
				msg += "\nProceed without publication. Fix the errors and complete the implementation and tests now."
			}
			history = append(sanitizeHistoryForNextRound(resMessages), agent.Message{Role: agent.RoleUser, Content: msg})
			continue
		}
		// Independent verification of EVERY member (never trusting the agent).
		passed, feedback, evRefs, humanAttn, err := runGates(round, gate.PhaseRepair)
		if err != nil {
			return unitOutcome{}, fmt.Errorf("gate pipeline round %d: %w", round, err)
		}
		lastFeedback, lastEvRefs = feedback, evRefs
		if passed {
			out.ContextStats = ctxMgr.Stats()
			return judge(round, out, evRefs, humanAttn)
		}
		history = append(sanitizeHistoryForNextRound(resMessages), agent.Message{
			Role:    agent.RoleUser,
			Content: fmt.Sprintf("Independent verification failed after round %d.\n%s\nPlease fix these issues and re-run go_check.", round, feedback),
		})
	}

	out.Rounds = c.spec.MaxRoundsPerNode
	return all(workflow.StatusFailed,
		fmt.Sprintf("exhausted %d repair rounds; last diagnostics:\n%s", c.spec.MaxRoundsPerNode, lastFeedback),
		lastFeedback), nil
}

// materializeUnitWorkspace restores the editable workspace. Priority (as for a
// single node): this attempt's checkpoint, else the members' active artifacts,
// else a preserved failed/blocked workspace, else the baselines. restoredFrom
// records members restored unchanged from an existing artifact.
func (c *Coordinator) materializeUnitWorkspace(ctx context.Context, u unitRunRequest, runRoot string) (unitWorkspace, map[string]string, error) {
	lead := u.Members[0]
	ws := unitWorkspace{dirs: map[string]string{}}
	if u.Multi {
		ws.root = filepath.Join(runRoot, "work")
		for _, m := range u.Members {
			ws.dirs[m.RepoID] = filepath.Join(ws.root, m.RepoID)
		}
	} else {
		ws.root = filepath.Join(runRoot, "work", lead.RepoID)
		ws.dirs[lead.RepoID] = ws.root
	}
	restoredFrom := map[string]string{}

	restoreWhole := func(art string) (bool, error) {
		if err := c.cas.RestoreToNewDir(ctx, art, ws.root); err != nil {
			return false, fmt.Errorf("restore workspace %s (%s): %w", u.UnitID, art, err)
		}
		for _, d := range ws.dirs {
			if info, err := os.Stat(d); err != nil || !info.IsDir() {
				// Not a snapshot of this unit's layout: discard and fall back.
				_ = os.RemoveAll(ws.root)
				return false, nil
			}
		}
		return true, nil
	}

	if lead.ResumeCP != nil && lead.ResumeCP.WorkspaceCAS != "" {
		ok, err := restoreWhole(lead.ResumeCP.WorkspaceCAS)
		if err != nil || ok {
			return ws, restoredFrom, err
		}
	}
	anyActive := false
	for _, m := range u.Members {
		if m.InitialArtID != "" {
			anyActive = true
		}
	}
	if !anyActive && lead.ResumeWorkspaceCAS != "" {
		ok, err := restoreWhole(lead.ResumeWorkspaceCAS)
		if err != nil || ok {
			return ws, restoredFrom, err
		}
	}
	for _, m := range u.Members {
		dir := ws.dirs[m.RepoID]
		if m.InitialArtID != "" {
			if err := c.cas.RestoreToNewDir(ctx, m.InitialArtID, dir); err != nil {
				return ws, nil, fmt.Errorf("restore target workspace %s (%s): %w", m.RepoID, m.InitialArtID, err)
			}
			restoredFrom[m.RepoID] = m.InitialArtID
			continue
		}
		if err := copyDirTree(m.BaselineDir, dir); err != nil {
			return ws, nil, fmt.Errorf("copy baseline workspace %s: %w", m.RepoID, err)
		}
	}
	return ws, restoredFrom, nil
}

// openUnitTools builds the agent's tool executor. A singleton gets exactly the
// per-repo tools; a unit gets file tools over the unit root plus a go_check
// that builds and tests every member in its own sandbox session (in-unit
// upstreams mounted live, out-of-unit upstreams pinned).
func (c *Coordinator) openUnitTools(ctx context.Context, u unitRunRequest, ws unitWorkspace, upDirs map[string]string, memberUp func(string) map[string]string, runRoot string) (agent.ToolExecutor, []agent.ToolSpec, func(), error) {
	var closers []func()
	closeAll := func() {
		for i := len(closers) - 1; i >= 0; i-- {
			closers[i]()
		}
	}
	openChecker := func(id, dir string, ups map[string]string) (*repotools.Executor, error) {
		sessSpec, cleanup, err := gate.PrepareOverlaySessionSpec(c.backend, gate.OverlaySpec{
			TargetRepoID: id,
			TargetDir:    dir,
			UpstreamDirs: ups,
		}, gate.OverlayOptions{AcceptanceMode: false, GoCacheSeedDir: c.goCacheSeedDir})
		if err != nil {
			return nil, fmt.Errorf("prepare agent session overlay for %s: %w", id, err)
		}
		closers = append(closers, cleanup)
		sess, err := execution.OpenSession(ctx, c.backend, sessSpec)
		if err != nil {
			return nil, fmt.Errorf("open agent sandbox session for %s: %w", id, err)
		}
		closers = append(closers, func() { _ = sess.Close(context.Background()) })
		cacheDir := filepath.Join(runRoot, "local-cache-"+fsSafe(id))
		if err := os.MkdirAll(cacheDir, 0o755); err != nil {
			return nil, err
		}
		cfg := repotools.Config{
			Workspace: dir,
			GoCheck:   &repotools.GoCheckConfig{Backend: c.backend, Session: sess, CacheDir: cacheDir},
		}
		if !u.Multi {
			roMap := make(map[string]string, len(ups))
			for upID, d := range ups {
				roMap["upstream_"+upID] = d
			}
			cfg.ReadOnlyRoots = roMap
			cfg.ProtectedPaths = u.Members[0].ProtectedPaths
		}
		return repotools.New(cfg)
	}

	if !u.Multi {
		id := u.Members[0].RepoID
		ex, err := openChecker(id, ws.dirs[id], upDirs)
		if err != nil {
			closeAll()
			return nil, nil, nil, err
		}
		return ex, ex.Specs(), closeAll, nil
	}

	roMap := make(map[string]string, len(upDirs))
	for upID, d := range upDirs {
		roMap["upstream_"+upID] = d
	}
	var protected []string
	for _, m := range u.Members {
		for _, p := range m.ProtectedPaths {
			protected = append(protected, m.RepoID+"/"+strings.TrimPrefix(p, "/"))
		}
	}
	files, err := repotools.New(repotools.Config{Workspace: ws.root, ReadOnlyRoots: roMap, ProtectedPaths: protected})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("create unit file tools: %w", err)
	}
	ue := &unitToolExecutor{files: files}
	for _, m := range u.Members {
		ex, err := openChecker(m.RepoID, ws.dirs[m.RepoID], memberUp(m.RepoID))
		if err != nil {
			closeAll()
			return nil, nil, nil, err
		}
		ue.checks = append(ue.checks, memberChecker{repoID: m.RepoID, exec: ex})
	}
	specs := files.Specs()
	for _, s := range repotools.Specifications(nil, true) {
		if s.Name == goCheckToolName {
			specs = append(specs, s)
		}
	}
	return ue, specs, closeAll, nil
}

const goCheckToolName = "go_check"

type memberChecker struct {
	repoID string
	exec   *repotools.Executor
}

// unitToolExecutor routes file tools to the unit root and fans go_check out to
// every member repository.
type unitToolExecutor struct {
	files  *repotools.Executor
	checks []memberChecker
}

func (e *unitToolExecutor) Execute(ctx context.Context, call agent.ToolCall) (agent.ToolResult, error) {
	if call.Name != goCheckToolName {
		return e.files.Execute(ctx, call)
	}
	var b strings.Builder
	failed := false
	for _, mc := range e.checks {
		res, err := mc.exec.Execute(ctx, call)
		fmt.Fprintf(&b, "=== %s ===\n%s\n", mc.repoID, strings.TrimSpace(res.Content))
		if err != nil {
			return agent.ToolResult{Content: b.String(), IsError: true}, err
		}
		failed = failed || res.IsError
	}
	return agent.ToolResult{Content: b.String(), IsError: failed}, nil
}

// unitModel builds the lead's model chain: managed(retrying(admitted(bound(raw)))).
func (c *Coordinator) unitModel(ctx context.Context, lead nodeRunRequest, round int, ctxMgr *contextmgr.Manager) (agent.Model, error) {
	rawModel, err := lead.ModelFactory(lead.RepoID, lead.Attempt)
	if err != nil {
		return nil, fmt.Errorf("create model for %s: %w", lead.RepoID, err)
	}
	var boundModel agent.Model = rawModel
	if ledger, err := c.ensureBudgetLedger(); err != nil {
		return nil, fmt.Errorf("init budget ledger: %w", err)
	} else if ledger != nil {
		gen := len(ledger.Snapshot().RecoveryIDs) + 1
		runID := fmt.Sprintf("%s-a%d-r%d-g%d", lead.RepoID, lead.Attempt, round, gen)
		bm, err := budget.NewModel(ledger, lead.RepoID, runID, rawModel)
		if err != nil {
			return nil, fmt.Errorf("bind budget model (%s): %w", runID, err)
		}
		boundModel = bm
	}
	// Every provider request (including each transport retry) is durably
	// admitted against the ChangeSet-wide call pool before it is sent; a unit's
	// calls are charged to its lead.
	repoID, attempt := lead.RepoID, lead.Attempt
	admitted := &admittedModel{
		admit: func(ctx context.Context) error { return c.admitModelCall(ctx, repoID, attempt) },
		inner: boundModel,
	}
	retrying := &retryingTransportModel{inner: admitted, maxRetries: 2}
	return &contextmgr.ManagedModel{Manager: ctxMgr, Inner: retrying}, nil
}

// checkpointUnit snapshots the whole editable workspace and continuation onto
// the lead node.
func (c *Coordinator) checkpointUnit(ctx context.Context, lead nodeRunRequest, round int, root string, cont agent.Continuation, ctxMgr *contextmgr.Manager) error {
	wsCAS, err := c.cas.PutWorkspace(ctx, root)
	if err != nil {
		return fmt.Errorf("checkpoint workspace CAS: %w", err)
	}
	contBytes, err := json.Marshal(cont)
	if err != nil {
		return err
	}
	contCAS, err := c.cas.PutBlob(ctx, contBytes)
	if err != nil {
		return fmt.Errorf("checkpoint continuation CAS: %w", err)
	}
	compCAS := ""
	if activeCP := ctxMgr.ActiveCheckpoint(); activeCP != nil {
		if rawCP, err := json.Marshal(activeCP); err == nil {
			compCAS, _ = c.cas.PutBlob(ctx, rawCP)
		}
	}
	return c.appendEvent(ctx, workflow.EventNodeCheckpointed, workflow.NodeCheckpointedPayload{
		RepoID:          lead.RepoID,
		Attempt:         lead.Attempt,
		Round:           round,
		Phase:           string(cont.Phase),
		WorkspaceCAS:    wsCAS,
		ContinuationCAS: contCAS,
		CompactionCAS:   compCAS,
	})
}

// unitGateFailedAt reports whether the gates of round cpRound of this attempt
// were recorded as failed for any member (with the failing diagnostics).
func unitGateFailedAt(u unitRunRequest, cpRound int) (bool, string) {
	var fb []string
	for _, m := range u.Members {
		g := m.LastGate
		if g != nil && g.Attempt == m.Attempt && g.Round >= cpRound && !g.Passed {
			if u.Multi {
				fb = append(fb, fmt.Sprintf("[%s]\n%s", m.RepoID, g.Feedback))
			} else {
				fb = append(fb, g.Feedback)
			}
		}
	}
	return len(fb) > 0, strings.Join(fb, "\n\n")
}

func unitReviewFeedback(u unitRunRequest) string {
	var parts []string
	for _, m := range u.Members {
		fb := strings.TrimSpace(m.ReviewFeedback)
		if fb == "" {
			continue
		}
		if u.Multi {
			fb = fmt.Sprintf("[%s] %s", m.RepoID, fb)
		}
		if !slices.Contains(parts, fb) {
			parts = append(parts, fb)
		}
	}
	return strings.Join(parts, "\n")
}

// gatesForPhase selects a member's acceptance pipeline for a given phase.
// When vc is nil, legacy default behavior is preserved verbatim.
func gatesForPhase(m nodeRunRequest, vc *VerificationConfig, phase gate.EvalPhase) []gate.Gate {
	if m.Speculative {
		return gate.SpeculativeGates()
	}
	if vc == nil {
		return nil
	}
	return gate.GatesForOptions(gate.PipelineGateOptions{
		IncludeFrozen:            len(m.FrozenTests) > 0,
		JudgeOnlyFrozen:          vc.JudgeOnlyFrozenTests,
		Phase:                    phase,
		EnableTestEditGate:       vc.EnableTestEditGate,
		CheckMutationSensitivity: vc.CheckMutationSensitivity,
		EnableLeakScanGate:       vc.EnableLeakScanGate,
	})
}

func onlyHumanReviewGatesFailed(failed []string) bool {
	if len(failed) == 0 {
		return false
	}
	for _, g := range failed {
		if g != gate.GateTestEdit && g != gate.GateLeakScan {
			return false
		}
	}
	return true
}

func unitSpecBasis(u unitRunRequest) map[string]workflow.SpecPin {
	out := map[string]workflow.SpecPin{}
	for _, m := range u.Members {
		for k, v := range m.SpecBasis {
			out[k] = v
		}
	}
	return out
}

func quoteAll(ids []string) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = fmt.Sprintf("%q", id)
	}
	return out
}

func fsSafe(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '/' || r == ':' || r == '\\' || r == '*' {
			return '_'
		}
		return r
	}, s)
}
