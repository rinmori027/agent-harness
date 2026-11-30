// Package stepresume binds production agent continuations to durable workspace,
// budget and resource evidence. It assumes a trusted, cooperating local host;
// credentials and model authorization remain the caller's responsibility.
package stepresume

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"time"

	"github.com/secacy/agent-harness/internal/agent"
	"github.com/secacy/agent-harness/internal/budget"
	"github.com/secacy/agent-harness/internal/runlimit"
	"github.com/secacy/agent-harness/internal/trace"
	"github.com/secacy/agent-harness/internal/writer"
)

var ErrUnsafeResume = errors.New("step resume cannot be proved safe")

type Effect string

const (
	ReadOnly       Effect = "read_only"
	WorkspaceWrite Effect = "workspace_write"
	External       Effect = "external"
)

// ResourceCheck runs under the session writer lock. Evidence must identify the
// bound resource scope and establish quiescence now, not from a prior report.
type ResourceEvidence struct {
	Scope     string    `json:"scope"`
	Quiescent bool      `json:"quiescent"`
	CheckedAt time.Time `json:"checked_at"`
}

type Event struct {
	// Kind is checkpoint_/head_ followed by partial, staged (file synced),
	// published (name visible), or durable (parent synced). checkpoint_committed
	// additionally means that the complete head publication returned success.
	Kind       string
	Generation int
	Sequence   int
}

type Config struct {
	Directory string
	Workspace string
	// BindingSHA256 authenticates host inputs, source/config versions, read-only
	// roots and backend/tool configuration not represented in Loop's wire tools.
	BindingSHA256  string
	ResourceScope  string
	CheckResources func(context.Context) (ResourceEvidence, error)
	// RetryExternal returns a durable host idempotency proof bound to the exact
	// call. Its executor must actually enforce that key; absence blocks recovery.
	RetryExternal func(context.Context, agent.ToolCall) (string, error)
	Effects       map[string]Effect
	Loop          agent.Loop
	Profile       budget.Profile
	BudgetLimits  budget.Limits
	Deadline      time.Time
	Observe       func(Event)
	// Store overrides the default FileCheckpointStore when non-nil.
	Store CheckpointStore
}

type identity struct {
	Version          int                    `json:"version"`
	Directory        string                 `json:"directory"`
	Workspace        string                 `json:"workspace"`
	BindingSHA256    string                 `json:"binding_sha256"`
	ResourceScope    string                 `json:"resource_scope"`
	Effects          map[string]Effect      `json:"effects"`
	ModelName        string                 `json:"model_name"`
	Tools            []agent.ToolSpec       `json:"tools"`
	Limits           agent.Limits           `json:"limits"`
	CompletionPolicy agent.CompletionPolicy `json:"completion_policy"`
	Profile          budget.Profile         `json:"profile"`
	BudgetLimits     budget.Limits          `json:"budget_limits"`
	Deadline         time.Time              `json:"deadline"`
}

type checkpoint = Checkpoint

type head = Head

type activation struct {
	Version            int              `json:"version"`
	Generation         int              `json:"generation"`
	CreatedAt          time.Time        `json:"created_at"`
	IdentitySHA256     string           `json:"identity_sha256"`
	CheckpointSHA256   string           `json:"checkpoint_sha256"`
	SourceBudgetSHA256 string           `json:"source_budget_sha256"`
	Seed               budget.Snapshot  `json:"seed"`
	Resources          ResourceEvidence `json:"resources"`
	Resolution         string           `json:"resolution"`
	IdempotencyProof   string           `json:"idempotency_proof,omitempty"`
	SourceResultSHA256 string           `json:"source_result_sha256,omitempty"`
}

type receipt struct {
	Version          int             `json:"version"`
	Generation       int             `json:"generation"`
	IdentitySHA256   string          `json:"identity_sha256"`
	CheckpointSHA256 string          `json:"checkpoint_sha256"`
	Result           agent.Result    `json:"result"`
	Error            string          `json:"error,omitempty"`
	Budget           budget.Snapshot `json:"budget"`
}

type session struct {
	config     Config
	id         identity
	lease      *writer.Lease
	store      CheckpointStore
	generation int
	last       checkpoint
	lastSHA    string
	ledger     *budget.Ledger
}

func (s *session) checkpointStore() CheckpointStore {
	if s.store != nil {
		return s.store
	}
	return NewFileCheckpointStore(s.config.Directory)
}

var sha256Pattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

func normalize(c Config) (Config, identity, error) {
	var id identity
	if c.Directory == "" || c.Workspace == "" || !sha256Pattern.MatchString(c.BindingSHA256) || c.ResourceScope == "" || c.CheckResources == nil || c.Loop.Checkpoint != nil || c.Loop.Model == nil || c.Loop.Executor == nil || c.Loop.ModelName != c.Profile.Model || c.Profile.Validate() != nil || c.BudgetLimits.MaxCalls < 1 || c.BudgetLimits.MaxTokens < 1 || c.Deadline.IsZero() {
		return c, id, errors.New("complete step session configuration is required")
	}
	var err error
	c.Directory, err = canonicalLocation(c.Directory)
	if err != nil {
		return c, id, err
	}
	c.Workspace, err = canonicalLocation(c.Workspace)
	if err != nil {
		return c, id, err
	}
	for _, pair := range [][2]string{{c.Directory, c.Workspace}, {c.Workspace, c.Directory}} {
		rel, e := filepath.Rel(pair[0], pair[1])
		if e != nil || rel == "." || rel != ".." && !startsParent(rel) {
			return c, id, errors.New("session and workspace must not overlap")
		}
	}
	for _, t := range c.Loop.Tools {
		switch c.Effects[t.Name] {
		case ReadOnly, WorkspaceWrite, External:
		default:
			return c, id, fmt.Errorf("tool %s needs an explicit effect class", t.Name)
		}
	}
	if len(c.Effects) != len(c.Loop.Tools) {
		return c, id, errors.New("effects must match advertised tools exactly")
	}
	c.Profile.VerifiedAt = c.Profile.VerifiedAt.UTC()
	c.Deadline = c.Deadline.UTC()
	id = identity{1, c.Directory, c.Workspace, c.BindingSHA256, c.ResourceScope, c.Effects, c.Loop.ModelName, c.Loop.Tools, c.Loop.Limits, c.Loop.CompletionPolicy, c.Profile, c.BudgetLimits, c.Deadline}
	return c, id, nil
}

func startsParent(p string) bool { return len(p) >= 3 && p[:3] == ".."+string(filepath.Separator) }

// Existing parent aliases must be resolved before comparing ownership bounds.
// The last component must itself be a real directory, or not exist yet.
func canonicalLocation(p string) (string, error) {
	a, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(a))
	if err != nil {
		return "", err
	}
	a = filepath.Join(parent, filepath.Base(a))
	if info, e := os.Lstat(a); e == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("session/workspace must be a real directory")
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return "", e
	}
	return a, nil
}

func campaignID(id identity) string { return "step-" + digest(id)[:32] }

func (s *session) path(parts ...string) string {
	return filepath.Join(append([]string{s.config.Directory}, parts...)...)
}
func (s *session) genPath(g int, parts ...string) string {
	return s.path(append([]string{"generations", fmt.Sprintf("%06d", g)}, parts...)...)
}
func (s *session) event(kind string, seq int) {
	if s.config.Observe != nil {
		s.config.Observe(Event{kind, s.generation, seq})
	}
}

func (s *session) resources(ctx context.Context) (ResourceEvidence, error) {
	if err := s.lease.Verify(); err != nil {
		return ResourceEvidence{}, err
	}
	start := time.Now()
	e, err := s.config.CheckResources(ctx)
	if err != nil || e.Scope != s.id.ResourceScope || !e.Quiescent || e.CheckedAt.Before(start) || e.CheckedAt.After(time.Now()) {
		return e, errors.Join(ErrUnsafeResume, errors.New("fresh resource quiescence evidence required"), err)
	}
	return e, nil
}

// Start exclusively creates a session and its first ledger. The caller supplies
// an existing workspace and holds no asynchronous writers to it. A failed partial
// creation is evidence, not a directory that Start may overwrite.
func Start(ctx context.Context, c Config, initial []agent.Message) (agent.Result, error) {
	c, id, err := normalize(c)
	if err != nil {
		return agent.Result{}, err
	}
	if err = ctx.Err(); err != nil {
		return agent.Result{}, err
	}
	ctx, cancel := runlimit.WithDeadline(ctx, id.Deadline)
	defer cancel()
	if !id.Deadline.After(time.Now()) {
		return agent.Result{}, context.DeadlineExceeded
	}
	if _, err = Capture(ctx, c.Workspace); err != nil {
		return agent.Result{}, err
	}
	if err = mkdir(c.Directory); err != nil {
		return agent.Result{}, err
	}
	l, err := writer.Create(c.Directory)
	if err != nil {
		return agent.Result{}, err
	}
	defer l.Close()
	s := session{config: c, id: id, lease: l, store: c.Store, generation: 1}
	e, err := s.resources(ctx)
	if err != nil {
		return agent.Result{}, err
	}
	if err = publish(s.path("session.json"), id, false, nil); err != nil {
		return agent.Result{}, err
	}
	if err = s.checkpointStore().Init(); err != nil {
		return agent.Result{}, err
	}
	for _, dir := range []string{s.path("generations"), s.genPath(1)} {
		if err = mkdir(dir); err != nil {
			return agent.Result{}, err
		}
	}
	a := activation{Version: 1, Generation: 1, CreatedAt: time.Now().UTC(), IdentitySHA256: digest(id), Resources: e, Resolution: "initial"}
	if err = publish(s.genPath(1, "activation.json"), a, false, nil); err != nil {
		return agent.Result{}, err
	}
	s.ledger, err = budget.Create(budget.Config{Directory: s.genPath(1, "budget"), CampaignID: campaignID(id), Profile: id.Profile, Limits: id.BudgetLimits, Targets: map[string]budget.Limits{"task": id.BudgetLimits}})
	if err != nil {
		return agent.Result{}, err
	}
	return s.run(ctx, nil, initial)
}

// Resume rechecks live resources under the original writer lock and uses the
// latest generation's disk ledger. It never restores budget from an older step.
// Completed session receipts are read-only reentries, including failure receipts.
func Resume(ctx context.Context, c Config) (agent.Result, error) {
	return resume(ctx, c, false)
}

// RetryModelFailure is an explicit new-spending action for an authenticated
// returned transport failure. Ordinary Resume remains a read-only terminal
// reentry. Historical untyped errors are not guessed from their message text.
func RetryModelFailure(ctx context.Context, c Config) (agent.Result, error) {
	return resume(ctx, c, true)
}

func resume(ctx context.Context, c Config, retryModel bool) (agent.Result, error) {
	c, id, err := normalize(c)
	if err != nil {
		return agent.Result{}, err
	}
	if retryModel && !id.Deadline.After(time.Now()) {
		return agent.Result{}, context.DeadlineExceeded
	}
	controlDeadline := id.Deadline
	if !controlDeadline.After(time.Now()) {
		controlDeadline = time.Now().Add(30 * time.Second)
	}
	ctx, cancel := runlimit.WithDeadline(ctx, controlDeadline)
	defer cancel()
	l, err := writer.Open(c.Directory)
	if err != nil {
		return agent.Result{}, err
	}
	defer l.Close()
	s := session{config: c, id: id, lease: l, store: c.Store}
	var stored identity
	if err = readRecord(s.path("session.json"), &stored); err != nil {
		return agent.Result{}, err
	}
	if digest(stored) != digest(id) {
		return agent.Result{}, errors.Join(ErrUnsafeResume, errors.New("session configuration changed"))
	}
	entries, err := os.ReadDir(s.path("generations"))
	if err != nil || len(entries) == 0 {
		return agent.Result{}, errors.Join(ErrUnsafeResume, err)
	}
	for i, entry := range entries {
		if !entry.IsDir() || entry.Name() != fmt.Sprintf("%06d", i+1) {
			return agent.Result{}, errors.Join(ErrUnsafeResume, errors.New("invalid generation sequence"))
		}
	}
	s.generation = len(entries)
	// Reentry still checks live resources under the writer lock. A host may
	// explicitly request exact owned cleanup here even when a result receipt
	// already exists; the agent and its budget are never reactivated for that.
	e, err := s.resources(ctx)
	if err != nil {
		return agent.Result{}, err
	}
	sourceResultSHA := ""
	var latest receipt
	if err = readRecord(s.genPath(s.generation, "result.json"), &latest); err == nil {
		if latest.Version != 1 || latest.Generation != s.generation || latest.IdentitySHA256 != digest(id) || budget.ValidateSnapshot(latest.Budget) != nil {
			return agent.Result{}, ErrUnsafeResume
		}
		var disk budget.Snapshot
		if err = readRecord(s.genPath(s.generation, "budget", "budget.json"), &disk); err != nil {
			return agent.Result{}, err
		}
		if digest(disk) != digest(latest.Budget) {
			return agent.Result{}, ErrUnsafeResume
		}
		if err = s.loadCheckpoint(); err != nil {
			return agent.Result{}, err
		}
		if latest.CheckpointSHA256 != s.checkpointSHA() {
			return agent.Result{}, ErrUnsafeResume
		}
		if err = extendsBudget(s.last.Budget, disk, id); err != nil {
			return agent.Result{}, err
		}
		if err = s.validateGenerations(disk); err != nil {
			return agent.Result{}, err
		}
		if latest.Error == "" && (s.last.Continuation.Phase != agent.PhaseDone || digest(s.last.Continuation.Result) != digest(latest.Result)) {
			return agent.Result{}, ErrUnsafeResume
		}
		if !retryModel {
			if latest.Error != "" {
				return latest.Result, fmt.Errorf("recorded session failure: %s", latest.Error)
			}
			return latest.Result, nil
		}
		if s.last.Continuation.Failure == nil || latest.Error != s.last.Continuation.Failure.Message || digest(latest.Result) != digest(s.last.Continuation.Result) {
			return agent.Result{}, errors.Join(ErrUnsafeResume, errors.New("failed receipt does not match terminal checkpoint"))
		}
		if _, err = agent.ResolveModelFailure(s.last.Continuation); err != nil {
			return agent.Result{}, errors.Join(ErrUnsafeResume, err)
		}
		sourceResultSHA = digest(latest)
	} else if !errors.Is(err, os.ErrNotExist) {
		return agent.Result{}, err
	} else if retryModel {
		return agent.Result{}, errors.Join(ErrUnsafeResume, errors.New("explicit model retry requires a complete failed receipt"))
	}
	if err = ctx.Err(); err != nil {
		return agent.Result{}, err
	}
	if !id.Deadline.After(time.Now()) {
		return agent.Result{}, context.DeadlineExceeded
	}
	if err = s.loadCheckpoint(); err != nil {
		return agent.Result{}, err
	}
	var current budget.Snapshot
	if err = readRecord(s.genPath(s.generation, "budget", "budget.json"), &current); err != nil {
		return agent.Result{}, err
	}
	if err = extendsBudget(s.last.Budget, current, id); err != nil {
		return agent.Result{}, err
	}
	if err = s.validateGenerations(current); err != nil {
		return agent.Result{}, err
	}
	state := s.last.Continuation
	resolution, proof := "continue", ""
	if retryModel {
		if err = s.last.Workspace.Matches(ctx, id.Workspace); err == nil {
			state, err = agent.ResolveModelFailure(state)
		}
		resolution = "retry_returned_model_transport"
	} else {
		switch state.Phase {
		case agent.PhaseModelInFlight:
			if err = s.last.Workspace.Matches(ctx, id.Workspace); err == nil {
				state, err = agent.ResolveModelInterruption(state)
			}
			resolution = "model_request_unknown_new_attempt"
		case agent.PhaseToolInFlight:
			call := state.Pending[state.NextTool]
			switch id.Effects[call.Name] {
			case ReadOnly:
				err = s.last.Workspace.Matches(ctx, id.Workspace)
				resolution = "retry_read_only"
			case WorkspaceWrite:
				err = s.last.Workspace.Restore(ctx, id.Workspace)
				resolution = "restore_workspace_before_retry"
			case External:
				if c.RetryExternal == nil {
					err = errors.New("external tool has no idempotency proof")
				} else {
					proof, err = c.RetryExternal(ctx, call)
					if err == nil && proof == "" {
						err = errors.New("empty external idempotency proof")
					}
				}
				if err == nil {
					err = s.last.Workspace.Matches(ctx, id.Workspace)
				}
				resolution = "retry_external_with_host_proof"
			default:
				// Unknown tool calls are rejected by Loop without executing anything.
				err = s.last.Workspace.Matches(ctx, id.Workspace)
				resolution = "retry_unknown_tool_rejection"
			}
			if err == nil {
				state, err = agent.ResolveToolInterruption(state)
			}
		default:
			err = s.last.Workspace.Matches(ctx, id.Workspace)
		}
	}
	if err != nil {
		return agent.Result{}, errors.Join(ErrUnsafeResume, err)
	}
	// A terminal checkpoint may outlive its writer before the result receipt
	// was published. Materialize that receipt without activating a new ledger,
	// binding a new run, or fabricating missing ends in the interrupted trace.
	if state.Phase == agent.PhaseDone {
		r := receipt{Version: 1, Generation: s.generation, IdentitySHA256: digest(id), CheckpointSHA256: s.checkpointSHA(), Result: state.Result, Budget: current}
		var terminalErr error
		if state.Failure != nil {
			terminalErr = state.Failure
			r.Error = terminalErr.Error()
		}
		writeErr := publish(s.genPath(s.generation, "result.json"), r, false, nil)
		return state.Result, errors.Join(terminalErr, writeErr)
	}
	at := time.Now().UTC()
	seed, err := budget.RecoverSnapshot(current, fmt.Sprintf("resume-%06d", s.generation+1), at)
	if err != nil {
		return agent.Result{}, err
	}
	s.generation++
	if err = mkdir(s.genPath(s.generation)); err != nil {
		return agent.Result{}, err
	}
	a := activation{Version: 1, Generation: s.generation, CreatedAt: at, IdentitySHA256: digest(id), CheckpointSHA256: s.checkpointSHA(), SourceBudgetSHA256: digest(current), Seed: seed, Resources: e, Resolution: resolution, IdempotencyProof: proof, SourceResultSHA256: sourceResultSHA}
	if err = publish(s.genPath(s.generation, "activation.json"), a, false, nil); err != nil {
		return agent.Result{}, err
	}
	s.ledger, err = budget.Activate(s.genPath(s.generation, "budget"), seed, id.Deadline)
	if err != nil {
		return agent.Result{}, err
	}
	return s.run(ctx, &state, nil)
}

// Each activation pins the exact previous disk ledger and its deterministic
// conversion. The active ledger must extend that seed even if the generation
// dies before publishing its first checkpoint.
func (s *session) validateGenerations(current budget.Snapshot) error {
	for g := 1; g <= s.generation; g++ {
		var a activation
		if err := readRecord(s.genPath(g, "activation.json"), &a); err != nil {
			return err
		}
		if a.Version != 1 || a.Generation != g || a.IdentitySHA256 != digest(s.id) || a.CreatedAt.IsZero() || a.Resources.Scope != s.id.ResourceScope || !a.Resources.Quiescent {
			return ErrUnsafeResume
		}
		active := current
		if g < s.generation {
			if err := readRecord(s.genPath(g, "budget", "budget.json"), &active); err != nil {
				return err
			}
		}
		if budget.ValidateSnapshot(active) != nil || len(active.RecoveryIDs) != g-1 || active.CampaignID != campaignID(s.id) {
			return ErrUnsafeResume
		}
		for i, rid := range active.RecoveryIDs {
			if rid != fmt.Sprintf("resume-%06d", i+2) {
				return ErrUnsafeResume
			}
		}
		if run := active.Targets["task"].RunID; run != "" && run != fmt.Sprintf("run-%06d", g) {
			return ErrUnsafeResume
		}
		if g == 1 {
			if a.Resolution != "initial" || a.CheckpointSHA256 != "" || a.SourceBudgetSHA256 != "" {
				return ErrUnsafeResume
			}
			continue
		}
		var source budget.Snapshot
		if err := readRecord(s.genPath(g-1, "budget", "budget.json"), &source); err != nil {
			return err
		}
		if digest(source) != a.SourceBudgetSHA256 {
			return ErrUnsafeResume
		}
		seed, err := budget.RecoverSnapshot(source, fmt.Sprintf("resume-%06d", g), a.CreatedAt)
		if err != nil || digest(seed) != digest(a.Seed) {
			return errors.Join(ErrUnsafeResume, err)
		}
		cp, err := s.checkpointStore().LoadCheckpoint(context.Background(), a.CheckpointSHA256)
		if err != nil {
			return err
		}
		if _, isCAS := s.checkpointStore().(ChainVerifier); (!isCAS && digest(cp) != a.CheckpointSHA256) || cp.IdentitySHA256 != digest(s.id) || cp.Generation >= g || agent.ValidateContinuation(cp.Continuation) != nil {
			return ErrUnsafeResume
		}
		if a.Resolution == "retry_returned_model_transport" {
			var failed receipt
			if err = readRecord(s.genPath(g-1, "result.json"), &failed); err != nil {
				return err
			}
			if a.SourceResultSHA256 == "" || digest(failed) != a.SourceResultSHA256 || failed.Version != 1 || failed.Generation != g-1 ||
				failed.IdentitySHA256 != digest(s.id) || failed.CheckpointSHA256 != a.CheckpointSHA256 || digest(failed.Budget) != digest(source) ||
				cp.Continuation.Failure == nil || failed.Error != cp.Continuation.Failure.Message || digest(failed.Result) != digest(cp.Continuation.Result) {
				return ErrUnsafeResume
			}
			if _, err = agent.ResolveModelFailure(cp.Continuation); err != nil {
				return errors.Join(ErrUnsafeResume, err)
			}
		} else {
			// A normal interrupted activation cannot originate from a completed
			// failure, nor bypass an existing terminal receipt by relabeling resolution.
			if a.SourceResultSHA256 != "" || cp.Continuation.Phase == agent.PhaseDone {
				return ErrUnsafeResume
			}
			if _, err := os.Lstat(s.genPath(g-1, "result.json")); !errors.Is(err, os.ErrNotExist) {
				return errors.Join(ErrUnsafeResume, err)
			}
		}
		if err = extendsBudget(cp.Budget, source, s.id); err != nil {
			return err
		}
		if err = extendsBudget(a.Seed, active, s.id); err != nil {
			return err
		}
		for _, call := range active.Calls[len(a.Seed.Calls):] {
			if call.RunID != fmt.Sprintf("run-%06d", g) {
				return ErrUnsafeResume
			}
		}
	}
	return nil
}

func extendsBudget(anchor, current budget.Snapshot, id identity) error {
	if budget.ValidateSnapshot(anchor) != nil || budget.ValidateSnapshot(current) != nil || current.HaltReason != "" || current.Revision < anchor.Revision || !reflect.DeepEqual(current.Profile, id.Profile) || current.Limits != id.BudgetLimits || current.CampaignID != campaignID(id) || current.CampaignID != anchor.CampaignID || len(current.Targets) != 1 || current.Targets["task"].Limits != id.BudgetLimits || len(current.Calls) < len(anchor.Calls) {
		return errors.Join(ErrUnsafeResume, errors.New("latest budget does not extend checkpoint"))
	}
	if len(current.RecoveryIDs) < len(anchor.RecoveryIDs) {
		return ErrUnsafeResume
	}
	for i, id := range anchor.RecoveryIDs {
		if current.RecoveryIDs[i] != id {
			return ErrUnsafeResume
		}
	}
	for i, old := range anchor.Calls {
		now := current.Calls[i]
		if old.State == budget.StateReserved {
			// Settlement and interrupted->unknown conversion may advance after the
			// checkpoint, but the admission identity and original reserve cannot.
			if old.ID != now.ID || old.TargetID != now.TargetID || old.RunID != now.RunID || old.InputSHA256 != now.InputSHA256 || old.ReservedTokens != now.ReservedTokens || !old.CreatedAt.Equal(now.CreatedAt) {
				return ErrUnsafeResume
			}
		} else if !reflect.DeepEqual(old, now) {
			return ErrUnsafeResume
		}
	}
	return nil
}

func (s *session) checkpointSHA() string {
	if s.lastSHA != "" {
		return s.lastSHA
	}
	return digest(s.last)
}

func (s *session) loadCheckpoint() error {
	store := s.checkpointStore()
	if v, ok := store.(ChainVerifier); ok {
		h, cp, _, err := v.VerifyChain(context.Background())
		if err != nil {
			return err
		}
		if cp.Version != 1 || cp.Sequence != h.Sequence || cp.Generation < 1 || cp.Generation > s.generation || cp.IdentitySHA256 != digest(s.id) {
			return ErrUnsafeResume
		}
		s.last = cp
		s.lastSHA = h.SHA256
		return nil
	}
	h, err := store.LoadHead(context.Background())
	if err != nil {
		return errors.Join(ErrUnsafeResume, err)
	}
	if h.Version != 1 || h.Sequence < 1 || !sha256Pattern.MatchString(h.SHA256) {
		return ErrUnsafeResume
	}
	sha := h.SHA256
	for i := h.Sequence; i >= 1; i-- {
		c, err := store.LoadCheckpoint(context.Background(), sha)
		if err != nil {
			return err
		}
		if c.Version != 1 || c.Sequence != i || c.Generation < 1 || c.Generation > s.generation || digest(c) != sha || c.IdentitySHA256 != digest(s.id) || agent.ValidateContinuation(c.Continuation) != nil || c.Workspace.Validate() != nil || budget.ValidateSnapshot(c.Budget) != nil {
			return ErrUnsafeResume
		}
		sha = c.Previous
		if i == h.Sequence {
			s.last = c
			s.lastSHA = h.SHA256
		}
	}
	if sha != "" {
		return ErrUnsafeResume
	}
	return nil
}

func (s *session) save(ctx context.Context, c agent.Continuation) error {
	if err := s.lease.Verify(); err != nil {
		return err
	}
	t, err := Capture(ctx, s.id.Workspace)
	if err != nil {
		return err
	}
	next := checkpoint{1, s.last.Sequence + 1, s.generation, "", digest(s.id), c, t, s.ledger.Snapshot()}
	if s.last.Sequence != 0 {
		next.Previous = s.checkpointSHA()
	}
	if err = agent.ValidateContinuation(c); err != nil {
		return err
	}
	if err = budget.ValidateSnapshot(next.Budget); err != nil {
		return err
	}
	h, err := s.checkpointStore().Commit(ctx, next, func(kind string) { s.event(kind, next.Sequence) })
	if err != nil {
		return err
	}
	s.last = next
	s.lastSHA = h.SHA256
	s.event("checkpoint_committed", next.Sequence)
	return nil
}

func (s *session) run(parent context.Context, state *agent.Continuation, initial []agent.Message) (agent.Result, error) {
	ctx, cancel := runlimit.WithDeadline(parent, s.id.Deadline)
	defer cancel()
	loop := s.config.Loop
	wrapped, err := budget.NewModel(s.ledger, "task", fmt.Sprintf("run-%06d", s.generation), loop.Model)
	if err != nil {
		return agent.Result{}, err
	}
	loop.Model = wrapped
	loop.Checkpoint = s.save
	var recorder *trace.Recorder
	if _, isCAS := s.checkpointStore().(*JournalCASStore); isCAS {
		recorder, err = trace.NewBuffered(s.genPath(s.generation, "trace.jsonl"), fmt.Sprintf("run-%06d", s.generation))
	} else {
		recorder, err = trace.New(s.genPath(s.generation, "trace.jsonl"), fmt.Sprintf("run-%06d", s.generation))
	}
	if err != nil {
		return agent.Result{}, err
	}
	ctx = trace.Context(ctx, recorder)
	ctx, span, err := trace.Start(ctx, "step_session", struct {
		Generation     int    `json:"generation"`
		IdentitySHA256 string `json:"identity_sha256"`
	}{s.generation, digest(s.id)})
	if err != nil {
		return agent.Result{}, errors.Join(err, recorder.Close())
	}
	if err = publish(s.genPath(s.generation, "started.json"), struct {
		Version        int    `json:"version"`
		IdentitySHA256 string `json:"identity_sha256"`
	}{1, digest(s.id)}, false, nil); err != nil {
		return agent.Result{}, errors.Join(err, span.End(nil, err), recorder.Close())
	}
	var result agent.Result
	if state == nil {
		result, err = loop.Run(ctx, initial)
	} else {
		result, err = loop.Resume(ctx, *state)
	}
	err = errors.Join(err, span.End(result, trace.Categorize(err, "step_resume")), recorder.Close())
	r := receipt{Version: 1, Generation: s.generation, IdentitySHA256: digest(s.id), CheckpointSHA256: s.checkpointSHA(), Result: result, Budget: s.ledger.Snapshot()}
	if err != nil {
		r.Error = err.Error()
	}
	// A structured return is terminal; only a genuinely interrupted process has
	// no result receipt. A later Resume never retries a recorded failed run.
	writeErr := publish(s.genPath(s.generation, "result.json"), r, false, nil)
	return result, errors.Join(err, writeErr)
}
