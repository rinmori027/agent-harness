package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"
)

// RepoArtifactRow persists an immutable verified RepoArtifact in MySQL so any
// worker process sharing the local CAS can materialize or inspect it.
type RepoArtifactRow struct {
	ID                string
	ChangeSetID       string
	RepoID            string
	BaseCommit        string
	TreeSnapshotSHA   string
	ExportedAPIJSON   string
	MigrationContract string
	VerificationMode  string
	MaterializedDir   string
	CreatedAt         time.Time
}

// SessionEventRow is one epoch-fenced, hash-chained step record persisted for
// step-level crash recovery of a RepoNode across OS processes.
type SessionEventRow struct {
	ID           int64
	ChangeSetID  string
	RepoID       string
	Seq          int
	Epoch        int64
	Kind         string
	SnapshotHash string
	PayloadJSON  string
	PrevHash     string
	EventHash    string
	CommittedAt  time.Time
}

// ClaimedRepoNodeRow is returned by ClaimRepoNode when a worker acquires an
// epoch-fenced MySQL lease on a repo node.
type ClaimedRepoNodeRow struct {
	ChangeSetID     string
	RepoID          string
	Epoch           int64
	WorkerID        string
	PriorState      string
	LastSeq         int
	LastSnapshotSHA string
	PinnedUpstreams map[string]string
	ExpiresAt       time.Time
}

// ComputeSessionEventHash computes the canonical SHA-256 hash linking session_events.
func ComputeSessionEventHash(csID, repoID string, seq int, kind, snapshotHash, prevHash, payloadJSON string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "se-v1|%s|%s|%d|%s|%s|%s|%s", csID, repoID, seq, kind, snapshotHash, prevHash, payloadJSON)
	return hex.EncodeToString(h.Sum(nil))
}

// EnsureChangeSet inserts a ChangeSet row if it does not already exist (idempotent
// for multi-process workers joining the same ChangeSet).
func (s *Store) EnsureChangeSet(ctx context.Context, cs ChangeSetRow) error {
	if cs.ID == "" {
		return errors.New("changeset id is required")
	}
	if cs.Status == "" {
		cs.Status = "running"
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT IGNORE INTO changesets (id, spec_sha256, title, status, budget_limit_micros)
		 VALUES (?, ?, ?, ?, ?)`,
		cs.ID, cs.SpecSHA256, cs.Title, cs.Status, cs.BudgetLimitMicros,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	return nil
}

// UpdateChangeSetStatus updates changesets.status.
func (s *Store) UpdateChangeSetStatus(ctx context.Context, csID, status string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE changesets SET status = ? WHERE id = ?`, status, csID)
	if err != nil {
		s.observeMySQLErr(err)
	}
	return err
}

// EnsureRepoNode inserts a repo_nodes row if not already present (preserving
// live state/epoch when another worker process joins an in-flight ChangeSet).
func (s *Store) EnsureRepoNode(ctx context.Context, n RepoNodeRow) error {
	if n.ChangeSetID == "" || n.RepoID == "" {
		return errors.New("changeset_id and repo_id are required")
	}
	if n.State == "" {
		n.State = "pending"
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT IGNORE INTO repo_nodes (changeset_id, repo_id, module_path, mode, state, epoch, base_commit, active_artifact_id, budget_limit_micros)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		n.ChangeSetID, n.RepoID, n.ModulePath, n.Mode, n.State, n.Epoch, n.BaseCommit, n.ActiveArtifactID, n.BudgetLimitMicros,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	return nil
}

// SaveRepoArtifact persists an immutable RepoArtifact row idempotently.
func (s *Store) SaveRepoArtifact(ctx context.Context, a RepoArtifactRow) error {
	if a.ID == "" || a.ChangeSetID == "" || a.RepoID == "" {
		return errors.New("artifact id, changeset_id, and repo_id are required")
	}
	if a.VerificationMode == "" {
		a.VerificationMode = "gowork_overlay"
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT IGNORE INTO repo_artifacts (id, changeset_id, repo_id, base_commit, tree_snapshot_sha, exported_api_json, migration_contract, verification_mode, materialized_dir)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		a.ID, a.ChangeSetID, a.RepoID, a.BaseCommit, a.TreeSnapshotSHA, a.ExportedAPIJSON, a.MigrationContract, a.VerificationMode, a.MaterializedDir,
	)
	if err != nil {
		s.observeMySQLErr(err)
	}
	return err
}

// ListRepoArtifacts loads all persisted RepoArtifacts for csID.
func (s *Store) ListRepoArtifacts(ctx context.Context, csID string) ([]RepoArtifactRow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, changeset_id, repo_id, base_commit, tree_snapshot_sha, COALESCE(exported_api_json,''), COALESCE(migration_contract,''), verification_mode, materialized_dir, created_at
		 FROM repo_artifacts WHERE changeset_id = ? ORDER BY created_at ASC, id ASC`,
		csID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepoArtifactRow
	for rows.Next() {
		var r RepoArtifactRow
		if err := rows.Scan(&r.ID, &r.ChangeSetID, &r.RepoID, &r.BaseCommit, &r.TreeSnapshotSHA, &r.ExportedAPIJSON, &r.MigrationContract, &r.VerificationMode, &r.MaterializedDir, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.CreatedAt = r.CreatedAt.UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListRepoNodes loads all RepoNodeRow records for csID, including full lease,
// step-progress, and pinned/bound upstream maps.
func (s *Store) ListRepoNodes(ctx context.Context, csID string) ([]RepoNodeFullRow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT changeset_id, repo_id, module_path, mode, state, epoch, COALESCE(lease_owner,''), lease_expires_at,
		        base_commit, active_artifact_id, last_seq, last_snapshot_sha, attempts,
		        COALESCE(pinned_upstreams_json,''), COALESCE(bound_upstreams_json,''),
		        last_decision, COALESCE(last_feedback,''),
		        budget_limit_micros, spent_micros, reserved_micros, unknown_micros
		 FROM repo_nodes WHERE changeset_id = ? ORDER BY repo_id ASC`,
		csID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepoNodeFullRow
	for rows.Next() {
		var r RepoNodeFullRow
		var exp sql.NullTime
		var pinnedJSON, boundJSON string
		if err := rows.Scan(
			&r.ChangeSetID, &r.RepoID, &r.ModulePath, &r.Mode, &r.State, &r.Epoch, &r.LeaseOwner, &exp,
			&r.BaseCommit, &r.ActiveArtifactID, &r.LastSeq, &r.LastSnapshotSHA, &r.Attempts,
			&pinnedJSON, &boundJSON, &r.LastDecision, &r.LastFeedback,
			&r.BudgetLimitMicros, &r.SpentMicros, &r.ReservedMicros, &r.UnknownMicros,
		); err != nil {
			return nil, err
		}
		if exp.Valid {
			t := exp.Time.UTC()
			r.LeaseExpiresAt = &t
		}
		r.PinnedUpstreams = unmarshalStringMap(pinnedJSON)
		r.BoundUpstreams = unmarshalStringMap(boundJSON)
		out = append(out, r)
	}
	return out, rows.Err()
}

// RepoNodeFullRow extends RepoNodeRow with lease, step-resume, and upstream maps.
type RepoNodeFullRow struct {
	RepoNodeRow
	LeaseExpiresAt  *time.Time
	LastSeq         int
	LastSnapshotSHA string
	Attempts        int
	PinnedUpstreams map[string]string
	BoundUpstreams  map[string]string
	LastDecision    string
	LastFeedback    string
}

// ReapExpiredRepoNodeLeases scans idx_repo_nodes_lease for running nodes whose
// lease expired (e.g. Worker SIGKILLed) and returns them to 'ready' (or
// 'reverify_required' if they already had a verified active artifact) while
// preserving last_seq and last_snapshot_sha for step-level crash resume.
func (s *Store) ReapExpiredRepoNodeLeases(ctx context.Context, csID string) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return 0, err
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT repo_id, active_artifact_id
		 FROM repo_nodes FORCE INDEX (idx_repo_nodes_lease)
		 WHERE changeset_id = ? AND state = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at < NOW(6)
		 FOR UPDATE SKIP LOCKED`,
		csID,
	)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return 0, err
	}
	type item struct {
		repoID string
		artID  string
	}
	var expired []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.repoID, &it.artID); err != nil {
			_ = rows.Close()
			rollbackQuiet(tx)
			return 0, err
		}
		expired = append(expired, it)
	}
	_ = rows.Close()
	if len(expired) == 0 {
		rollbackQuiet(tx)
		return 0, nil
	}
	for _, it := range expired {
		nextState := "ready"
		if it.artID != "" {
			nextState = "stale"
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE repo_nodes
			 SET state = ?, lease_owner = NULL, lease_expires_at = NULL
			 WHERE changeset_id = ? AND repo_id = ?`,
			nextState, csID, it.repoID,
		); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return 0, err
	}
	return len(expired), nil
}

// ClaimRepoNode atomically claims the first claimable repo node in topoOrder
// whose transitive dependencies (provided by depsByRepo) are all verified in
// MySQL, increments epoch, sets lease_expires_at via MySQL NOW(6), and locks
// pinned_upstreams_json in the SAME transaction.
func (s *Store) ClaimRepoNode(
	ctx context.Context,
	csID, workerID string,
	leaseTTL time.Duration,
	topoOrder []string,
	directDeps map[string][]string,
	transitiveDeps map[string][]string,
) (*ClaimedRepoNodeRow, error) {
	if csID == "" || workerID == "" || leaseTTL <= 0 {
		return nil, errors.New("csID, workerID, and positive leaseTTL are required")
	}
	_, _ = s.ReapExpiredRepoNodeLeases(ctx, csID)

	ttlMicros := leaseTTL.Microseconds()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return nil, err
	}

	// Snapshot all repo_nodes states and active_artifact_ids for this ChangeSet.
	rows, err := tx.QueryContext(ctx,
		`SELECT repo_id, mode, state, active_artifact_id
		 FROM repo_nodes WHERE changeset_id = ?`,
		csID,
	)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return nil, err
	}
	type nodeBrief struct {
		mode  string
		state string
		artID string
	}
	byRepo := make(map[string]nodeBrief)
	for rows.Next() {
		var id string
		var b nodeBrief
		if err := rows.Scan(&id, &b.mode, &b.state, &b.artID); err != nil {
			_ = rows.Close()
			rollbackQuiet(tx)
			return nil, err
		}
		byRepo[id] = b
	}
	_ = rows.Close()

	depReady := func(depID string) bool {
		b, ok := byRepo[depID]
		if !ok || b.artID == "" {
			return false
		}
		switch b.state {
		case "verified", "needs_attention", "pr_drafted", "ready_to_merge":
			return true
		default:
			return false
		}
	}

	for _, id := range topoOrder {
		b, ok := byRepo[id]
		if !ok || b.mode != "agent_managed" {
			continue
		}
		if b.state != "pending" && b.state != "ready" && b.state != "reverify_required" && b.state != "stale" {
			continue
		}
		allReady := true
		for _, depID := range directDeps[id] {
			if !depReady(depID) {
				allReady = false
				break
			}
		}
		if !allReady {
			continue
		}

		// Try to lock this specific row with FOR UPDATE SKIP LOCKED.
		var curState string
		var curEpoch int64
		var lastSeq int
		var lastSnap string
		err := tx.QueryRowContext(ctx,
			`SELECT state, epoch, last_seq, last_snapshot_sha
			 FROM repo_nodes
			 WHERE changeset_id = ? AND repo_id = ? AND state IN ('pending','ready','reverify_required','stale')
			 FOR UPDATE SKIP LOCKED`,
			csID, id,
		).Scan(&curState, &curEpoch, &lastSeq, &lastSnap)
		if errors.Is(err, sql.ErrNoRows) {
			continue // locked or claimed concurrently by another worker process
		}
		if err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return nil, err
		}

		// Pin exact active upstream artifact IDs at claim time!
		pinned := make(map[string]string)
		for _, depID := range transitiveDeps[id] {
			if artID := byRepo[depID].artID; artID != "" {
				pinned[depID] = artID
			}
		}
		pinnedJSON := marshalStringMap(pinned)
		priorState := curState
		if priorState == "pending" {
			priorState = "ready"
		}
		newEpoch := curEpoch + 1
		if _, err := tx.ExecContext(ctx,
			`UPDATE repo_nodes
			 SET state = 'running', epoch = ?, lease_owner = ?,
			     lease_expires_at = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND),
			     attempts = attempts + 1, pinned_upstreams_json = ?
			 WHERE changeset_id = ? AND repo_id = ?`,
			newEpoch, workerID, ttlMicros, pinnedJSON, csID, id,
		); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return nil, err
		}

		var expiresAt time.Time
		if err := tx.QueryRowContext(ctx,
			`SELECT lease_expires_at FROM repo_nodes WHERE changeset_id = ? AND repo_id = ?`,
			csID, id,
		).Scan(&expiresAt); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			s.observeMySQLErr(err)
			return nil, err
		}
		return &ClaimedRepoNodeRow{
			ChangeSetID:     csID,
			RepoID:          id,
			Epoch:           newEpoch,
			WorkerID:        workerID,
			PriorState:      priorState,
			LastSeq:         lastSeq,
			LastSnapshotSHA: lastSnap,
			PinnedUpstreams: pinned,
			ExpiresAt:       expiresAt.UTC(),
		}, nil
	}

	rollbackQuiet(tx)
	return nil, ErrNoTaskAvailable
}

// RenewRepoNodeLease extends lease_expires_at fenced by epoch.
func (s *Store) RenewRepoNodeLease(ctx context.Context, csID, repoID string, epoch int64, leaseTTL time.Duration) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE repo_nodes
		 SET lease_expires_at = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)
		 WHERE changeset_id = ? AND repo_id = ? AND epoch = ? AND state = 'running'`,
		leaseTTL.Microseconds(), csID, repoID, epoch,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 && !s.switches.DisableFencing {
		return ErrOwnershipLost
	}
	return nil
}

// AppendSessionEvent atomically fences on repo_nodes.epoch, advances last_seq +
// last_snapshot_sha, and inserts one hash-chained SessionEventRow.
func (s *Store) AppendSessionEvent(ctx context.Context, ev SessionEventRow) (SessionEventRow, error) {
	ev.EventHash = ComputeSessionEventHash(ev.ChangeSetID, ev.RepoID, ev.Seq, ev.Kind, ev.SnapshotHash, ev.PrevHash, ev.PayloadJSON)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return SessionEventRow{}, err
	}

	res, err := tx.ExecContext(ctx,
		`UPDATE repo_nodes
		 SET last_seq = ?, last_snapshot_sha = CASE WHEN ? <> '' THEN ? ELSE last_snapshot_sha END
		 WHERE changeset_id = ? AND repo_id = ? AND epoch = ? AND state = 'running'`,
		ev.Seq, ev.SnapshotHash, ev.SnapshotHash, ev.ChangeSetID, ev.RepoID, ev.Epoch,
	)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return SessionEventRow{}, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		rollbackQuiet(tx)
		return SessionEventRow{}, err
	}
	if affected == 0 && !s.switches.DisableFencing {
		rollbackQuiet(tx)
		return SessionEventRow{}, ErrOwnershipLost
	}

	insRes, err := tx.ExecContext(ctx,
		`INSERT INTO session_events (changeset_id, repo_id, seq, epoch, kind, snapshot_hash, payload_json, prev_hash, event_hash)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.ChangeSetID, ev.RepoID, ev.Seq, ev.Epoch, ev.Kind, ev.SnapshotHash, ev.PayloadJSON, ev.PrevHash, ev.EventHash,
	)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		if mysqlErrCode(err) == 1062 {
			return SessionEventRow{}, ErrDuplicateStep
		}
		return SessionEventRow{}, err
	}
	ev.ID, _ = insRes.LastInsertId()
	if err := tx.QueryRowContext(ctx, `SELECT committed_at FROM session_events WHERE id = ?`, ev.ID).Scan(&ev.CommittedAt); err != nil {
		rollbackQuiet(tx)
		return SessionEventRow{}, err
	}
	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return SessionEventRow{}, err
	}
	ev.CommittedAt = ev.CommittedAt.UTC()
	return ev, nil
}

// LoadSessionEvents returns all committed SessionEventRows for (csID, repoID)
// ordered by seq ASC, verifying the prev_hash -> event_hash integrity chain.
func (s *Store) LoadSessionEvents(ctx context.Context, csID, repoID string) ([]SessionEventRow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, changeset_id, repo_id, seq, epoch, kind, snapshot_hash, payload_json, prev_hash, event_hash, committed_at
		 FROM session_events
		 WHERE changeset_id = ? AND repo_id = ?
		 ORDER BY seq ASC`,
		csID, repoID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SessionEventRow
	prevHash := ""
	for rows.Next() {
		var r SessionEventRow
		if err := rows.Scan(&r.ID, &r.ChangeSetID, &r.RepoID, &r.Seq, &r.Epoch, &r.Kind, &r.SnapshotHash, &r.PayloadJSON, &r.PrevHash, &r.EventHash, &r.CommittedAt); err != nil {
			return nil, err
		}
		if r.PrevHash != prevHash {
			return nil, fmt.Errorf("session_events broken prev_hash at seq %d", r.Seq)
		}
		wantHash := ComputeSessionEventHash(r.ChangeSetID, r.RepoID, r.Seq, r.Kind, r.SnapshotHash, r.PrevHash, r.PayloadJSON)
		if r.EventHash != wantHash {
			return nil, fmt.Errorf("session_events hash mismatch at seq %d", r.Seq)
		}
		prevHash = r.EventHash
		r.CommittedAt = r.CommittedAt.UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

// CommitRepoNodeVerified atomically verifies epoch fencing AND checks whether
// pinned_upstreams still matches current active upstream artifacts in MySQL.
// If any upstream advanced while running, the artifact is still persisted and
// the node transitions to 'reverify_required' rather than falsely becoming verified.
func (s *Store) CommitRepoNodeVerified(
	ctx context.Context,
	csID, repoID string,
	epoch int64,
	artID string,
	pinnedUpstreams map[string]string,
	transitiveDeps []string,
	finalState, verdict string,
) (string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return "", err
	}

	var curEpoch int64
	var curState string
	if err := tx.QueryRowContext(ctx,
		`SELECT epoch, state FROM repo_nodes WHERE changeset_id = ? AND repo_id = ? FOR UPDATE`,
		csID, repoID,
	).Scan(&curEpoch, &curState); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return "", err
	}
	if !s.switches.DisableFencing && (curState != "running" || curEpoch != epoch) {
		rollbackQuiet(tx)
		return "", ErrOwnershipLost
	}

	// Read current active artifacts of all transitive upstreams in the same transaction.
	currentActive := make(map[string]string, len(transitiveDeps))
	for _, depID := range transitiveDeps {
		var depArt string
		if err := tx.QueryRowContext(ctx,
			`SELECT active_artifact_id FROM repo_nodes WHERE changeset_id = ? AND repo_id = ?`,
			csID, depID,
		).Scan(&depArt); err == nil && depArt != "" {
			currentActive[depID] = depArt
		}
	}

	effectiveState := finalState
	if !maps.Equal(pinnedUpstreams, currentActive) {
		effectiveState = "reverify_required"
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE repo_nodes
		 SET state = ?, lease_owner = NULL, lease_expires_at = NULL,
		     active_artifact_id = CASE WHEN ? <> '' THEN ? ELSE active_artifact_id END,
		     bound_upstreams_json = ?, last_decision = ?, last_feedback = ''
		 WHERE changeset_id = ? AND repo_id = ?`,
		effectiveState, artID, artID, marshalStringMap(pinnedUpstreams), verdict, csID, repoID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return "", err
	}
	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return "", err
	}
	return effectiveState, nil
}

// CommitRepoNodeTransition transitions a running repo node fenced by epoch.
func (s *Store) CommitRepoNodeTransition(ctx context.Context, csID, repoID string, epoch int64, nextState, verdict, feedback string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE repo_nodes
		 SET state = ?, lease_owner = NULL, lease_expires_at = NULL, last_decision = ?, last_feedback = ?
		 WHERE changeset_id = ? AND repo_id = ? AND epoch = ? AND state = 'running'`,
		nextState, verdict, feedback, csID, repoID, epoch,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 && !s.switches.DisableFencing {
		return ErrOwnershipLost
	}
	return nil
}

// RecordExternalVerified persists an external (or upstream revision) artifact
// activation and marks affected verified/drafted downstreams reverify_required.
func (s *Store) RecordUpstreamActivated(ctx context.Context, csID, repoID, artID, baseCommit, targetState string, affectedDownstreams []string, isRevision bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE repo_nodes
		 SET state = ?, active_artifact_id = ?, base_commit = CASE WHEN ? <> '' THEN ? ELSE base_commit END,
		     last_decision = 'ReadyForReview', lease_owner = NULL, lease_expires_at = NULL
		 WHERE changeset_id = ? AND repo_id = ?`,
		targetState, artID, baseCommit, baseCommit, csID, repoID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if isRevision {
		for _, depID := range affectedDownstreams {
			if _, err := tx.ExecContext(ctx,
				`UPDATE repo_nodes
				 SET state = 'reverify_required'
				 WHERE changeset_id = ? AND repo_id = ?
				   AND state IN ('verified','needs_attention','pr_drafted','ready_to_merge')`,
				csID, depID,
			); err != nil {
				s.observeMySQLErr(err)
				rollbackQuiet(tx)
				return err
			}
		}
	}
	return tx.Commit()
}

func marshalStringMap(m map[string]string) string {
	if len(m) == 0 {
		return "{}"
	}
	raw, _ := json.Marshal(m)
	return string(raw)
}

func unmarshalStringMap(raw string) map[string]string {
	if raw == "" || raw == "{}" {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return nil
	}
	return m
}
