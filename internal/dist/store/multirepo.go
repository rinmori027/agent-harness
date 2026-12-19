package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

var (
	// ErrBudgetExceeded is returned when either the ChangeSet-level or
	// RepoNode-level hard budget cap would be breached by a reservation (I3).
	ErrBudgetExceeded = errors.New("two-level hard budget limit exceeded")
	// ErrBaseCommitMismatch is returned when a delivery push targets an outdated
	// base_commit after main advanced.
	ErrBaseCommitMismatch = errors.New("delivery base commit does not match node base commit")
)

// ChangeSetRow represents a durable ChangeSet record in MySQL.
type ChangeSetRow struct {
	ID                string
	SpecSHA256        string
	Title             string
	Status            string
	BudgetLimitMicros int64
	SpentMicros       int64
	ReservedMicros    int64
	UnknownMicros     int64
}

// RepoNodeRow represents a durable RepoNode record in MySQL.
type RepoNodeRow struct {
	ChangeSetID       string
	RepoID            string
	ModulePath        string
	Mode              string
	State             string
	Epoch             int64
	LeaseOwner        string
	BaseCommit        string
	ActiveArtifactID  string
	BudgetLimitMicros int64
	SpentMicros       int64
	ReservedMicros    int64
	UnknownMicros     int64
}

// DeliveryIntentRow represents a durable per-(changeset_id, repo_id) delivery
// record fenced by pushed_epoch (I4).
type DeliveryIntentRow struct {
	ChangeSetID string
	RepoID      string
	Branch      string
	ArtifactID  string
	PushedEpoch int64
	BaseCommit  string
	PRID        string
	Status      string
}

// CreateChangeSet inserts a new ChangeSet with its hard ChangeSet-level budget cap.
func (s *Store) CreateChangeSet(ctx context.Context, cs ChangeSetRow) error {
	if cs.ID == "" {
		return errors.New("changeset id is required")
	}
	if cs.Status == "" {
		cs.Status = "running"
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO changesets (id, spec_sha256, title, status, budget_limit_micros)
		 VALUES (?, ?, ?, ?, ?)`,
		cs.ID, cs.SpecSHA256, cs.Title, cs.Status, cs.BudgetLimitMicros,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	return nil
}

// UpsertRepoNode creates or updates a repo_nodes row (epoch, active artifact,
// base_commit, and node-level budget limit).
func (s *Store) UpsertRepoNode(ctx context.Context, n RepoNodeRow) error {
	if n.ChangeSetID == "" || n.RepoID == "" {
		return errors.New("changeset_id and repo_id are required")
	}
	if n.State == "" {
		n.State = "pending"
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO repo_nodes (changeset_id, repo_id, module_path, mode, state, epoch, lease_owner, base_commit, active_artifact_id, budget_limit_micros)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE
		   state = VALUES(state),
		   epoch = VALUES(epoch),
		   lease_owner = VALUES(lease_owner),
		   base_commit = VALUES(base_commit),
		   active_artifact_id = VALUES(active_artifact_id),
		   budget_limit_micros = GREATEST(budget_limit_micros, VALUES(budget_limit_micros))`,
		n.ChangeSetID, n.RepoID, n.ModulePath, n.Mode, n.State, n.Epoch, n.LeaseOwner, n.BaseCommit, n.ActiveArtifactID, n.BudgetLimitMicros,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	return nil
}

// ReserveTwoLevelBudget atomically checks BOTH ChangeSet-level and RepoNode-level
// budget caps (spent + reserved + unknown + maxMicros <= limit) AND verifies
// epoch fencing on repo_nodes inside a single InnoDB transaction (locking
// changesets before repo_nodes to maintain strict global lock order).
// Idempotent on reservationID.
func (s *Store) ReserveTwoLevelBudget(ctx context.Context, reservationID, csID, repoID string, epoch int64, maxMicros int64) error {
	if reservationID == "" || csID == "" || repoID == "" || maxMicros <= 0 {
		return errors.New("reservationID, csID, repoID and positive maxMicros are required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}

	// 1. Lock ChangeSet row first (strict lock ordering prevents deadlocks).
	var csLimit, csSpent, csRes, csUnk int64
	if err := tx.QueryRowContext(ctx,
		`SELECT budget_limit_micros, spent_micros, reserved_micros, unknown_micros
		 FROM changesets WHERE id = ? FOR UPDATE`,
		csID,
	).Scan(&csLimit, &csSpent, &csRes, &csUnk); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}

	// 2. Lock RepoNode row second and check epoch fencing.
	var (
		nodeEpoch                         int64
		nodeLimit, nodeSpent, nodeRes, nodeUnk int64
	)
	if err := tx.QueryRowContext(ctx,
		`SELECT epoch, budget_limit_micros, spent_micros, reserved_micros, unknown_micros
		 FROM repo_nodes WHERE changeset_id = ? AND repo_id = ? FOR UPDATE`,
		csID, repoID,
	).Scan(&nodeEpoch, &nodeLimit, &nodeSpent, &nodeRes, &nodeUnk); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if !s.switches.DisableFencing && nodeEpoch != epoch {
		rollbackQuiet(tx)
		return ErrOwnershipLost
	}

	// 3. Idempotency check: if reservationID already exists, succeed without double-reserving.
	var existingStatus string
	err = tx.QueryRowContext(ctx, `SELECT status FROM budget_reservations WHERE id = ?`, reservationID).Scan(&existingStatus)
	if err == nil {
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}

	// 4. Enforce two-level hard budget caps (I3).
	if csLimit > 0 && csSpent+csRes+csUnk+maxMicros > csLimit {
		rollbackQuiet(tx)
		return fmt.Errorf("%w: changeset %s (%d+%d > %d)", ErrBudgetExceeded, csID, csSpent+csRes+csUnk, maxMicros, csLimit)
	}
	if nodeLimit > 0 && nodeSpent+nodeRes+nodeUnk+maxMicros > nodeLimit {
		rollbackQuiet(tx)
		return fmt.Errorf("%w: repo %s (%d+%d > %d)", ErrBudgetExceeded, repoID, nodeSpent+nodeRes+nodeUnk, maxMicros, nodeLimit)
	}

	// 5. Record reservation and increment reserved_micros on both levels.
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO budget_reservations (id, changeset_id, repo_id, epoch, reserved_micros, status)
		 VALUES (?, ?, ?, ?, ?, 'reserved')`,
		reservationID, csID, repoID, epoch, maxMicros,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE changesets SET reserved_micros = reserved_micros + ? WHERE id = ?`,
		maxMicros, csID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE repo_nodes SET reserved_micros = reserved_micros + ? WHERE changeset_id = ? AND repo_id = ?`,
		maxMicros, csID, repoID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return err
	}
	return nil
}

// SettleTwoLevelBudget finalizes a 'reserved' reservation with its actual spent
// cost, returning any unused reserved delta back to both budget pools.
func (s *Store) SettleTwoLevelBudget(ctx context.Context, reservationID string, actualMicros int64) error {
	if actualMicros < 0 {
		return errors.New("actualMicros must be non-negative")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	var csID, repoID, status string
	var reserved int64
	if err := tx.QueryRowContext(ctx,
		`SELECT changeset_id, repo_id, reserved_micros, status
		 FROM budget_reservations WHERE id = ? FOR UPDATE`,
		reservationID,
	).Scan(&csID, &repoID, &reserved, &status); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if status != "reserved" {
		// Already settled or marked unknown; idempotent no-op.
		return tx.Commit()
	}

	// Lock changesets then repo_nodes in global order.
	if _, err := tx.ExecContext(ctx,
		`UPDATE changesets SET reserved_micros = reserved_micros - ?, spent_micros = spent_micros + ? WHERE id = ?`,
		reserved, actualMicros, csID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE repo_nodes SET reserved_micros = reserved_micros - ?, spent_micros = spent_micros + ? WHERE changeset_id = ? AND repo_id = ?`,
		reserved, actualMicros, csID, repoID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE budget_reservations SET actual_micros = ?, status = 'settled', settled_at = NOW(6) WHERE id = ?`,
		actualMicros, reservationID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	return tx.Commit()
}

// MarkBudgetUnknown conservatively converts an in-flight 'reserved' reservation
// into 'unknown' (e.g. after a transport drop or worker crash) so budget caps
// can never be breached by unaccounted calls (I3).
func (s *Store) MarkBudgetUnknown(ctx context.Context, reservationID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	var csID, repoID, status string
	var reserved int64
	if err := tx.QueryRowContext(ctx,
		`SELECT changeset_id, repo_id, reserved_micros, status
		 FROM budget_reservations WHERE id = ? FOR UPDATE`,
		reservationID,
	).Scan(&csID, &repoID, &reserved, &status); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if status != "reserved" {
		return tx.Commit()
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE changesets SET reserved_micros = reserved_micros - ?, unknown_micros = unknown_micros + ? WHERE id = ?`,
		reserved, reserved, csID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE repo_nodes SET reserved_micros = reserved_micros - ?, unknown_micros = unknown_micros + ? WHERE changeset_id = ? AND repo_id = ?`,
		reserved, reserved, csID, repoID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE budget_reservations SET status = 'unknown', settled_at = NOW(6) WHERE id = ?`,
		reservationID,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return err
	}
	return tx.Commit()
}

// GetChangeSetBudget reads the current ChangeSet budget accounting row.
func (s *Store) GetChangeSetBudget(ctx context.Context, csID string) (ChangeSetRow, error) {
	var r ChangeSetRow
	err := s.db.QueryRowContext(ctx,
		`SELECT id, spec_sha256, title, status, budget_limit_micros, spent_micros, reserved_micros, unknown_micros
		 FROM changesets WHERE id = ?`,
		csID,
	).Scan(&r.ID, &r.SpecSHA256, &r.Title, &r.Status, &r.BudgetLimitMicros, &r.SpentMicros, &r.ReservedMicros, &r.UnknownMicros)
	return r, err
}

// GetRepoNode reads one RepoNodeRow from MySQL.
func (s *Store) GetRepoNode(ctx context.Context, csID, repoID string) (RepoNodeRow, error) {
	var r RepoNodeRow
	var leaseOwner sql.NullString
	err := s.db.QueryRowContext(ctx,
		`SELECT changeset_id, repo_id, module_path, mode, state, epoch, lease_owner, base_commit, active_artifact_id,
		        budget_limit_micros, spent_micros, reserved_micros, unknown_micros
		 FROM repo_nodes WHERE changeset_id = ? AND repo_id = ?`,
		csID, repoID,
	).Scan(&r.ChangeSetID, &r.RepoID, &r.ModulePath, &r.Mode, &r.State, &r.Epoch, &leaseOwner,
		&r.BaseCommit, &r.ActiveArtifactID, &r.BudgetLimitMicros, &r.SpentMicros, &r.ReservedMicros, &r.UnknownMicros)
	r.LeaseOwner = leaseOwner.String
	return r, err
}

// AuthorizeDeliveryPush is the MySQL fencing gate invoked by DeliveryProxy
// BEFORE performing any Git push or PR creation. It locks repo_nodes FOR UPDATE,
// verifies node.epoch == reqEpoch (blocking zombie workers even before the new
// worker has pushed!) and base_commit consistency, and records the delivery
// intent with monotonic pushed_epoch.
func (s *Store) AuthorizeDeliveryPush(ctx context.Context, csID, repoID string, reqEpoch int64, artifactID, baseCommit, branch string) (DeliveryIntentRow, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return DeliveryIntentRow{}, err
	}

	var curEpoch int64
	var curBase, curArt string
	if err := tx.QueryRowContext(ctx,
		`SELECT epoch, base_commit, active_artifact_id
		 FROM repo_nodes WHERE changeset_id = ? AND repo_id = ? FOR UPDATE`,
		csID, repoID,
	).Scan(&curEpoch, &curBase, &curArt); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return DeliveryIntentRow{}, err
	}
	if !s.switches.DisableFencing && curEpoch != reqEpoch {
		rollbackQuiet(tx)
		return DeliveryIntentRow{}, fmt.Errorf("%w: delivery push repo=%s req_epoch=%d current_epoch=%d", ErrOwnershipLost, repoID, reqEpoch, curEpoch)
	}
	if curBase != "" && baseCommit != "" && curBase != baseCommit {
		rollbackQuiet(tx)
		return DeliveryIntentRow{}, fmt.Errorf("%w: repo=%s req_base=%s current_base=%s", ErrBaseCommitMismatch, repoID, baseCommit, curBase)
	}

	// Enforce monotonic pushed_epoch on delivery_intents.
	var prevPushedEpoch int64
	var existingPR, existingStatus string
	err = tx.QueryRowContext(ctx,
		`SELECT pushed_epoch, pr_id, status FROM delivery_intents WHERE changeset_id = ? AND repo_id = ? FOR UPDATE`,
		csID, repoID,
	).Scan(&prevPushedEpoch, &existingPR, &existingStatus)
	if err == nil {
		if !s.switches.DisableFencing && reqEpoch < prevPushedEpoch {
			rollbackQuiet(tx)
			return DeliveryIntentRow{}, fmt.Errorf("%w: req_epoch %d < pushed_epoch %d", ErrOwnershipLost, reqEpoch, prevPushedEpoch)
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE delivery_intents
			 SET branch = ?, artifact_id = ?, pushed_epoch = ?, base_commit = ?
			 WHERE changeset_id = ? AND repo_id = ?`,
			branch, artifactID, reqEpoch, baseCommit, csID, repoID,
		); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return DeliveryIntentRow{}, err
		}
	} else if errors.Is(err, sql.ErrNoRows) {
		existingStatus = "pending"
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO delivery_intents (changeset_id, repo_id, branch, artifact_id, pushed_epoch, base_commit, pr_id, status)
			 VALUES (?, ?, ?, ?, ?, ?, '', 'pending')`,
			csID, repoID, branch, artifactID, reqEpoch, baseCommit,
		); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return DeliveryIntentRow{}, err
		}
	} else {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return DeliveryIntentRow{}, err
	}

	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return DeliveryIntentRow{}, err
	}
	return DeliveryIntentRow{
		ChangeSetID: csID,
		RepoID:      repoID,
		Branch:      branch,
		ArtifactID:  artifactID,
		PushedEpoch: reqEpoch,
		BaseCommit:  baseCommit,
		PRID:        existingPR,
		Status:      existingStatus,
	}, nil
}

// FinalizeDeliveryIntent updates pr_id and status ('drafted'|'publishing'|'ready'|'closed')
// fenced by pushed_epoch.
func (s *Store) FinalizeDeliveryIntent(ctx context.Context, csID, repoID string, reqEpoch int64, prID, status string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE delivery_intents
		 SET pr_id = CASE WHEN ? <> '' THEN ? ELSE pr_id END, status = ?
		 WHERE changeset_id = ? AND repo_id = ? AND pushed_epoch = ?`,
		prID, prID, status, csID, repoID, reqEpoch,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 && !s.switches.DisableFencing {
		return ErrOwnershipLost
	}
	return nil
}

// CloseAllDeliveryIntents marks every delivery_intent in a ChangeSet as 'closed'.
func (s *Store) CloseAllDeliveryIntents(ctx context.Context, csID string) error {
	if _, err := s.db.ExecContext(ctx, `UPDATE delivery_intents SET status = 'closed' WHERE changeset_id = ?`, csID); err != nil {
		s.observeMySQLErr(err)
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE changesets SET status = 'canceled' WHERE id = ?`, csID)
	return err
}

// ListDeliveryIntents returns all delivery_intents for csID.
func (s *Store) ListDeliveryIntents(ctx context.Context, csID string) ([]DeliveryIntentRow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT changeset_id, repo_id, branch, artifact_id, pushed_epoch, base_commit, pr_id, status
		 FROM delivery_intents WHERE changeset_id = ? ORDER BY repo_id ASC`,
		csID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DeliveryIntentRow
	for rows.Next() {
		var r DeliveryIntentRow
		if err := rows.Scan(&r.ChangeSetID, &r.RepoID, &r.Branch, &r.ArtifactID, &r.PushedEpoch, &r.BaseCommit, &r.PRID, &r.Status); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
