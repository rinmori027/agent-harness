package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

var (
	ErrOwnershipLost   = errors.New("lease ownership lost (stale epoch)")
	ErrNoTaskAvailable = errors.New("no claimable task available")
	ErrDuplicateStep   = errors.New("duplicate step sequence")
)

// StoreMetrics tracks MySQL lock contention and fencing observations (SPEC D1).
type StoreMetrics struct {
	Deadlocks          int64
	LockTimeouts       int64
	ZeroRowsRenew      int64
	ZeroRowsCommit     int64
	ClaimCalls         int64
	ClaimTotalDuration time.Duration
}

// TaskInput defines a new task enqueued into the tasks table.
type TaskInput struct {
	ID           string
	Payload      string
	Deadline     time.Time
	MaxOwnerLost int // defaults to 3
}

// ClaimedTask is returned by ClaimTask when a worker acquires a lease.
type ClaimedTask struct {
	ID               string
	Payload          string
	Owner            string
	Epoch            int64
	LastSeq          int
	Attempts         int
	OwnerLostCount   int
	ExpiresAt        time.Time
	ServerNow        time.Time
	Deadline         time.Time
	WasExpiredLease  bool
	PrevOwner        string
	PrevEpoch        int64
	PrevLeaseExpires time.Time
}

// CommitStepInput carries the data for committing one Step to step_log.
type CommitStepInput struct {
	TaskID       string
	Seq          int
	Epoch        int64
	SnapshotHash string
	PrevHash     string
	StateJSON    string
}

// StepRecord is one committed row in step_log.
type StepRecord struct {
	ID           int64
	TaskID       string
	Seq          int
	Epoch        int64
	SnapshotHash string
	PrevHash     string
	StepHash     string
	StateJSON    string
	CommittedAt  time.Time
}

// Store encapsulates all MySQL 8.4 coordination queries.
type Store struct {
	db       *sql.DB
	cfg      Config
	switches TestSwitches

	deadlocks       atomic.Int64
	lockTimeouts    atomic.Int64
	zeroRowsRenew   atomic.Int64
	zeroRowsCommit  atomic.Int64
	claimCalls      atomic.Int64
	claimTotalDurNs atomic.Int64
}

// Open connects to MySQL 8.4 using SPEC-validated DSN parameters.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	dsn, err := BuildDSN(cfg)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	if cfg.MaxOpenConns > 0 {
		db.SetMaxOpenConns(cfg.MaxOpenConns)
	}
	if cfg.MaxIdleConns > 0 {
		db.SetMaxIdleConns(cfg.MaxIdleConns)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	sw := TestSwitches{}
	if cfg.EnableTestSwitches {
		sw = cfg.TestSwitches
	}
	if cfg.AgingFactor <= 0 {
		cfg.AgingFactor = 2.0
	}
	return &Store{db: db, cfg: cfg, switches: sw}, nil
}

// Close closes the underlying database pool.
func (s *Store) Close() error { return s.db.Close() }

// DB exposes the underlying *sql.DB for diagnostics/advanced tests.
func (s *Store) DB() *sql.DB { return s.db }

// IsolationLevel queries MySQL's active session @@transaction_isolation.
func (s *Store) IsolationLevel(ctx context.Context) (string, error) {
	var iso string
	err := s.db.QueryRowContext(ctx, "SELECT @@transaction_isolation").Scan(&iso)
	return iso, err
}

// ServerNow returns MySQL's authoritative NOW(6) timestamp (D2).
func (s *Store) ServerNow(ctx context.Context) (time.Time, error) {
	var now time.Time
	err := s.db.QueryRowContext(ctx, "SELECT NOW(6)").Scan(&now)
	return now.UTC(), err
}

// Metrics returns accumulated lock/deadlock/fencing counters.
func (s *Store) Metrics() StoreMetrics {
	return StoreMetrics{
		Deadlocks:          s.deadlocks.Load(),
		LockTimeouts:       s.lockTimeouts.Load(),
		ZeroRowsRenew:      s.zeroRowsRenew.Load(),
		ZeroRowsCommit:     s.zeroRowsCommit.Load(),
		ClaimCalls:         s.claimCalls.Load(),
		ClaimTotalDuration: time.Duration(s.claimTotalDurNs.Load()),
	}
}

func (s *Store) observeMySQLErr(err error) {
	switch mysqlErrCode(err) {
	case 1213:
		s.deadlocks.Add(1)
	case 1205:
		s.lockTimeouts.Add(1)
	}
}

// ComputeStepHash produces the canonical SHA-256 hash linking step_log entries.
func ComputeStepHash(taskID string, seq int, prevHash, snapshotHash, stateJSON string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "v1|%s|%d|%s|%s|%s", taskID, seq, prevHash, snapshotHash, stateJSON)
	return hex.EncodeToString(h.Sum(nil))
}

// rankEpoch is the fixed reference timestamp used to compute static
// effective_rank values in microseconds without int64 overflow:
//   score(t) = (deadline - t) - alpha*(t - created_at)
//            = (deadline + alpha*created_at) - (1 + alpha)*t
// Because -(1+alpha)*t is identical across all rows at query time, ordering by
// the static column effective_rank = deadline_us + alpha*created_us is
// mathematically equivalent while using idx_tasks_claim with zero filesort.
var rankEpoch = time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

func computeEffectiveRank(deadline, createdAt time.Time, agingFactor float64) int64 {
	dUs := deadline.UTC().Sub(rankEpoch).Microseconds()
	if agingFactor <= 0 {
		return dUs
	}
	cUs := createdAt.UTC().Sub(rankEpoch).Microseconds()
	return dUs + int64(agingFactor*float64(cUs))
}

// EnqueueTask inserts a new pending task into tasks with a precomputed static
// effective_rank so ClaimTask scans idx_tasks_claim without filesort.
func (s *Store) EnqueueTask(ctx context.Context, in TaskInput) error {
	if in.ID == "" {
		return errors.New("task id is required")
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if in.Deadline.IsZero() {
		in.Deadline = now.Add(time.Hour)
	}
	maxLost := in.MaxOwnerLost
	if maxLost <= 0 {
		maxLost = 3
	}
	aging := s.cfg.AgingFactor
	if s.switches.DisableAging {
		aging = 0
	}
	rank := computeEffectiveRank(in.Deadline, now, aging)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO tasks (id, payload, state, epoch, last_seq, attempts, owner_lost_count, max_owner_lost, deadline, created_at, effective_rank)
		 VALUES (?, ?, 'pending', 0, 0, 0, 0, ?, ?, ?, ?)`,
		in.ID, in.Payload, maxLost, in.Deadline.UTC(), now, rank,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	return nil
}

// ReapExpiredLeases scans idx_tasks_reap (state='leased' AND expires_at < NOW(6))
// without OR or filesort, incrementing owner_lost_count and either quarantining
// poison tasks or returning recoverable tasks to state='pending'.
func (s *Store) ReapExpiredLeases(ctx context.Context, limit int) (reaped int, quarantined int, err error) {
	if limit <= 0 {
		limit = 32
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return 0, 0, err
	}

	type expiredRow struct {
		id           string
		owner        sql.NullString
		epoch        int64
		ownerLost    int
		maxOwnerLost int
		expiresAt    sql.NullTime
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id, owner, epoch, owner_lost_count, max_owner_lost, expires_at
		FROM tasks FORCE INDEX (idx_tasks_reap)
		WHERE state = 'leased' AND expires_at < NOW(6)
		ORDER BY expires_at ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return 0, 0, err
	}
	var batch []expiredRow
	for rows.Next() {
		var r expiredRow
		if err := rows.Scan(&r.id, &r.owner, &r.epoch, &r.ownerLost, &r.maxOwnerLost, &r.expiresAt); err != nil {
			_ = rows.Close()
			rollbackQuiet(tx)
			return 0, 0, err
		}
		batch = append(batch, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		rollbackQuiet(tx)
		return 0, 0, err
	}
	_ = rows.Close()

	if len(batch) == 0 {
		rollbackQuiet(tx)
		return 0, 0, nil
	}

	for _, r := range batch {
		newOwnerLost := r.ownerLost + 1
		if !s.switches.DisableOwnerLostQuarantine && r.maxOwnerLost > 0 && newOwnerLost >= r.maxOwnerLost {
			if _, err := tx.ExecContext(ctx,
				`UPDATE tasks
				 SET state = 'quarantined', owner = NULL, expires_at = NULL,
				     owner_lost_count = ?, finished_at = NOW(6),
				     last_error = 'quarantined: owner_lost_count exceeded'
				 WHERE id = ?`,
				newOwnerLost, r.id,
			); err != nil {
				s.observeMySQLErr(err)
				rollbackQuiet(tx)
				return 0, 0, err
			}
			quarantined++
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE tasks
			 SET state = 'pending', owner = NULL, expires_at = NULL,
			     owner_lost_count = ?,
			     last_expired_owner = ?, last_expired_epoch = ?, last_expired_at = ?
			 WHERE id = ?`,
			newOwnerLost, r.owner, r.epoch, r.expiresAt, r.id,
		); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return 0, 0, err
		}
		reaped++
	}

	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return 0, 0, err
	}
	return reaped, quarantined, nil
}

// ClaimTask atomically claims the highest-priority pending task using pure
// index-ordered scan on idx_tasks_claim (state, effective_rank, created_at)
// with FOR UPDATE SKIP LOCKED (no OR predicate, no Using filesort).
// Expired leases are reaped via the decoupled idx_tasks_reap range scan first.
func (s *Store) ClaimTask(ctx context.Context, workerID string, leaseTTL time.Duration) (*ClaimedTask, error) {
	if workerID == "" || leaseTTL <= 0 {
		return nil, errors.New("workerID and positive leaseTTL are required")
	}
	start := time.Now()
	s.claimCalls.Add(1)
	defer func() {
		s.claimTotalDurNs.Add(time.Since(start).Nanoseconds())
	}()

	// Reclaim a bounded batch of expired leases via idx_tasks_reap before claiming.
	// Ignore transient contention here so pending tasks can still be claimed immediately.
	_, _, _ = s.ReapExpiredLeases(ctx, 16)

	ttlMicros := leaseTTL.Microseconds()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return nil, err
	}

	var (
		id, payload             string
		epoch                   int64
		lastSeq, attempts       int
		ownerLost               int
		deadline, createdAt     time.Time
		lastExpOwner            sql.NullString
		lastExpEpoch            int64
		lastExpAt               sql.NullTime
	)
	row := tx.QueryRowContext(ctx, `
		SELECT id, payload, epoch, last_seq, attempts, owner_lost_count, deadline, created_at,
		       last_expired_owner, last_expired_epoch, last_expired_at
		FROM tasks FORCE INDEX (idx_tasks_claim)
		WHERE state = 'pending'
		ORDER BY effective_rank ASC, created_at ASC
		LIMIT 1
		FOR UPDATE SKIP LOCKED`)
	err = row.Scan(&id, &payload, &epoch, &lastSeq, &attempts, &ownerLost, &deadline, &createdAt,
		&lastExpOwner, &lastExpEpoch, &lastExpAt)
	if errors.Is(err, sql.ErrNoRows) {
		rollbackQuiet(tx)
		return nil, ErrNoTaskAvailable
	}
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return nil, err
	}

	wasExpired := lastExpEpoch > 0
	if _, err := tx.ExecContext(ctx,
		`UPDATE tasks
		 SET owner = ?, epoch = epoch + 1, attempts = attempts + 1,
		     state = 'leased',
		     expires_at = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND),
		     last_expired_owner = NULL, last_expired_epoch = 0, last_expired_at = NULL
		 WHERE id = ?`,
		workerID, ttlMicros, id,
	); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return nil, err
	}

	var newExpires, serverNow time.Time
	if err := tx.QueryRowContext(ctx, `SELECT expires_at, NOW(6) FROM tasks WHERE id = ?`, id).Scan(&newExpires, &serverNow); err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return nil, err
	}

	claimed := &ClaimedTask{
		ID:              id,
		Payload:         payload,
		Owner:           workerID,
		Epoch:           epoch + 1,
		LastSeq:         lastSeq,
		Attempts:        attempts + 1,
		OwnerLostCount:  ownerLost,
		ExpiresAt:       newExpires.UTC(),
		ServerNow:       serverNow.UTC(),
		Deadline:        deadline.UTC(),
		WasExpiredLease: wasExpired,
		PrevOwner:       lastExpOwner.String,
		PrevEpoch:       lastExpEpoch,
	}
	if lastExpAt.Valid {
		claimed.PrevLeaseExpires = lastExpAt.Time.UTC()
	}
	return claimed, nil
}

// RenewLease extends expires_at using MySQL NOW(6). When fencing is enabled,
// 0 matched rows means ownership has been lost and ErrOwnershipLost is returned.
func (s *Store) RenewLease(ctx context.Context, taskID string, epoch int64, leaseTTL time.Duration) error {
	ttlMicros := leaseTTL.Microseconds()
	var (
		res sql.Result
		err error
	)
	if s.switches.DisableFencing {
		res, err = s.db.ExecContext(ctx,
			`UPDATE tasks SET expires_at = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)
			 WHERE id = ? AND state = 'leased'`,
			ttlMicros, taskID,
		)
	} else {
		res, err = s.db.ExecContext(ctx,
			`UPDATE tasks SET expires_at = DATE_ADD(NOW(6), INTERVAL ? MICROSECOND)
			 WHERE id = ? AND epoch = ? AND state = 'leased'`,
			ttlMicros, taskID, epoch,
		)
	}
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		s.zeroRowsRenew.Add(1)
		return ErrOwnershipLost
	}
	return nil
}

// RenewLeaseUntil sets expires_at to an explicit UTC timestamp. Primarily used
// by tests demonstrating clientFoundRows=false false-positive 0-row errors when
// renewing with an identical timestamp value.
func (s *Store) RenewLeaseUntil(ctx context.Context, taskID string, epoch int64, expiresAt time.Time) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE tasks SET expires_at = ? WHERE id = ? AND epoch = ? AND state = 'leased'`,
		expiresAt.UTC().Truncate(time.Microsecond), taskID, epoch,
	)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		s.zeroRowsRenew.Add(1)
		return ErrOwnershipLost
	}
	return nil
}

// CommitStep atomically locks the task row (verifying epoch unless DisableFencing
// is set) and appends the step record into step_log.
func (s *Store) CommitStep(ctx context.Context, in CommitStepInput) (StepRecord, error) {
	stepHash := ComputeStepHash(in.TaskID, in.Seq, in.PrevHash, in.SnapshotHash, in.StateJSON)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return StepRecord{}, err
	}

	if s.switches.DisableFencing {
		if _, err := tx.ExecContext(ctx,
			`UPDATE tasks SET last_seq = GREATEST(last_seq, ?) WHERE id = ?`,
			in.Seq, in.TaskID,
		); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return StepRecord{}, err
		}
	} else {
		res, err := tx.ExecContext(ctx,
			`UPDATE tasks SET last_seq = ? WHERE id = ? AND epoch = ? AND state = 'leased'`,
			in.Seq, in.TaskID, in.Epoch,
		)
		if err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return StepRecord{}, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			rollbackQuiet(tx)
			return StepRecord{}, err
		}
		if affected == 0 {
			s.zeroRowsCommit.Add(1)
			rollbackQuiet(tx)
			return StepRecord{}, ErrOwnershipLost
		}
	}

	res, err := tx.ExecContext(ctx,
		`INSERT INTO step_log (task_id, seq, epoch, snapshot_hash, prev_hash, step_hash, state_json)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		in.TaskID, in.Seq, in.Epoch, in.SnapshotHash, in.PrevHash, stepHash, in.StateJSON,
	)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		if mysqlErrCode(err) == 1062 {
			return StepRecord{}, ErrDuplicateStep
		}
		return StepRecord{}, err
	}
	id, _ := res.LastInsertId()
	var committedAt time.Time
	if err := tx.QueryRowContext(ctx, `SELECT committed_at FROM step_log WHERE id = ?`, id).Scan(&committedAt); err != nil {
		rollbackQuiet(tx)
		return StepRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return StepRecord{}, err
	}
	return StepRecord{
		ID:           id,
		TaskID:       in.TaskID,
		Seq:          in.Seq,
		Epoch:        in.Epoch,
		SnapshotHash: in.SnapshotHash,
		PrevHash:     in.PrevHash,
		StepHash:     stepHash,
		StateJSON:    in.StateJSON,
		CommittedAt:  committedAt.UTC(),
	}, nil
}

// CompleteTask transitions a leased task into succeeded or failed.
func (s *Store) CompleteTask(ctx context.Context, taskID string, epoch int64, finalState verify.TaskState, lastErr string) error {
	if finalState != verify.TaskSucceeded && finalState != verify.TaskFailed {
		return fmt.Errorf("invalid completion state %q", finalState)
	}
	var errVal sql.NullString
	if lastErr != "" {
		errVal = sql.NullString{String: lastErr, Valid: true}
	}
	var (
		res sql.Result
		err error
	)
	if s.switches.DisableFencing {
		res, err = s.db.ExecContext(ctx,
			`UPDATE tasks SET state = ?, finished_at = NOW(6), last_error = ? WHERE id = ?`,
			string(finalState), errVal, taskID,
		)
	} else {
		res, err = s.db.ExecContext(ctx,
			`UPDATE tasks SET state = ?, finished_at = NOW(6), last_error = ?
			 WHERE id = ? AND epoch = ? AND state = 'leased'`,
			string(finalState), errVal, taskID, epoch,
		)
	}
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

// LoadLatestStep returns the highest-seq committed step for taskID, or nil if none.
func (s *Store) LoadLatestStep(ctx context.Context, taskID string) (*StepRecord, error) {
	var rec StepRecord
	err := s.db.QueryRowContext(ctx,
		`SELECT id, task_id, seq, epoch, snapshot_hash, prev_hash, step_hash, state_json, committed_at
		 FROM step_log
		 WHERE task_id = ?
		 ORDER BY seq DESC, id DESC
		 LIMIT 1`,
		taskID,
	).Scan(&rec.ID, &rec.TaskID, &rec.Seq, &rec.Epoch, &rec.SnapshotHash, &rec.PrevHash, &rec.StepHash, &rec.StateJSON, &rec.CommittedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rec.CommittedAt = rec.CommittedAt.UTC()
	return &rec, nil
}

// GetTask fetches one TaskRecord by ID.
func (s *Store) GetTask(ctx context.Context, taskID string) (verify.TaskRecord, error) {
	var (
		rec        verify.TaskRecord
		state      string
		owner      sql.NullString
		finishedAt sql.NullTime
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT id, state, owner, epoch, last_seq, attempts, owner_lost_count, deadline, created_at, finished_at
		 FROM tasks WHERE id = ?`,
		taskID,
	).Scan(&rec.ID, &state, &owner, &rec.Epoch, &rec.LastSeq, &rec.Attempts, &rec.OwnerLostCount, &rec.Deadline, &rec.CreatedAt, &finishedAt)
	if err != nil {
		return verify.TaskRecord{}, err
	}
	rec.State = verify.TaskState(state)
	rec.Owner = owner.String
	rec.Deadline = rec.Deadline.UTC()
	rec.CreatedAt = rec.CreatedAt.UTC()
	if finishedAt.Valid {
		t := finishedAt.Time.UTC()
		rec.FinishedAt = &t
	}
	return rec, nil
}

// ExportEvidence reads tasks, step_log, and intents from MySQL into RunEvidence
// for offline I1-I6 invariant verification.
func (s *Store) ExportEvidence(ctx context.Context) (verify.RunEvidence, error) {
	var ev verify.RunEvidence

	// 1. tasks
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, state, owner, epoch, last_seq, attempts, owner_lost_count, deadline, created_at, finished_at
		 FROM tasks ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return ev, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			r          verify.TaskRecord
			state      string
			owner      sql.NullString
			finishedAt sql.NullTime
		)
		if err := rows.Scan(&r.ID, &state, &owner, &r.Epoch, &r.LastSeq, &r.Attempts, &r.OwnerLostCount, &r.Deadline, &r.CreatedAt, &finishedAt); err != nil {
			return ev, err
		}
		r.State = verify.TaskState(state)
		r.Owner = owner.String
		r.Deadline = r.Deadline.UTC()
		r.CreatedAt = r.CreatedAt.UTC()
		if finishedAt.Valid {
			t := finishedAt.Time.UTC()
			r.FinishedAt = &t
		}
		ev.Tasks = append(ev.Tasks, r)
	}
	if err := rows.Err(); err != nil {
		return ev, err
	}

	// 2. step_log
	srows, err := s.db.QueryContext(ctx,
		`SELECT task_id, seq, epoch, snapshot_hash, prev_hash, step_hash, committed_at
		 FROM step_log ORDER BY task_id ASC, id ASC`)
	if err != nil {
		return ev, err
	}
	defer srows.Close()
	for srows.Next() {
		var r verify.StepLogRecord
		if err := srows.Scan(&r.TaskID, &r.Seq, &r.Epoch, &r.SnapshotHash, &r.PrevHash, &r.StepHash, &r.CommittedAt); err != nil {
			return ev, err
		}
		r.CommittedAt = r.CommittedAt.UTC()
		ev.StepLogs = append(ev.StepLogs, r)
	}
	if err := srows.Err(); err != nil {
		return ev, err
	}

	// 3. intents
	irows, err := s.db.QueryContext(ctx,
		`SELECT id, task_id, seq, epoch, effect_kind, status, result_hash, created_at, completed_at
		 FROM intents ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return ev, err
	}
	defer irows.Close()
	for irows.Next() {
		var (
			r           verify.IntentRecord
			kind, st    string
			resHash     sql.NullString
			completedAt sql.NullTime
		)
		if err := irows.Scan(&r.ID, &r.TaskID, &r.Seq, &r.Epoch, &kind, &st, &resHash, &r.CreatedAt, &completedAt); err != nil {
			return ev, err
		}
		r.EffectKind = verify.EffectKind(kind)
		r.Status = verify.IntentStatus(st)
		r.ResultHash = resHash.String
		r.CreatedAt = r.CreatedAt.UTC()
		if completedAt.Valid {
			t := completedAt.Time.UTC()
			r.CompletedAt = &t
		}
		ev.Intents = append(ev.Intents, r)
	}
	if err := irows.Err(); err != nil {
		return ev, err
	}

	return ev, nil
}
