package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/secacy/agent-harness/internal/dist/verify"
)

// IntentInput describes an external side-effect intent to acquire or reuse.
type IntentInput struct {
	TaskID      string
	Seq         int
	Epoch       int64
	EffectKind  verify.EffectKind
	RequestJSON string
}

// Intent represents a durable row in the intents table.
type Intent struct {
	ID          string
	TaskID      string
	Seq         int
	Epoch       int64
	EffectKind  verify.EffectKind
	Status      verify.IntentStatus
	RequestJSON string
	ResultJSON  string
	ResultHash  string
	CreatedAt   time.Time
	CompletedAt *time.Time
	// Reused is true when an existing intent row on (task_id, seq, effect_kind)
	// was found and reused (e.g. after takeover in a crash window).
	Reused bool
}

// CompleteIntentInput carries the result of an executed external side effect.
type CompleteIntentInput struct {
	IntentID   string
	TaskID     string
	Epoch      int64
	ResultJSON string
}

// DeterministicIntentID returns a stable intent identifier for (task_id, seq, effect_kind).
func DeterministicIntentID(taskID string, seq int, kind verify.EffectKind) string {
	return fmt.Sprintf("int:%s:%d:%s", taskID, seq, kind)
}

// AcquireOrReuseIntent verifies lease ownership (epoch) inside a transaction,
// then looks up or inserts the unique intent row on (task_id, seq, effect_kind).
// Takeover workers MUST reuse an existing pending intent rather than inserting a
// duplicate row (SPEC D5).
func (s *Store) AcquireOrReuseIntent(ctx context.Context, in IntentInput) (*Intent, error) {
	if in.TaskID == "" || in.Seq < 1 || in.EffectKind == "" {
		return nil, errors.New("intent requires task_id, positive seq, and effect_kind")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return nil, err
	}

	if err := s.verifyLeaseLocked(ctx, tx, in.TaskID, in.Epoch); err != nil {
		rollbackQuiet(tx)
		return nil, err
	}

	// Attempt INSERT IGNORE first instead of `SELECT ... FOR UPDATE` on a missing
	// row followed by `INSERT`. Under MySQL 8.4 REPEATABLE-READ, a locking miss
	// on `uq_intent_task_seq_kind` places compatible X gap locks on `supremum`
	// across unrelated tasks, causing immediate Error 1213 deadlocks when both
	// transactions then request insert-intention locks.
	intentID := DeterministicIntentID(in.TaskID, in.Seq, in.EffectKind)
	insRes, err := tx.ExecContext(ctx,
		`INSERT IGNORE INTO intents (id, task_id, seq, epoch, effect_kind, status, request_json)
		 VALUES (?, ?, ?, ?, ?, 'pending', ?)`,
		intentID, in.TaskID, in.Seq, in.Epoch, string(in.EffectKind), in.RequestJSON,
	)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return nil, err
	}
	inserted, _ := insRes.RowsAffected()
	if inserted == 1 {
		var createdAt time.Time
		if err := tx.QueryRowContext(ctx, `SELECT created_at FROM intents WHERE id = ?`, intentID).Scan(&createdAt); err != nil {
			rollbackQuiet(tx)
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			s.observeMySQLErr(err)
			return nil, err
		}
		return &Intent{
			ID:          intentID,
			TaskID:      in.TaskID,
			Seq:         in.Seq,
			Epoch:       in.Epoch,
			EffectKind:  in.EffectKind,
			Status:      verify.IntentPending,
			RequestJSON: in.RequestJSON,
			CreatedAt:   createdAt.UTC(),
			Reused:      false,
		}, nil
	}

	// Row already exists on (task_id, seq, effect_kind): lock the existing unique
	// record (record lock only, no supremum gap lock) and reuse it (SPEC D5).
	var (
		rec         Intent
		kind, st    string
		reqJSON     sql.NullString
		resJSON     sql.NullString
		resHash     sql.NullString
		completedAt sql.NullTime
	)
	err = tx.QueryRowContext(ctx,
		`SELECT id, task_id, seq, epoch, effect_kind, status, request_json, result_json, result_hash, created_at, completed_at
		 FROM intents
		 WHERE task_id = ? AND seq = ? AND effect_kind = ?
		 FOR UPDATE`,
		in.TaskID, in.Seq, string(in.EffectKind),
	).Scan(&rec.ID, &rec.TaskID, &rec.Seq, &rec.Epoch, &kind, &st, &reqJSON, &resJSON, &resHash, &rec.CreatedAt, &completedAt)
	if err != nil {
		s.observeMySQLErr(err)
		rollbackQuiet(tx)
		return nil, err
	}

	rec.EffectKind = verify.EffectKind(kind)
	rec.Status = verify.IntentStatus(st)
	rec.RequestJSON = reqJSON.String
	rec.ResultJSON = resJSON.String
	rec.ResultHash = resHash.String
	rec.CreatedAt = rec.CreatedAt.UTC()
	if completedAt.Valid {
		t := completedAt.Time.UTC()
		rec.CompletedAt = &t
	}
	rec.Reused = true

	// If still pending (crash window leftover), update epoch to the new owner
	// while preserving the exact same intent ID and created_at.
	if rec.Status == verify.IntentPending && rec.Epoch != in.Epoch {
		if _, err := tx.ExecContext(ctx,
			`UPDATE intents SET epoch = ? WHERE id = ?`,
			in.Epoch, rec.ID,
		); err != nil {
			s.observeMySQLErr(err)
			rollbackQuiet(tx)
			return nil, err
		}
		rec.Epoch = in.Epoch
	}
	if err := tx.Commit(); err != nil {
		s.observeMySQLErr(err)
		return nil, err
	}
	return &rec, nil
}

// CompleteIntent records the durable result of an external side effect,
// fenced by the task's current epoch.
func (s *Store) CompleteIntent(ctx context.Context, in CompleteIntentInput) error {
	if in.IntentID == "" || in.TaskID == "" {
		return errors.New("intent_id and task_id are required")
	}
	sum := sha256.Sum256([]byte(in.ResultJSON))
	resHash := hex.EncodeToString(sum[:])

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	if err := s.verifyLeaseLocked(ctx, tx, in.TaskID, in.Epoch); err != nil {
		rollbackQuiet(tx)
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE intents
		 SET status = 'completed', epoch = ?, result_json = ?, result_hash = ?, completed_at = NOW(6)
		 WHERE id = ? AND status != 'completed'`,
		in.Epoch, in.ResultJSON, resHash, in.IntentID,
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

func (s *Store) verifyLeaseLocked(ctx context.Context, tx *sql.Tx, taskID string, epoch int64) error {
	if s.switches.DisableFencing {
		return nil
	}
	var (
		curEpoch int64
		curState string
	)
	err := tx.QueryRowContext(ctx,
		`SELECT epoch, state FROM tasks WHERE id = ? FOR UPDATE`,
		taskID,
	).Scan(&curEpoch, &curState)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrOwnershipLost
	}
	if err != nil {
		s.observeMySQLErr(err)
		return err
	}
	if curState != string(verify.TaskLeased) || curEpoch != epoch {
		s.zeroRowsCommit.Add(1)
		return ErrOwnershipLost
	}
	return nil
}
