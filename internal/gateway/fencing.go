package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// VerifyResult describes the outcome of a GD8 outbound lease/epoch verification.
type VerifyResult struct {
	Valid         bool
	Reason        string
	CurrentEpoch  int64
	State         string
	LookupLatency time.Duration
}

// EpochVerifier is the narrow interface isolating outbound Fencing from storage
// details (SPEC GD8). Production uses MySQLEpochVerifier (primary-key read-only
// point lookup against MySQL NOW(6)); future multi-tenant deployments can swap
// in a signed lease-ticket verifier without changing Gateway logic.
type EpochVerifier interface {
	VerifyEpoch(ctx context.Context, taskID string, epoch int64) (VerifyResult, error)
}

// MySQLEpochVerifier performs a read-only primary-key lookup against MySQL `tasks`
// using MySQL NOW(6) as the single clock authority (SPEC D2 / GD8).
type MySQLEpochVerifier struct {
	db *sql.DB
}

// NewMySQLEpochVerifier wraps a read-only/shared *sql.DB handle.
func NewMySQLEpochVerifier(db *sql.DB) (*MySQLEpochVerifier, error) {
	if db == nil {
		return nil, errors.New("mysql db is required for EpochVerifier")
	}
	return &MySQLEpochVerifier{db: db}, nil
}

// VerifyEpoch executes:
//
//	SELECT epoch, state, COALESCE(expires_at > NOW(6), 0) FROM tasks WHERE id = ?
//
// Returns Valid=true iff state=='leased', epoch matches, and expires_at > NOW(6).
func (v *MySQLEpochVerifier) VerifyEpoch(ctx context.Context, taskID string, epoch int64) (VerifyResult, error) {
	start := time.Now()
	if taskID == "" || epoch <= 0 {
		return VerifyResult{
			Valid:         false,
			Reason:        "missing_task_or_epoch",
			LookupLatency: time.Since(start),
		}, nil
	}
	var (
		dbEpoch   int64
		state     string
		unexpired int
	)
	err := v.db.QueryRowContext(ctx,
		`SELECT epoch, state, COALESCE(expires_at > NOW(6), 0) FROM tasks WHERE id = ?`,
		taskID,
	).Scan(&dbEpoch, &state, &unexpired)
	lat := time.Since(start)
	if errors.Is(err, sql.ErrNoRows) {
		return VerifyResult{
			Valid:         false,
			Reason:        "task_not_found",
			LookupLatency: lat,
		}, nil
	}
	if err != nil {
		return VerifyResult{LookupLatency: lat}, fmt.Errorf("verify epoch PK lookup: %w", err)
	}
	if state != "leased" {
		return VerifyResult{
			Valid:         false,
			Reason:        "state_not_leased",
			CurrentEpoch:  dbEpoch,
			State:         state,
			LookupLatency: lat,
		}, nil
	}
	if dbEpoch != epoch {
		return VerifyResult{
			Valid:         false,
			Reason:        "stale_epoch",
			CurrentEpoch:  dbEpoch,
			State:         state,
			LookupLatency: lat,
		}, nil
	}
	if unexpired != 1 {
		return VerifyResult{
			Valid:         false,
			Reason:        "lease_expired",
			CurrentEpoch:  dbEpoch,
			State:         state,
			LookupLatency: lat,
		}, nil
	}
	return VerifyResult{
		Valid:         true,
		CurrentEpoch:  dbEpoch,
		State:         state,
		LookupLatency: lat,
	}, nil
}
