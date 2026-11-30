// Package quota implements D6 global LLM rate limiting backed by MySQL 8.4:
// centralized sliding-window token allocation, batch token leasing, 429 global
// pause with exponential backoff + jitter, TPM reserve/reconcile, and circuit
// breaker admission control.
package quota

import (
	"context"
	"database/sql"
	"fmt"
)

const createQuotaBucketsSQL = `CREATE TABLE IF NOT EXISTS quota_buckets (
	bucket_id            VARCHAR(128) PRIMARY KEY,
	rpm_limit            INT NOT NULL,
	rpm_window_ms        BIGINT NOT NULL,
	tpm_limit            BIGINT NOT NULL DEFAULT 0,
	grants_json          MEDIUMTEXT NOT NULL,
	tpm_grants_json      MEDIUMTEXT NOT NULL,
	paused_until         DATETIME(6) NULL,
	consecutive_failures INT NOT NULL DEFAULT 0,
	circuit_open_until   DATETIME(6) NULL,
	updated_at           DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

// EnsureSchema creates the quota_buckets table if it does not exist.
func EnsureSchema(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, createQuotaBucketsSQL); err != nil {
		return fmt.Errorf("create quota_buckets: %w", err)
	}
	return nil
}

// ResetSchema drops and recreates quota_buckets for clean experiment runs.
func ResetSchema(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS quota_buckets"); err != nil {
		return fmt.Errorf("drop quota_buckets: %w", err)
	}
	return EnsureSchema(ctx, db)
}
