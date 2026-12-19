// Package store implements the MySQL 8.4 (InnoDB) coordination storage for
// distributed task claiming, lease renewal, epoch-fenced step commits, and
// external side-effect intent records.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

// TestSwitches holds control-group toggles for reproducing expected failures
// (E1-E6) using the exact same codebase. All fields default to false and are
// ONLY honored when Config.EnableTestSwitches is explicitly set by tests.
type TestSwitches struct {
	// DisableFencing omits `AND epoch = ?` on renew, step commit, intent write,
	// and task completion (reproduces E1 zombie double-write).
	DisableFencing bool
	// DisableStepUnique omits UNIQUE(task_id, seq) on step_log so E1 control
	// runs persist duplicate step commits rather than failing with ER_DUP_ENTRY.
	DisableStepUnique bool
	// DisableClientFoundRows disables clientFoundRows=true in the MySQL DSN to
	// reproduce false-positive 0-row ownership loss on identical writes.
	DisableClientFoundRows bool
	// DisableOwnerLostQuarantine disables transitioning to quarantined when
	// owner_lost_count reaches max_owner_lost (reproduces E6 poison-task loop).
	DisableOwnerLostQuarantine bool
	// AllowMissingTimeouts allows constructing a DSN without timeout/readTimeout/
	// writeTimeout to demonstrate connection hangs under E2 blackhole proxy.
	AllowMissingTimeouts bool
	// DisableAging disables EDF aging (pure EDF) to measure long-deadline task
	// starvation vs EDF+Aging (SPEC D7).
	DisableAging bool
}

// Config configures the MySQL 8.4 connection pool and coordination store.
type Config struct {
	Host           string
	Port           int
	User           string
	Password       string
	Database       string
	Timeout        time.Duration // mandatory > 0 unless AllowMissingTimeouts
	ReadTimeout    time.Duration // mandatory > 0 unless AllowMissingTimeouts
	WriteTimeout   time.Duration // mandatory > 0 unless AllowMissingTimeouts
	MaxOpenConns   int
	MaxIdleConns   int
	// IsolationLevel optionally sets session transaction_isolation (e.g.
	// "REPEATABLE-READ" or "READ-COMMITTED"). Empty keeps MySQL 8.4 default
	// REPEATABLE-READ.
	IsolationLevel string
	// AgingFactor controls EDF aging weight in ClaimTask's ORDER BY (SPEC D7):
	// score = (deadline - NOW) - AgingFactor * (NOW - created_at).
	// Defaults to 2.0 when <= 0 (unless TestSwitches.DisableAging is true).
	AgingFactor float64

	// EnableTestSwitches must be true for TestSwitches to take effect.
	EnableTestSwitches bool
	TestSwitches       TestSwitches
}

// DefaultConfig returns a valid local MySQL 8.4 config with SPEC-mandated timeouts.
func DefaultConfig(database string) Config {
	if database == "" {
		database = "agent_harness_dist"
	}
	return Config{
		Host:         "127.0.0.1",
		Port:         3306,
		User:         "root",
		Database:     database,
		Timeout:      3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxOpenConns: 20,
		MaxIdleConns: 10,
	}
}

// BuildDSN validates SPEC-required DSN settings (clientFoundRows=true, timeout,
// readTimeout, writeTimeout) and formats a go-sql-driver/mysql DSN.
func BuildDSN(cfg Config) (string, error) {
	sw := TestSwitches{}
	if cfg.EnableTestSwitches {
		sw = cfg.TestSwitches
	}
	if !sw.AllowMissingTimeouts {
		if cfg.Timeout <= 0 || cfg.ReadTimeout <= 0 || cfg.WriteTimeout <= 0 {
			return "", errors.New("mysql DSN requires positive timeout, readTimeout, and writeTimeout (SPEC D1)")
		}
	}
	host := cfg.Host
	if host == "" {
		host = "127.0.0.1"
	}
	port := cfg.Port
	if port == 0 {
		port = 3306
	}
	user := cfg.User
	if user == "" {
		user = "root"
	}
	if cfg.Database == "" {
		return "", errors.New("mysql database name is required")
	}

	mcfg := mysql.NewConfig()
	mcfg.User = user
	mcfg.Passwd = cfg.Password
	mcfg.Net = "tcp"
	mcfg.Addr = fmt.Sprintf("%s:%d", host, port)
	mcfg.DBName = cfg.Database
	mcfg.ParseTime = true
	mcfg.Loc = time.UTC
	mcfg.ClientFoundRows = !sw.DisableClientFoundRows
	mcfg.Timeout = cfg.Timeout
	mcfg.ReadTimeout = cfg.ReadTimeout
	mcfg.WriteTimeout = cfg.WriteTimeout
	// Force MySQL session time_zone to UTC so NOW(6)/DATETIME(6) align exactly
	// with Go time.UTC regardless of the host OS timezone (caught by E7 on UTC+8).
	mcfg.Params = map[string]string{
		"time_zone": "'+00:00'",
	}
	if cfg.IsolationLevel != "" {
		mcfg.Params["transaction_isolation"] = fmt.Sprintf("'%s'", cfg.IsolationLevel)
	}
	return mcfg.FormatDSN(), nil
}

// EnsureSchema creates tasks, step_log, and intents tables if missing.
func (s *Store) EnsureSchema(ctx context.Context) error {
	stmts := schemaStatements(s.switches.DisableStepUnique)
	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("apply schema: %w", err)
		}
	}
	return nil
}

// ResetSchema drops and recreates all coordination tables cleanly for tests/experiments.
func (s *Store) ResetSchema(ctx context.Context) error {
	for _, tbl := range []string{"session_events", "repo_artifacts", "delivery_intents", "budget_reservations", "repo_nodes", "changesets", "intents", "step_log", "tasks"} {
		if _, err := s.db.ExecContext(ctx, "DROP TABLE IF EXISTS "+tbl); err != nil {
			return fmt.Errorf("drop table %s: %w", tbl, err)
		}
	}
	return s.EnsureSchema(ctx)
}

func schemaStatements(disableStepUnique bool) []string {
	uniqueClause := ", UNIQUE KEY uq_step_task_seq (task_id, seq)"
	if disableStepUnique {
		uniqueClause = ""
	}
	return []string{
		`CREATE TABLE IF NOT EXISTS tasks (
			id                 VARCHAR(128) PRIMARY KEY,
			payload            MEDIUMTEXT NOT NULL,
			state              ENUM('pending','leased','succeeded','failed','quarantined') NOT NULL DEFAULT 'pending',
			owner              VARCHAR(128) NULL,
			epoch              BIGINT NOT NULL DEFAULT 0,
			last_seq           INT NOT NULL DEFAULT 0,
			attempts           INT NOT NULL DEFAULT 0,
			owner_lost_count   INT NOT NULL DEFAULT 0,
			max_owner_lost     INT NOT NULL DEFAULT 3,
			expires_at         DATETIME(6) NULL,
			deadline           DATETIME(6) NOT NULL,
			created_at         DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			effective_rank     BIGINT NOT NULL DEFAULT 0,
			last_expired_owner VARCHAR(128) NULL,
			last_expired_epoch BIGINT NOT NULL DEFAULT 0,
			last_expired_at    DATETIME(6) NULL,
			finished_at        DATETIME(6) NULL,
			last_error         TEXT NULL,
			INDEX idx_tasks_claim (state, effective_rank, created_at),
			INDEX idx_tasks_reap (state, expires_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS step_log (
			id            BIGINT AUTO_INCREMENT PRIMARY KEY,
			task_id       VARCHAR(128) NOT NULL,
			seq           INT NOT NULL,
			epoch         BIGINT NOT NULL,
			snapshot_hash CHAR(64) NOT NULL,
			prev_hash     CHAR(64) NOT NULL,
			step_hash     CHAR(64) NOT NULL,
			state_json    MEDIUMTEXT NOT NULL,
			committed_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			INDEX idx_step_task_seq (task_id, seq)%s
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, uniqueClause),
		`CREATE TABLE IF NOT EXISTS intents (
			id           VARCHAR(128) PRIMARY KEY,
			task_id      VARCHAR(128) NOT NULL,
			seq          INT NOT NULL,
			epoch        BIGINT NOT NULL,
			effect_kind  VARCHAR(32) NOT NULL,
			status       ENUM('pending','completed','failed') NOT NULL DEFAULT 'pending',
			request_json MEDIUMTEXT NULL,
			result_json  MEDIUMTEXT NULL,
			result_hash  CHAR(64) NULL,
			created_at   DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			completed_at DATETIME(6) NULL,
			UNIQUE KEY uq_intent_task_seq_kind (task_id, seq, effect_kind),
			INDEX idx_intent_task (task_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS changesets (
			id                  VARCHAR(128) PRIMARY KEY,
			spec_sha256         CHAR(64) NOT NULL,
			title               VARCHAR(255) NOT NULL,
			status              VARCHAR(32) NOT NULL DEFAULT 'running',
			budget_limit_micros BIGINT NOT NULL DEFAULT 0,
			spent_micros        BIGINT NOT NULL DEFAULT 0,
			reserved_micros     BIGINT NOT NULL DEFAULT 0,
			unknown_micros      BIGINT NOT NULL DEFAULT 0,
			created_at          DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			updated_at          DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS repo_nodes (
			changeset_id          VARCHAR(128) NOT NULL,
			repo_id               VARCHAR(128) NOT NULL,
			module_path           VARCHAR(255) NOT NULL,
			mode                  VARCHAR(32) NOT NULL,
			state                 VARCHAR(32) NOT NULL DEFAULT 'pending',
			epoch                 BIGINT NOT NULL DEFAULT 0,
			lease_owner           VARCHAR(128) NULL,
			lease_expires_at      DATETIME(6) NULL,
			base_commit           VARCHAR(64) NOT NULL DEFAULT '',
			active_artifact_id    VARCHAR(128) NOT NULL DEFAULT '',
			last_seq              INT NOT NULL DEFAULT 0,
			last_snapshot_sha     CHAR(64) NOT NULL DEFAULT '',
			attempts              INT NOT NULL DEFAULT 0,
			pinned_upstreams_json MEDIUMTEXT NULL,
			bound_upstreams_json  MEDIUMTEXT NULL,
			last_decision         VARCHAR(32) NOT NULL DEFAULT '',
			last_feedback         MEDIUMTEXT NULL,
			budget_limit_micros   BIGINT NOT NULL DEFAULT 0,
			spent_micros          BIGINT NOT NULL DEFAULT 0,
			reserved_micros       BIGINT NOT NULL DEFAULT 0,
			unknown_micros        BIGINT NOT NULL DEFAULT 0,
			updated_at            DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
			PRIMARY KEY (changeset_id, repo_id),
			INDEX idx_repo_nodes_state (changeset_id, state),
			INDEX idx_repo_nodes_lease (changeset_id, state, lease_expires_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS repo_artifacts (
			id                 VARCHAR(128) PRIMARY KEY,
			changeset_id       VARCHAR(128) NOT NULL,
			repo_id            VARCHAR(128) NOT NULL,
			base_commit        VARCHAR(64) NOT NULL DEFAULT '',
			tree_snapshot_sha  CHAR(64) NOT NULL,
			exported_api_json  MEDIUMTEXT NULL,
			migration_contract MEDIUMTEXT NULL,
			verification_mode  VARCHAR(32) NOT NULL DEFAULT 'gowork_overlay',
			materialized_dir   TEXT NOT NULL,
			created_at         DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			INDEX idx_repo_artifacts_cs_repo (changeset_id, repo_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS session_events (
			id            BIGINT AUTO_INCREMENT PRIMARY KEY,
			changeset_id  VARCHAR(128) NOT NULL,
			repo_id       VARCHAR(128) NOT NULL,
			seq           INT NOT NULL,
			epoch         BIGINT NOT NULL,
			kind          VARCHAR(32) NOT NULL,
			snapshot_hash CHAR(64) NOT NULL DEFAULT '',
			payload_json  MEDIUMTEXT NOT NULL,
			prev_hash     CHAR(64) NOT NULL DEFAULT '',
			event_hash    CHAR(64) NOT NULL,
			committed_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			UNIQUE KEY uq_se_cs_repo_seq (changeset_id, repo_id, seq),
			INDEX idx_se_cs_repo (changeset_id, repo_id, seq)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS budget_reservations (
			id              VARCHAR(128) PRIMARY KEY,
			changeset_id    VARCHAR(128) NOT NULL,
			repo_id         VARCHAR(128) NOT NULL,
			epoch           BIGINT NOT NULL,
			reserved_micros BIGINT NOT NULL,
			actual_micros   BIGINT NOT NULL DEFAULT 0,
			status          ENUM('reserved','settled','unknown') NOT NULL DEFAULT 'reserved',
			created_at      DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			settled_at      DATETIME(6) NULL,
			INDEX idx_budget_res_cs_repo (changeset_id, repo_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS delivery_intents (
			changeset_id VARCHAR(128) NOT NULL,
			repo_id      VARCHAR(128) NOT NULL,
			branch       VARCHAR(255) NOT NULL,
			artifact_id  VARCHAR(128) NOT NULL,
			pushed_epoch BIGINT NOT NULL,
			base_commit  VARCHAR(64) NOT NULL DEFAULT '',
			pr_id        VARCHAR(128) NOT NULL DEFAULT '',
			status       ENUM('pending','drafted','publishing','ready','closed') NOT NULL DEFAULT 'pending',
			created_at   DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
			updated_at   DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
			PRIMARY KEY (changeset_id, repo_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
}

// isDeadlock / isLockTimeout inspect MySQL driver error codes (1213, 1205, 1062).
func mysqlErrCode(err error) uint16 {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}

func rollbackQuiet(tx *sql.Tx) {
	_ = tx.Rollback()
}
