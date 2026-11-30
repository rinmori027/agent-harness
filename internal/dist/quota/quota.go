package quota

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrCircuitOpen is returned when consecutive upstream failures tripped the
	// global circuit breaker and new task admission / calls must pause.
	ErrCircuitOpen = errors.New("global LLM quota circuit breaker open")
)

// Mode selects the D6 allocation algorithm.
type Mode string

const (
	// ModeCentralized acquires 1 RPM slot per MySQL transaction using an exact
	// sliding-window grant ledger locked on the bucket row.
	ModeCentralized Mode = "centralized"
	// ModeBatchLease leases B RPM slots per MySQL transaction into the worker's
	// local cache with a bounded lease TTL; unused tokens expire automatically.
	ModeBatchLease Mode = "batch_lease"
	// ModeDisabled (TEST-ONLY CONTROL SWITCH) bypasses global quota completely
	// to reproduce E4 quota overrun and independent 429 retry storms.
	ModeDisabled Mode = "disabled"
)

// Config parameterizes a quota Client sharing a MySQL bucket row.
type Config struct {
	DB                  *sql.DB
	BucketID            string
	Mode                Mode
	RPMLimit            int
	RPMWindow           time.Duration // defaults to 60s
	TPMLimit            int64         // optional soft budget; overrun measured, not hard I4
	SafetyMargin        time.Duration // absorbs client->server dispatch skew (default 100ms)
	BatchSize           int           // B tokens leased per tx in ModeBatchLease (default 5)
	BatchLeaseTTL       time.Duration // local lease validity in ModeBatchLease (default 500ms)
	BaseBackoff         time.Duration // 429 initial pause (default 150ms)
	MaxBackoff          time.Duration // 429 max pause (default 5s)
	CircuitThreshold    int           // consecutive failures to open circuit (default 5)
	CircuitOpenDuration time.Duration // circuit open window (default 1s)
	EnableTestSwitches  bool          // required to enable ModeDisabled
}

// Grant represents one acquired LLM request permit.
type Grant struct {
	ID              string
	EstimatedTokens int64
	FromLocalBatch  bool
}

// Stats exposes coordination overhead and precision metrics for E4 comparison.
type Stats struct {
	MySQLAcquireTxs   int64
	LocalBatchHits    int64
	WastedBatchTokens int64
	PauseWaits        int64
	CircuitTrips      int64
	TotalAcquireWait  time.Duration
	Deadlocks         int64
}

type tpmEntry struct {
	At     int64 `json:"at"` // unix nanos (MySQL server time)
	Tokens int64 `json:"tokens"`
	ID     string `json:"id"`
}

// Client is a worker-local quota client coordinated through MySQL quota_buckets.
type Client struct {
	cfg Config

	mu          sync.Mutex
	localTokens int
	localExpiry time.Time
	rng         *rand.Rand
	grantSeq    atomic.Int64
	sawFailures atomic.Bool

	mysqlTxs     atomic.Int64
	localHits    atomic.Int64
	wastedTokens atomic.Int64
	pauseWaits   atomic.Int64
	circuitTrips atomic.Int64
	totalWaitNs  atomic.Int64
	deadlocks    atomic.Int64
}

// InitBucket upserts the bucket row in MySQL with the configured limits.
func InitBucket(ctx context.Context, cfg Config) error {
	if cfg.DB == nil || cfg.BucketID == "" || cfg.RPMLimit <= 0 {
		return errors.New("quota InitBucket requires DB, BucketID, and positive RPMLimit")
	}
	win := cfg.RPMWindow
	if win <= 0 {
		win = 60 * time.Second
	}
	_, err := cfg.DB.ExecContext(ctx,
		`INSERT INTO quota_buckets (bucket_id, rpm_limit, rpm_window_ms, tpm_limit, grants_json, tpm_grants_json)
		 VALUES (?, ?, ?, ?, '[]', '[]')
		 ON DUPLICATE KEY UPDATE
		   rpm_limit = VALUES(rpm_limit),
		   rpm_window_ms = VALUES(rpm_window_ms),
		   tpm_limit = VALUES(tpm_limit),
		   grants_json = '[]',
		   tpm_grants_json = '[]',
		   paused_until = NULL,
		   consecutive_failures = 0,
		   circuit_open_until = NULL,
		   updated_at = NOW(6)`,
		cfg.BucketID, cfg.RPMLimit, win.Milliseconds(), cfg.TPMLimit,
	)
	return err
}

// NewClient creates a validated worker-side quota client.
func NewClient(cfg Config) (*Client, error) {
	if cfg.Mode == "" {
		cfg.Mode = ModeCentralized
	}
	if cfg.Mode == ModeDisabled && !cfg.EnableTestSwitches {
		return nil, errors.New("ModeDisabled requires EnableTestSwitches")
	}
	if cfg.Mode != ModeDisabled && (cfg.DB == nil || cfg.BucketID == "" || cfg.RPMLimit <= 0) {
		return nil, errors.New("quota client requires DB, BucketID, and positive RPMLimit")
	}
	if cfg.RPMWindow <= 0 {
		cfg.RPMWindow = 60 * time.Second
	}
	if cfg.SafetyMargin <= 0 {
		cfg.SafetyMargin = 100 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 5
	}
	if cfg.BatchLeaseTTL <= 0 {
		cfg.BatchLeaseTTL = 400 * time.Millisecond
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 150 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	if cfg.CircuitThreshold <= 0 {
		cfg.CircuitThreshold = 5
	}
	if cfg.CircuitOpenDuration <= 0 {
		cfg.CircuitOpenDuration = time.Second
	}
	return &Client{
		cfg: cfg,
		rng: rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

// Stats returns accumulated coordination metrics for this client.
func (c *Client) Stats() Stats {
	c.mu.Lock()
	remaining := 0
	if c.localTokens > 0 && time.Now().After(c.localExpiry) {
		remaining = c.localTokens
		c.localTokens = 0
	}
	c.mu.Unlock()
	if remaining > 0 {
		c.wastedTokens.Add(int64(remaining))
	}
	return Stats{
		MySQLAcquireTxs:   c.mysqlTxs.Load(),
		LocalBatchHits:    c.localHits.Load(),
		WastedBatchTokens: c.wastedTokens.Load(),
		PauseWaits:        c.pauseWaits.Load(),
		CircuitTrips:      c.circuitTrips.Load(),
		TotalAcquireWait:  time.Duration(c.totalWaitNs.Load()),
		Deadlocks:         c.deadlocks.Load(),
	}
}

// FlushUnusedLocal accounts for any unconsumed leased tokens when a worker exits.
func (c *Client) FlushUnusedLocal() {
	c.mu.Lock()
	if c.localTokens > 0 {
		c.wastedTokens.Add(int64(c.localTokens))
		c.localTokens = 0
	}
	c.mu.Unlock()
}

// AdmissionOpen reports whether the global circuit breaker and quota pause state
// allow claiming new tasks (SPEC D6/D7 admission control).
func (c *Client) AdmissionOpen(ctx context.Context) (bool, error) {
	if c.cfg.Mode == ModeDisabled {
		return true, nil
	}
	var (
		openUntil   sql.NullTime
		pausedUntil sql.NullTime
		serverNow   time.Time
	)
	err := c.cfg.DB.QueryRowContext(ctx,
		`SELECT circuit_open_until, paused_until, NOW(6) FROM quota_buckets WHERE bucket_id = ?`,
		c.cfg.BucketID,
	).Scan(&openUntil, &pausedUntil, &serverNow)
	if err != nil {
		return false, err
	}
	if openUntil.Valid && openUntil.Time.After(serverNow) {
		return false, nil
	}
	if pausedUntil.Valid && pausedUntil.Time.After(serverNow) {
		return false, nil
	}
	return true, nil
}

// Acquire blocks until 1 global RPM permit is acquired or ctx is canceled.
func (c *Client) Acquire(ctx context.Context, estimatedTokens int64) (Grant, error) {
	if c.cfg.Mode == ModeDisabled {
		return Grant{ID: fmt.Sprintf("disabled-%d", c.grantSeq.Add(1)), EstimatedTokens: estimatedTokens}, nil
	}
	start := time.Now()
	defer func() {
		c.totalWaitNs.Add(time.Since(start).Nanoseconds())
	}()

	for {
		if err := ctx.Err(); err != nil {
			return Grant{}, err
		}

		// Fast path for ModeBatchLease: consume from local non-expired leased batch.
		if c.cfg.Mode == ModeBatchLease {
			if g, ok := c.tryLocalBatch(estimatedTokens); ok {
				return g, nil
			}
		}

		want := 1
		if c.cfg.Mode == ModeBatchLease {
			want = c.cfg.BatchSize
		}

		granted, waitDur, grantID, err := c.acquireFromMySQL(ctx, want, estimatedTokens)
		if err != nil {
			if errors.Is(err, ErrCircuitOpen) {
				return Grant{}, err
			}
			// Transient lock/deadlock error: tiny jittered retry.
			if err := sleepCtx(ctx, 15*time.Millisecond); err != nil {
				return Grant{}, err
			}
			continue
		}
		if granted > 0 {
			if c.cfg.Mode == ModeBatchLease && granted > 1 {
				c.mu.Lock()
				c.localTokens = granted - 1
				c.localExpiry = time.Now().Add(c.cfg.BatchLeaseTTL)
				c.mu.Unlock()
			}
			return Grant{
				ID:              grantID,
				EstimatedTokens: estimatedTokens,
				FromLocalBatch:  false,
			}, nil
		}

		c.pauseWaits.Add(1)
		if waitDur < 10*time.Millisecond {
			waitDur = 10 * time.Millisecond
		}
		// Add small random jitter to avoid thundering herd across 20 workers.
		waitDur += c.randDuration(25 * time.Millisecond)
		if err := sleepCtx(ctx, waitDur); err != nil {
			return Grant{}, err
		}
	}
}

func (c *Client) tryLocalBatch(estimatedTokens int64) (Grant, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.localTokens <= 0 {
		return Grant{}, false
	}
	if time.Now().After(c.localExpiry) {
		c.wastedTokens.Add(int64(c.localTokens))
		c.localTokens = 0
		return Grant{}, false
	}
	c.localTokens--
	c.localHits.Add(1)
	return Grant{
		ID:              fmt.Sprintf("local-%d", c.grantSeq.Add(1)),
		EstimatedTokens: estimatedTokens,
		FromLocalBatch:  true,
	}, true
}

func (c *Client) acquireFromMySQL(ctx context.Context, want int, estimatedTokens int64) (granted int, wait time.Duration, grantID string, err error) {
	c.mysqlTxs.Add(1)
	tx, err := c.cfg.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, "", err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		rpmLimit     int
		rpmWinMs     int64
		tpmLimit     int64
		grantsRaw    string
		tpmRaw       string
		pausedUntil  sql.NullTime
		fails        int
		circuitUntil sql.NullTime
		serverNow    time.Time
	)
	err = tx.QueryRowContext(ctx,
		`SELECT rpm_limit, rpm_window_ms, tpm_limit, grants_json, tpm_grants_json,
		        paused_until, consecutive_failures, circuit_open_until, NOW(6)
		 FROM quota_buckets
		 WHERE bucket_id = ?
		 FOR UPDATE`,
		c.cfg.BucketID,
	).Scan(&rpmLimit, &rpmWinMs, &tpmLimit, &grantsRaw, &tpmRaw, &pausedUntil, &fails, &circuitUntil, &serverNow)
	if err != nil {
		return 0, 0, "", err
	}
	if fails > 0 {
		c.sawFailures.Store(true)
	}

	if circuitUntil.Valid && circuitUntil.Time.After(serverNow) {
		return 0, 0, "", ErrCircuitOpen
	}
	if pausedUntil.Valid && pausedUntil.Time.After(serverNow) {
		return 0, pausedUntil.Time.Sub(serverNow), "", nil
	}

	// Effective sliding window adds SafetyMargin (to absorb client->LLM arrival
	// skew). For ModeBatchLease, each leased token is stamped at
	// serverNow + BatchLeaseTTL so delayed local consumption cannot overflow
	// Mock LLM's arrival sliding window!
	window := time.Duration(rpmWinMs) * time.Millisecond
	effectiveWin := window + c.cfg.SafetyMargin
	cutoffNs := serverNow.Add(-effectiveWin).UnixNano()

	var grants []int64
	if grantsRaw != "" {
		_ = json.Unmarshal([]byte(grantsRaw), &grants)
	}
	active := grants[:0]
	for _, ts := range grants {
		if ts > cutoffNs {
			active = append(active, ts)
		}
	}
	sort.Slice(active, func(i, j int) bool { return active[i] < active[j] })

	available := rpmLimit - len(active)
	if available <= 0 {
		// Compute exact time until oldest active slot exits the sliding window.
		oldest := time.Unix(0, active[0])
		releaseAt := oldest.Add(effectiveWin)
		waitDur := releaseAt.Sub(serverNow)
		if waitDur < 10*time.Millisecond {
			waitDur = 10 * time.Millisecond
		}
		return 0, waitDur, "", nil
	}

	toGrant := want
	if toGrant > available {
		toGrant = available
	}

	// Stamp grant time: for centralized = serverNow; for batch lease = serverNow + BatchLeaseTTL
	// (worst-case arrival time of the last token in the leased batch).
	stamp := serverNow
	if c.cfg.Mode == ModeBatchLease && toGrant > 1 {
		stamp = serverNow.Add(c.cfg.BatchLeaseTTL)
	}
	stampNs := stamp.UnixNano()
	for i := 0; i < toGrant; i++ {
		active = append(active, stampNs)
	}

	grantID = fmt.Sprintf("g-%d-%d", serverNow.UnixNano(), c.grantSeq.Add(1))

	// Soft TPM reservation tracking (SPEC: pre-reserve estimate, reconcile after reply).
	var tpmEntries []tpmEntry
	if tpmLimit > 0 && estimatedTokens > 0 {
		if tpmRaw != "" {
			_ = json.Unmarshal([]byte(tpmRaw), &tpmEntries)
		}
		kept := tpmEntries[:0]
		for _, e := range tpmEntries {
			if e.At > cutoffNs {
				kept = append(kept, e)
			}
		}
		tpmEntries = append(kept, tpmEntry{At: serverNow.UnixNano(), Tokens: estimatedTokens * int64(toGrant), ID: grantID})
	}

	newGrantsJSON, _ := json.Marshal(active)
	newTPMJSON := "[]"
	if len(tpmEntries) > 0 {
		b, _ := json.Marshal(tpmEntries)
		newTPMJSON = string(b)
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE quota_buckets
		 SET grants_json = ?, tpm_grants_json = ?, updated_at = NOW(6)
		 WHERE bucket_id = ?`,
		string(newGrantsJSON), newTPMJSON, c.cfg.BucketID,
	); err != nil {
		return 0, 0, "", err
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, "", err
	}
	return toGrant, 0, grantID, nil
}

// Report429 globally pauses token issuance across all workers with exponential
// backoff + random jitter, discards the caller's local batch, and trips the
// circuit breaker if consecutive failures reach CircuitThreshold.
func (c *Client) Report429(ctx context.Context, retryAfter time.Duration) error {
	if c.cfg.Mode == ModeDisabled {
		return nil
	}
	// Discard local leased tokens immediately on 429.
	c.FlushUnusedLocal()
	return c.recordFailure(ctx, true, retryAfter)
}

// ReportError records an upstream 500/transport failure toward the circuit breaker.
func (c *Client) ReportError(ctx context.Context) error {
	if c.cfg.Mode == ModeDisabled {
		return nil
	}
	return c.recordFailure(ctx, false, 0)
}

func (c *Client) recordFailure(ctx context.Context, pauseGlobal bool, retryAfter time.Duration) error {
	c.sawFailures.Store(true)
	tx, err := c.cfg.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		fails     int
		serverNow time.Time
	)
	if err := tx.QueryRowContext(ctx,
		`SELECT consecutive_failures, NOW(6) FROM quota_buckets WHERE bucket_id = ? FOR UPDATE`,
		c.cfg.BucketID,
	).Scan(&fails, &serverNow); err != nil {
		return err
	}
	fails++

	var pauseUntil any
	if pauseGlobal {
		// Exponential backoff: base * 2^(fails-1), capped at MaxBackoff, + random jitter [0, 50%].
		shift := fails - 1
		if shift > 6 {
			shift = 6
		}
		backoff := c.cfg.BaseBackoff << shift
		if backoff > c.cfg.MaxBackoff {
			backoff = c.cfg.MaxBackoff
		}
		if retryAfter > backoff {
			backoff = retryAfter
		}
		backoff += c.randDuration(backoff / 2)
		pauseUntil = serverNow.Add(backoff).UTC()
	}

	var circuitUntil any
	if fails >= c.cfg.CircuitThreshold {
		c.circuitTrips.Add(1)
		circuitUntil = serverNow.Add(c.cfg.CircuitOpenDuration).UTC()
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE quota_buckets
		 SET consecutive_failures = ?,
		     paused_until = CASE
		       WHEN ? IS NULL THEN paused_until
		       WHEN paused_until IS NULL OR ? > paused_until THEN ?
		       ELSE paused_until
		     END,
		     circuit_open_until = CASE
		       WHEN ? IS NULL THEN circuit_open_until
		       WHEN circuit_open_until IS NULL OR ? > circuit_open_until THEN ?
		       ELSE circuit_open_until
		     END,
		     updated_at = NOW(6)
		 WHERE bucket_id = ?`,
		fails,
		pauseUntil, pauseUntil, pauseUntil,
		circuitUntil, circuitUntil, circuitUntil,
		c.cfg.BucketID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// ReportSuccess resets consecutive_failures and reconciles actual vs estimated TPM.
// In steady state (no prior failures and TPMLimit == 0), this avoids extra MySQL
// transactions so ModeBatchLease preserves its ~B× coordination savings.
func (c *Client) ReportSuccess(ctx context.Context, grant Grant, actualTokens int64) error {
	if c.cfg.Mode == ModeDisabled {
		return nil
	}
	if c.cfg.TPMLimit <= 0 && !c.sawFailures.Load() {
		return nil
	}
	tx, err := c.cfg.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var (
		fails    int
		tpmLimit int64
		tpmRaw   string
	)
	if err := tx.QueryRowContext(ctx,
		`SELECT consecutive_failures, tpm_limit, tpm_grants_json
		 FROM quota_buckets WHERE bucket_id = ? FOR UPDATE`,
		c.cfg.BucketID,
	).Scan(&fails, &tpmLimit, &tpmRaw); err != nil {
		return err
	}

	needUpdate := fails > 0
	newTPMRaw := tpmRaw
	if tpmLimit > 0 && actualTokens > 0 && grant.ID != "" {
		var entries []tpmEntry
		if tpmRaw != "" {
			_ = json.Unmarshal([]byte(tpmRaw), &entries)
		}
		updated := false
		for i := range entries {
			if entries[i].ID == grant.ID {
				entries[i].Tokens = actualTokens
				updated = true
				break
			}
		}
		if !updated {
			entries = append(entries, tpmEntry{At: time.Now().UTC().UnixNano(), Tokens: actualTokens, ID: grant.ID})
		}
		b, _ := json.Marshal(entries)
		newTPMRaw = string(b)
		needUpdate = true
	}

	if !needUpdate {
		return nil
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE quota_buckets
		 SET consecutive_failures = 0, tpm_grants_json = ?, updated_at = NOW(6)
		 WHERE bucket_id = ?`,
		newTPMRaw, c.cfg.BucketID,
	); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	c.sawFailures.Store(false)
	return nil
}

// MeasureMaxSlidingTPM calculates the peak sliding-window TPM across recorded
// LLM requests so E4 can measure TPM overrun amplitude (SPEC I4 note).
func MeasureMaxSlidingTPM(reqs []struct {
	ArrivedAt time.Time
	Tokens    int64
}, window time.Duration) int64 {
	if len(reqs) == 0 {
		return 0
	}
	sorted := make([]struct {
		ArrivedAt time.Time
		Tokens    int64
	}, len(reqs))
	copy(sorted, reqs)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ArrivedAt.Before(sorted[j].ArrivedAt) })

	var maxSum, curSum int64
	left := 0
	for right := 0; right < len(sorted); right++ {
		curSum += sorted[right].Tokens
		for left <= right && !sorted[right].ArrivedAt.Before(sorted[left].ArrivedAt.Add(window)) {
			curSum -= sorted[left].Tokens
			left++
		}
		if curSum > maxSum {
			maxSum = curSum
		}
	}
	return maxSum
}

func (c *Client) randDuration(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	c.mu.Lock()
	d := time.Duration(c.rng.Int63n(int64(max)))
	c.mu.Unlock()
	return d
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
