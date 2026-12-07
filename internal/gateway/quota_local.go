package gateway

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// QuotaStore abstracts the 4D atomic quota backend so Gateway can seamlessly run
// on RedisQuotaStore, LocalQuotaStore, or FailoverQuotaStore (GD9).
type QuotaStore interface {
	Reserve(ctx context.Context, req ReserveRequest) (ReserveResult, error)
	RenewConcurrency(ctx context.Context, b BucketKey, resID string, ttl time.Duration) (bool, error)
	Settle(ctx context.Context, b BucketKey, resID string, kind SettlementKind, actualITPM, actualOTPM int64, limits BucketLimits) (bool, error)
	SyncITPMUsed(ctx context.Context, b BucketKey, window time.Duration, subBuckets int, targetUsed int64, monotonicOnly bool) error
	AuditReservations() []gwverify.ReservationRecord
}

var _ QuotaStore = (*RedisQuotaStore)(nil)

type localResMeta struct {
	bucket    BucketKey
	estITPM   int64
	estOTPM   int64
	bucketID  int64
	ttl       time.Duration
	state     string
	createdAt time.Time
}

type localBucketState struct {
	rpmTAT  time.Time
	itpmBkt map[int64]int64
	otpmBkt map[int64]int64
	conc    map[string]time.Time // resID -> expireAt
}

// LocalQuotaStore is an in-memory 4D quota store implementing the exact same
// strict RPM GCRA + conservative sub-bucket sliding window + concurrency TTL
// semantics as RedisQuotaStore, used as the fail-open fallback under GD9.
type LocalQuotaStore struct {
	mu      sync.Mutex
	buckets map[BucketKey]*localBucketState
	resMeta map[string]*localResMeta
	audit   map[string]*gwverify.ReservationRecord
	order   []string
}

// NewLocalQuotaStore constructs an empty in-memory LocalQuotaStore.
func NewLocalQuotaStore() *LocalQuotaStore {
	return &LocalQuotaStore{
		buckets: make(map[BucketKey]*localBucketState),
		resMeta: make(map[string]*localResMeta),
		audit:   make(map[string]*gwverify.ReservationRecord),
	}
}

func (l *LocalQuotaStore) getBucketLocked(b BucketKey) *localBucketState {
	st, ok := l.buckets[b]
	if !ok {
		st = &localBucketState{
			itpmBkt: make(map[int64]int64),
			otpmBkt: make(map[int64]int64),
			conc:    make(map[string]time.Time),
		}
		l.buckets[b] = st
	}
	return st
}

// Reserve enforces 4D limits locally in memory.
func (l *LocalQuotaStore) Reserve(ctx context.Context, req ReserveRequest) (ReserveResult, error) {
	if err := ctx.Err(); err != nil {
		return ReserveResult{}, err
	}
	if req.Limits.Window <= 0 {
		req.Limits.Window = 60 * time.Second
	}
	if req.SubBuckets <= 0 {
		req.SubBuckets = 20
	}

	now := time.Now().UTC()
	l.mu.Lock()
	defer l.mu.Unlock()

	st := l.getBucketLocked(req.Bucket)
	if _, exists := l.resMeta[req.ResID]; exists {
		return ReserveResult{Allowed: true, RedisNow: now, InFlight: len(st.conc)}, nil
	}

	// 1. Concurrency check (purge expired leases if TTL > 0).
	if req.ConcurrencyTTL > 0 {
		for id, exp := range st.conc {
			if !exp.After(now) {
				delete(st.conc, id)
			}
		}
	}
	inFlight := len(st.conc)
	if req.Limits.MaxConcurrency > 0 && inFlight >= req.Limits.MaxConcurrency {
		wait := 25 * time.Millisecond
		for _, exp := range st.conc {
			rem := exp.Sub(now)
			if rem > 0 && rem < wait {
				wait = rem
			}
		}
		return ReserveResult{Allowed: false, RetryAfter: wait, DeniedBy: "concurrency", RedisNow: now, InFlight: inFlight}, nil
	}

	// 2. Strict RPM GCRA (cost=1, tau=0).
	var newRPMTAT time.Time
	if req.Limits.RPM > 0 {
		emit := time.Duration(math.Ceil(float64(req.Limits.Window) / float64(req.Limits.RPM)))
		if st.rpmTAT.After(now) {
			return ReserveResult{Allowed: false, RetryAfter: st.rpmTAT.Sub(now), DeniedBy: "rpm", RedisNow: now, InFlight: inFlight}, nil
		}
		newRPMTAT = now.Add(emit)
	}

	// 3 & 4. Conservative sub-bucket sliding window for ITPM / OTPM.
	bucketUS := req.Limits.Window.Microseconds() / int64(req.SubBuckets)
	if bucketUS < 1 {
		bucketUS = 1
	}
	curBkt := now.UnixMicro() / bucketUS
	minKeep := curBkt - int64(req.SubBuckets)

	checkLocalBuckets := func(m map[int64]int64, limit, cost int64, dim string) (bool, time.Duration, string) {
		if limit <= 0 || cost <= 0 {
			return true, 0, ""
		}
		if cost > limit {
			return false, req.Limits.Window, dim + "_exceeds_limit"
		}
		var used int64
		type pair struct {
			b int64
			v int64
		}
		var active []pair
		for b, v := range m {
			if b < minKeep {
				delete(m, b)
				continue
			}
			if v > 0 {
				used += v
				active = append(active, pair{b: b, v: v})
			}
		}
		if used+cost <= limit {
			return true, 0, ""
		}
		sort.Slice(active, func(i, j int) bool { return active[i].b < active[j].b })
		need := (used + cost) - limit
		var freed int64
		targetBkt := curBkt
		for _, p := range active {
			freed += p.v
			targetBkt = p.b
			if freed >= need {
				break
			}
		}
		expireUS := (targetBkt + int64(req.SubBuckets) + 1) * bucketUS
		waitUS := expireUS - now.UnixMicro()
		if waitUS < 1000 {
			waitUS = 1000
		}
		return false, time.Duration(waitUS) * time.Microsecond, dim
	}

	if req.Algo != TokenAlgoRPMOnly {
		if ok, w, d := checkLocalBuckets(st.itpmBkt, req.Limits.ITPM, req.EstITPM, "itpm"); !ok {
			return ReserveResult{Allowed: false, RetryAfter: w, DeniedBy: d, RedisNow: now, InFlight: inFlight}, nil
		}
		if ok, w, d := checkLocalBuckets(st.otpmBkt, req.Limits.OTPM, req.EstOTPM, "otpm"); !ok {
			return ReserveResult{Allowed: false, RetryAfter: w, DeniedBy: d, RedisNow: now, InFlight: inFlight}, nil
		}
	}

	// Commit all 4 dimensions atomically.
	if req.Limits.RPM > 0 {
		st.rpmTAT = newRPMTAT
	}
	if req.Algo != TokenAlgoRPMOnly {
		if req.Limits.ITPM > 0 && req.EstITPM > 0 {
			st.itpmBkt[curBkt] += req.EstITPM
		}
		if req.Limits.OTPM > 0 && req.EstOTPM > 0 {
			st.otpmBkt[curBkt] += req.EstOTPM
		}
	}
	expAt := now.Add(100 * 365 * 24 * time.Hour)
	if req.ConcurrencyTTL > 0 {
		expAt = now.Add(req.ConcurrencyTTL)
	}
	st.conc[req.ResID] = expAt

	l.resMeta[req.ResID] = &localResMeta{
		bucket:    req.Bucket,
		estITPM:   req.EstITPM,
		estOTPM:   req.EstOTPM,
		bucketID:  curBkt,
		ttl:       req.ConcurrencyTTL,
		state:     "active",
		createdAt: now,
	}
	l.audit[req.ResID] = &gwverify.ReservationRecord{
		ResID:        req.ResID,
		QuotaGroup:   req.Bucket.QuotaGroup,
		KeyID:        req.KeyID,
		ReservedAt:   now,
		TTL:          req.ConcurrencyTTL,
		ReservedITPM: req.EstITPM,
		ReservedOTPM: req.EstOTPM,
	}
	l.order = append(l.order, req.ResID)

	return ReserveResult{Allowed: true, RedisNow: now, InFlight: len(st.conc)}, nil
}

// RenewConcurrency refreshes an active local concurrency lease.
func (l *LocalQuotaStore) RenewConcurrency(ctx context.Context, b BucketKey, resID string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, nil
	}
	now := time.Now().UTC()
	l.mu.Lock()
	defer l.mu.Unlock()
	meta, ok := l.resMeta[resID]
	if !ok || meta.state != "active" {
		return false, nil
	}
	st := l.getBucketLocked(b)
	exp, ok := st.conc[resID]
	if !ok || !exp.After(now) {
		return false, nil
	}
	st.conc[resID] = now.Add(ttl)
	return true, nil
}

// Settle idempotently settles a local reservation.
func (l *LocalQuotaStore) Settle(
	ctx context.Context,
	b BucketKey,
	resID string,
	kind SettlementKind,
	actualITPM, actualOTPM int64,
	limits BucketLimits,
) (bool, error) {
	now := time.Now().UTC()
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.getBucketLocked(b)
	delete(st.conc, resID)

	meta, ok := l.resMeta[resID]
	if !ok || meta.state != "active" {
		return false, nil
	}
	meta.state = string(kind)

	var dITPM, dOTPM int64
	switch kind {
	case SettleOK:
		dITPM = actualITPM - meta.estITPM
		dOTPM = actualOTPM - meta.estOTPM
	case SettleRefundTokens, SettleRefundAll:
		dITPM = -meta.estITPM
		dOTPM = -meta.estOTPM
	}
	if kind == SettleRefundAll && limits.RPM > 0 && limits.Window > 0 {
		emit := time.Duration(math.Ceil(float64(limits.Window) / float64(limits.RPM)))
		if st.rpmTAT.After(now) {
			rewound := st.rpmTAT.Add(-emit)
			if rewound.Before(now) {
				rewound = now
			}
			st.rpmTAT = rewound
		}
	}
	if dITPM != 0 {
		nv := st.itpmBkt[meta.bucketID] + dITPM
		if nv < 0 {
			nv = 0
		}
		st.itpmBkt[meta.bucketID] = nv
	}
	if dOTPM != 0 {
		nv := st.otpmBkt[meta.bucketID] + dOTPM
		if nv < 0 {
			nv = 0
		}
		st.otpmBkt[meta.bucketID] = nv
	}

	if rec, ok := l.audit[resID]; ok {
		tCopy := now
		rec.SettledAt = &tCopy
		rec.SettlementCount++
		rec.SettlementKind = string(kind)
	}
	return true, nil
}

// SyncITPMUsed synchronizes local bucket floor with header remaining calibration.
func (l *LocalQuotaStore) SyncITPMUsed(ctx context.Context, b BucketKey, window time.Duration, subBuckets int, targetUsed int64, monotonicOnly bool) error {
	if window <= 0 {
		window = 60 * time.Second
	}
	if subBuckets <= 0 {
		subBuckets = 20
	}
	if targetUsed < 0 {
		targetUsed = 0
	}
	now := time.Now().UTC()
	bucketUS := window.Microseconds() / int64(subBuckets)
	if bucketUS < 1 {
		bucketUS = 1
	}
	curBkt := now.UnixMicro() / bucketUS
	minKeep := curBkt - int64(subBuckets)

	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.getBucketLocked(b)
	var curUsed int64
	for bk, v := range st.itpmBkt {
		if bk < minKeep {
			delete(st.itpmBkt, bk)
			continue
		}
		if v > 0 {
			curUsed += v
		}
	}
	if monotonicOnly {
		if targetUsed > curUsed {
			st.itpmBkt[curBkt] += targetUsed - curUsed
		}
	} else {
		st.itpmBkt = make(map[int64]int64)
		if targetUsed > 0 {
			st.itpmBkt[curBkt] = targetUsed
		}
	}
	return nil
}

// AuditReservations returns all locally recorded reservation records for Q6 verification.
func (l *LocalQuotaStore) AuditReservations() []gwverify.ReservationRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]gwverify.ReservationRecord, 0, len(l.order))
	for _, id := range l.order {
		out = append(out, *l.audit[id])
	}
	return out
}

// FailoverConfig configures GD9 Redis fail-open conservative degradation and recovery.
type FailoverConfig struct {
	FailClosed    bool          // GE4 broken control: reject requests when Redis is down
	ReplicaCount  int           // known gateway replicas sharing upstream quota (default 1)
	DegradedScale float64       // local conservative multiplier (default 0.80 => limit / replicas * 0.80)
	RecoveryScale float64       // post-recovery temporary throttle multiplier for 1 window (default 0.80)
	ProbeInterval time.Duration // interval between Redis recovery PING probes while degraded (default 200ms)
	ProbeTimeout  time.Duration // timeout for recovery PING probe (default 120ms)
	OnDegrade     func(err error)
	OnRecover     func()
}

// FailoverQuotaStore wraps a primary *RedisQuotaStore with automatic fail-open
// fallback to LocalQuotaStore when Redis fails, plus a conservative 1-window
// recovery period once Redis returns (SPEC GD9).
type FailoverQuotaStore struct {
	primary *RedisQuotaStore
	local   *LocalQuotaStore
	cfg     FailoverConfig

	mu            sync.Mutex
	degraded      bool
	degradedSince time.Time
	lastProbeAt   time.Time
	recoveryUntil time.Time
	degradeCount  int
	recoverCount  int
	localRes      map[string]bool // tracks reservations originated in local mode so Settle/Renew always hit local
}

// NewFailoverQuotaStore creates a FailoverQuotaStore implementing GD9.
func NewFailoverQuotaStore(primary *RedisQuotaStore, cfg FailoverConfig) *FailoverQuotaStore {
	if cfg.ReplicaCount <= 0 {
		cfg.ReplicaCount = 1
	}
	if cfg.DegradedScale <= 0 || cfg.DegradedScale > 1 {
		cfg.DegradedScale = 0.80
	}
	if cfg.RecoveryScale <= 0 || cfg.RecoveryScale > 1 {
		cfg.RecoveryScale = 0.80
	}
	if cfg.ProbeInterval <= 0 {
		cfg.ProbeInterval = 200 * time.Millisecond
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 120 * time.Millisecond
	}
	return &FailoverQuotaStore{
		primary:  primary,
		local:    NewLocalQuotaStore(),
		cfg:      cfg,
		localRes: make(map[string]bool),
	}
}

// IsDegraded reports whether the store is currently operating in local fail-open mode.
func (f *FailoverQuotaStore) IsDegraded() bool {
	f.mu.Lock()
	d := f.degraded
	f.mu.Unlock()
	return d
}

// Stats returns degradation and recovery transition counts for observability and GE4 checks.
func (f *FailoverQuotaStore) Stats() (degraded bool, degradeCount, recoverCount int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.degraded, f.degradeCount, f.recoverCount
}

func scaleLimits(lim BucketLimits, factor float64) BucketLimits {
	out := lim
	if out.RPM > 0 {
		out.RPM = maxInt(1, int(math.Floor(float64(out.RPM)*factor)))
	}
	if out.ITPM > 0 {
		out.ITPM = maxInt64(1, int64(math.Floor(float64(out.ITPM)*factor)))
	}
	if out.OTPM > 0 {
		out.OTPM = maxInt64(1, int64(math.Floor(float64(out.OTPM)*factor)))
	}
	if out.MaxConcurrency > 0 {
		out.MaxConcurrency = maxInt(1, int(math.Floor(float64(out.MaxConcurrency)*factor)))
	}
	return out
}

func (f *FailoverQuotaStore) degradedLimits(lim BucketLimits) BucketLimits {
	factor := f.cfg.DegradedScale / float64(f.cfg.ReplicaCount)
	return scaleLimits(lim, factor)
}

func (f *FailoverQuotaStore) maybeProbeRecovery(window time.Duration) bool {
	now := time.Now().UTC()
	f.mu.Lock()
	if !f.degraded {
		f.mu.Unlock()
		return true
	}
	if now.Sub(f.lastProbeAt) < f.cfg.ProbeInterval {
		f.mu.Unlock()
		return false
	}
	f.lastProbeAt = now
	f.mu.Unlock()

	pctx, cancel := context.WithTimeout(context.Background(), f.cfg.ProbeTimeout)
	err := f.primary.rdb.Ping(pctx).Err()
	cancel()
	if err != nil {
		return false
	}

	if window <= 0 {
		window = time.Second
	}
	f.mu.Lock()
	if f.degraded {
		f.degraded = false
		f.recoverCount++
		f.recoveryUntil = time.Now().UTC().Add(window)
		cb := f.cfg.OnRecover
		f.mu.Unlock()
		if cb != nil {
			cb()
		}
		return true
	}
	f.mu.Unlock()
	return true
}

func (f *FailoverQuotaStore) enterDegraded(err error) {
	now := time.Now().UTC()
	f.mu.Lock()
	first := !f.degraded
	if first {
		f.degraded = true
		f.degradedSince = now
		f.lastProbeAt = now
		f.degradeCount++
	}
	cb := f.cfg.OnDegrade
	f.mu.Unlock()
	if first && cb != nil {
		cb(err)
	}
}

// Reserve attempts Redis first (with 1-window recovery scaling after outages),
// falling back to conservative LocalQuotaStore when Redis fails (unless FailClosed).
func (f *FailoverQuotaStore) Reserve(ctx context.Context, req ReserveRequest) (ReserveResult, error) {
	if f.cfg.FailClosed {
		return f.primary.Reserve(ctx, req)
	}

	if f.IsDegraded() && !f.maybeProbeRecovery(req.Limits.Window) {
		return f.reserveLocal(ctx, req)
	}

	// Apply conservative 1-window recovery scale right after Redis comes back (GD9).
	primaryReq := req
	f.mu.Lock()
	inRecovery := !f.recoveryUntil.IsZero() && time.Now().UTC().Before(f.recoveryUntil)
	f.mu.Unlock()
	if inRecovery {
		primaryReq.Limits = scaleLimits(req.Limits, f.cfg.RecoveryScale)
	}

	res, err := f.primary.Reserve(ctx, primaryReq)
	if err == nil {
		return res, nil
	}
	// Do not swallow caller cancellation as a Redis outage.
	if ctx.Err() != nil {
		return ReserveResult{}, err
	}
	f.enterDegraded(err)
	return f.reserveLocal(ctx, req)
}

func (f *FailoverQuotaStore) reserveLocal(ctx context.Context, req ReserveRequest) (ReserveResult, error) {
	localReq := req
	localReq.Limits = f.degradedLimits(req.Limits)
	res, err := f.local.Reserve(ctx, localReq)
	if err == nil && res.Allowed {
		f.mu.Lock()
		f.localRes[req.ResID] = true
		f.mu.Unlock()
	}
	return res, err
}

// RenewConcurrency routes renewal to whichever store owns resID.
func (f *FailoverQuotaStore) RenewConcurrency(ctx context.Context, b BucketKey, resID string, ttl time.Duration) (bool, error) {
	f.mu.Lock()
	isLocal := f.localRes[resID]
	f.mu.Unlock()
	if isLocal {
		return f.local.RenewConcurrency(ctx, b, resID, ttl)
	}
	ok, err := f.primary.RenewConcurrency(ctx, b, resID, ttl)
	if err != nil && !f.cfg.FailClosed && ctx.Err() == nil {
		f.enterDegraded(err)
	}
	return ok, err
}

// Settle routes settlement to whichever store owns resID, preserving Q6 conservation
// even across mid-flight degradation or recovery transitions.
func (f *FailoverQuotaStore) Settle(
	ctx context.Context,
	b BucketKey,
	resID string,
	kind SettlementKind,
	actualITPM, actualOTPM int64,
	limits BucketLimits,
) (bool, error) {
	f.mu.Lock()
	isLocal := f.localRes[resID]
	f.mu.Unlock()
	if isLocal {
		return f.local.Settle(ctx, b, resID, kind, actualITPM, actualOTPM, f.degradedLimits(limits))
	}
	ok, err := f.primary.Settle(ctx, b, resID, kind, actualITPM, actualOTPM, limits)
	if err != nil && !f.cfg.FailClosed && ctx.Err() == nil {
		f.enterDegraded(err)
		// If primary Redis died before Settle could land, mark audit entry expired/degraded cleanly?
		// Note: primary's ZSET lease will auto-expire within ConcurrencyTTL (Q6).
		return false, err
	}
	return ok, err
}

// SyncITPMUsed synchronizes whichever store is currently active.
func (f *FailoverQuotaStore) SyncITPMUsed(ctx context.Context, b BucketKey, window time.Duration, subBuckets int, targetUsed int64, monotonicOnly bool) error {
	if f.IsDegraded() {
		return f.local.SyncITPMUsed(ctx, b, window, subBuckets, targetUsed, monotonicOnly)
	}
	err := f.primary.SyncITPMUsed(ctx, b, window, subBuckets, targetUsed, monotonicOnly)
	if err != nil && !f.cfg.FailClosed && ctx.Err() == nil {
		f.enterDegraded(err)
		return f.local.SyncITPMUsed(ctx, b, window, subBuckets, targetUsed, monotonicOnly)
	}
	return err
}

// AuditReservations merges both primary Redis and local fallback reservation records for Q6 verification.
func (f *FailoverQuotaStore) AuditReservations() []gwverify.ReservationRecord {
	p := f.primary.AuditReservations()
	l := f.local.AuditReservations()
	out := make([]gwverify.ReservationRecord, 0, len(p)+len(l))
	out = append(out, p...)
	out = append(out, l...)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ReservedAt.Before(out[j].ReservedAt)
	})
	return out
}

// FormatDegradedNotice formats a concise alert message for operator logs.
func FormatDegradedNotice(replicaID string, err error) string {
	return fmt.Sprintf("gateway[%s] redis unreachable (%v): switching to fail-open local conservative quota", replicaID, err)
}
