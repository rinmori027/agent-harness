package gateway

import (
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// KeyHealth represents per-key authentication health (GD10).
type KeyHealth string

const (
	KeyHealthHealthy  KeyHealth = "healthy"
	KeyHealthDisabled KeyHealth = "disabled" // 401/403 revoked; requires manual recovery
)

// GroupHealth represents per-quota_group availability (GD10, G-M0 revised).
type GroupHealth string

const (
	GroupHealthHealthy  GroupHealth = "healthy"
	GroupHealthCooling  GroupHealth = "cooling"  // 429/503 temporary cooldown
	GroupHealthDisabled GroupHealth = "disabled" // 402 insufficient balance; disables whole quota_group
)

// PoolOptions configures AIMD and header calibration behavior (GD5).
type PoolOptions struct {
	DisableAIMDAndHeaderCalibration   bool          // GE2 control: static limits only
	DisableMonotonicHeaderCalibration bool          // GE2 control: allow stale out-of-order headers to roll back remaining
	AIMDDecreaseFactor                float64       // default 0.50
	AIMDIncreaseStepRatio             float64       // default 0.05 (+5% of config limit per recovery interval)
	AIMDSuccessesPerStep              int           // default 6 consecutive 200s per additive increase
	AIMDDecreaseDebounce              time.Duration // default window/4 (prevents cascading halves from parallel 429s)
	DefaultCooldown                   time.Duration // default cooldown on 429/503 without Retry-After (default 150ms)
	MaxCooldown                       time.Duration // cap on Retry-After cooldown (default 30s)
}

type keyState struct {
	cfg    UpstreamKeyConfig
	health KeyHealth
}

type groupControl struct {
	quotaGroup string
	provider   string
	baseLimits BucketLimits

	health       GroupHealth
	coolingUntil time.Time

	// Header-calibrated upper bounds (0 = not observed / provider like DeepSeek emits no x-ratelimit-* headers).
	headerRPM  int
	headerITPM int64

	// Period remaining tracking for GD5 monotonic downward calibration.
	hasPeriod        bool
	periodResetAt    time.Time
	periodRemRPM     int
	periodRemITPM    int64
	periodHasRemRPM  bool
	periodHasRemITPM bool

	// AIMD adaptive bounds (initialized to baseLimits).
	aimdRPM        int
	aimdITPM       int64
	aimdOTPM       int64
	aimdConc       int
	lastDecreaseAt time.Time
	successStreak  int
}

// Candidate is an eligible (Key, QuotaGroup) routing option with its current effective limits.
type Candidate struct {
	Key             UpstreamKeyConfig
	EffectiveLimits BucketLimits
	RemainingHint   int64
	PeriodResetAt   time.Time
	HasPeriodRem    bool
	PeriodRemITPM   int64
	PeriodRemRPM    int
	HasPeriodRemRPM bool
}

// GroupSnapshot exposes observable health and effective limits for tests and telemetry.
type GroupSnapshot struct {
	QuotaGroup      string
	Health          GroupHealth
	CoolingUntil    time.Time
	EffectiveLimits BucketLimits
	ActiveKeys      int
	DisabledKeys    int
}

// KeyPool manages multi-key routing, two-layer health state machines (GD10),
// monotonic response-header calibration, and AIMD adaptive limiting (GD5).
type KeyPool struct {
	mu     sync.Mutex
	opts   PoolOptions
	keys   []*keyState
	keyMap map[string]*keyState
	groups map[string]*groupControl
	rr     atomic.Uint64
}

// NewKeyPool constructs a KeyPool from one or more UpstreamKeyConfig entries.
func NewKeyPool(keys []UpstreamKeyConfig, opts PoolOptions) *KeyPool {
	if opts.AIMDDecreaseFactor <= 0 || opts.AIMDDecreaseFactor >= 1 {
		opts.AIMDDecreaseFactor = 0.50
	}
	if opts.AIMDIncreaseStepRatio <= 0 {
		opts.AIMDIncreaseStepRatio = 0.05
	}
	if opts.AIMDSuccessesPerStep <= 0 {
		opts.AIMDSuccessesPerStep = 6
	}
	if opts.DefaultCooldown <= 0 {
		opts.DefaultCooldown = 150 * time.Millisecond
	}
	if opts.MaxCooldown <= 0 {
		opts.MaxCooldown = 30 * time.Second
	}

	p := &KeyPool{
		opts:   opts,
		keyMap: make(map[string]*keyState),
		groups: make(map[string]*groupControl),
	}
	for i, raw := range keys {
		kc := raw
		if kc.Provider == "" {
			kc.Provider = "deepseek"
		}
		if kc.KeyID == "" {
			kc.KeyID = "key-" + strconv.Itoa(i+1)
		}
		if kc.QuotaGroup == "" {
			kc.QuotaGroup = kc.KeyID
		}
		if kc.Limits.Window <= 0 {
			kc.Limits.Window = 60 * time.Second
		}
		ks := &keyState{cfg: kc, health: KeyHealthHealthy}
		p.keys = append(p.keys, ks)
		p.keyMap[kc.KeyID] = ks

		if _, exists := p.groups[kc.QuotaGroup]; !exists {
			p.groups[kc.QuotaGroup] = &groupControl{
				quotaGroup: kc.QuotaGroup,
				provider:   kc.Provider,
				baseLimits: kc.Limits,
				health:     GroupHealthHealthy,
				aimdRPM:    kc.Limits.RPM,
				aimdITPM:   kc.Limits.ITPM,
				aimdOTPM:   kc.Limits.OTPM,
				aimdConc:   kc.Limits.MaxConcurrency,
			}
		}
	}
	return p
}

// EffectiveLimits returns min(config, header-calibrated, AIMD) for a quota_group (GD5).
func (p *KeyPool) EffectiveLimits(quotaGroup string) BucketLimits {
	p.mu.Lock()
	defer p.mu.Unlock()
	g, ok := p.groups[quotaGroup]
	if !ok {
		return BucketLimits{}
	}
	return p.effectiveLimitsLocked(g)
}

func (p *KeyPool) effectiveLimitsLocked(g *groupControl) BucketLimits {
	eff := g.baseLimits
	if p.opts.DisableAIMDAndHeaderCalibration {
		return eff
	}
	eff.RPM = minPositiveInt(eff.RPM, g.headerRPM, g.aimdRPM)
	eff.ITPM = minPositiveInt64(eff.ITPM, g.headerITPM, g.aimdITPM)
	eff.OTPM = minPositiveInt64(eff.OTPM, 0, g.aimdOTPM)
	eff.MaxConcurrency = minPositiveInt(eff.MaxConcurrency, 0, g.aimdConc)
	return eff
}

// PickCandidates returns healthy routing candidates ordered by remaining headroom
// (with round-robin tie-breaking), plus the earliest cooldown expiry if all are cooling.
func (p *KeyPool) PickCandidates(now time.Time, excludeKeys map[string]bool, excludeGroups map[string]bool) ([]Candidate, time.Duration, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var out []Candidate
	var soonestCool time.Duration
	anyNonDisabled := false

	// Group healthy keys by quota_group so we pick one healthy key per quota_group per pass,
	// while still allowing failover to another key in the same group if the first key was 401-excluded.
	rrStart := int(p.rr.Add(1))
	n := len(p.keys)
	selectedGroup := make(map[string]bool)

	for offset := 0; offset < n; offset++ {
		ks := p.keys[(rrStart+offset)%n]
		if ks.health != KeyHealthHealthy || excludeKeys[ks.cfg.KeyID] {
			continue
		}
		g := p.groups[ks.cfg.QuotaGroup]
		if g == nil || g.health == GroupHealthDisabled || excludeGroups[g.quotaGroup] {
			continue
		}
		anyNonDisabled = true
		if g.health == GroupHealthCooling {
			if now.Before(g.coolingUntil) {
				rem := g.coolingUntil.Sub(now)
				if soonestCool == 0 || rem < soonestCool {
					soonestCool = rem
				}
				continue
			}
			// Cooldown elapsed -> automatically recover to healthy (GD10).
			g.health = GroupHealthHealthy
			g.coolingUntil = time.Time{}
		}
		if selectedGroup[g.quotaGroup] {
			continue
		}
		selectedGroup[g.quotaGroup] = true

		eff := p.effectiveLimitsLocked(g)
		if g.hasPeriod && !now.Before(g.periodResetAt) {
			g.hasPeriod = false
			g.periodHasRemITPM = false
			g.periodHasRemRPM = false
		}
		hint := eff.ITPM
		if hint <= 0 {
			hint = int64(eff.RPM) * 1000
		}
		if g.hasPeriod && g.periodHasRemITPM && g.periodRemITPM < hint {
			hint = g.periodRemITPM
		}
		out = append(out, Candidate{
			Key:             ks.cfg,
			EffectiveLimits: eff,
			RemainingHint:   hint,
			PeriodResetAt:   g.periodResetAt,
			HasPeriodRem:    g.hasPeriod && g.periodHasRemITPM,
			PeriodRemITPM:   g.periodRemITPM,
			PeriodRemRPM:    g.periodRemRPM,
			HasPeriodRemRPM: g.hasPeriod && g.periodHasRemRPM,
		})
	}

	sort.SliceStable(out, func(i, j int) bool {
		return out[i].RemainingHint > out[j].RemainingHint
	})
	return out, soonestCool, anyNonDisabled
}

// CheckPeriodRemaining checks whether header-calibrated remaining quota for the
// current reset period allows estITPM. Returns (allowed, waitDuration).
func (p *KeyPool) CheckPeriodRemaining(quotaGroup string, now time.Time, estITPM int64) (bool, time.Duration) {
	if p.opts.DisableAIMDAndHeaderCalibration {
		return true, 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	g, ok := p.groups[quotaGroup]
	if !ok || !g.hasPeriod {
		return true, 0
	}
	if !now.Before(g.periodResetAt) {
		g.hasPeriod = false
		g.periodHasRemITPM = false
		g.periodHasRemRPM = false
		return true, 0
	}
	wait := g.periodResetAt.Sub(now)
	if wait < 5*time.Millisecond {
		wait = 5 * time.Millisecond
	}
	if g.periodHasRemRPM && g.periodRemRPM <= 0 {
		return false, wait
	}
	if g.periodHasRemITPM && estITPM > g.periodRemITPM {
		return false, wait
	}
	return true, 0
}

// ConsumePeriodRemaining deducts newly dispatched tokens from the period remaining tracker.
func (p *KeyPool) ConsumePeriodRemaining(quotaGroup string, now time.Time, estITPM int64) {
	if p.opts.DisableAIMDAndHeaderCalibration {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	g, ok := p.groups[quotaGroup]
	if !ok || !g.hasPeriod || !now.Before(g.periodResetAt) {
		return
	}
	if g.periodHasRemRPM && g.periodRemRPM > 0 {
		g.periodRemRPM--
	}
	if g.periodHasRemITPM {
		g.periodRemITPM -= estITPM
		if g.periodRemITPM < 0 {
			g.periodRemITPM = 0
		}
	}
}

// ObserveSuccess updates monotonic rate-limit header calibration and AIMD additive increase.
// Returns (headerSyncUsed, syncedUsedITPM) when a response header provides remaining tokens.
func (p *KeyPool) ObserveSuccess(quotaGroup string, hdr http.Header, now time.Time) (hasSync bool, syncedUsedITPM int64, effectiveLimit BucketLimits) {
	p.mu.Lock()
	defer p.mu.Unlock()
	g, ok := p.groups[quotaGroup]
	if !ok {
		return false, 0, BucketLimits{}
	}
	if p.opts.DisableAIMDAndHeaderCalibration {
		return false, 0, g.baseLimits
	}

	// 1. Parse standard OpenAI/Anthropic rate-limit headers if present (DeepSeek emits none).
	hasSync, syncedUsedITPM = p.applyRateLimitHeadersLocked(g, hdr, now)

	// 2. AIMD additive increase after sustained successes.
	g.successStreak++
	if g.successStreak >= p.opts.AIMDSuccessesPerStep {
		g.successStreak = 0
		if g.baseLimits.RPM > 0 && g.aimdRPM < g.baseLimits.RPM {
			step := maxInt(1, int(math.Ceil(float64(g.baseLimits.RPM)*p.opts.AIMDIncreaseStepRatio)))
			g.aimdRPM = minInt(g.baseLimits.RPM, g.aimdRPM+step)
		}
		if g.baseLimits.ITPM > 0 && g.aimdITPM < g.baseLimits.ITPM {
			step := maxInt64(1, int64(math.Ceil(float64(g.baseLimits.ITPM)*p.opts.AIMDIncreaseStepRatio)))
			g.aimdITPM = minInt64(g.baseLimits.ITPM, g.aimdITPM+step)
		}
		if g.baseLimits.OTPM > 0 && g.aimdOTPM < g.baseLimits.OTPM {
			step := maxInt64(1, int64(math.Ceil(float64(g.baseLimits.OTPM)*p.opts.AIMDIncreaseStepRatio)))
			g.aimdOTPM = minInt64(g.baseLimits.OTPM, g.aimdOTPM+step)
		}
		if g.baseLimits.MaxConcurrency > 0 && g.aimdConc < g.baseLimits.MaxConcurrency {
			g.aimdConc = minInt(g.baseLimits.MaxConcurrency, g.aimdConc+1)
		}
	}

	return hasSync, syncedUsedITPM, p.effectiveLimitsLocked(g)
}

// ObserveThrottle handles upstream 429/503: enters cooling, applies AIMD multiplicative decrease,
// and calibrates headers if present.
func (p *KeyPool) ObserveThrottle(quotaGroup string, hdr http.Header, now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	g, ok := p.groups[quotaGroup]
	if !ok {
		return p.opts.DefaultCooldown
	}

	cooldown := parseRetryAfter(hdr.Get("Retry-After"), now)
	if cooldown <= 0 {
		cooldown = p.opts.DefaultCooldown
	}
	if cooldown > p.opts.MaxCooldown {
		cooldown = p.opts.MaxCooldown
	}

	// Always respect cooling state for failover (GD10), even if AIMD is disabled.
	g.health = GroupHealthCooling
	until := now.Add(cooldown)
	if until.After(g.coolingUntil) {
		g.coolingUntil = until
	}

	if p.opts.DisableAIMDAndHeaderCalibration {
		return cooldown
	}

	p.applyRateLimitHeadersLocked(g, hdr, now)
	g.successStreak = 0

	debounce := p.opts.AIMDDecreaseDebounce
	if debounce <= 0 {
		debounce = g.baseLimits.Window / 4
		if debounce < 50*time.Millisecond {
			debounce = 50 * time.Millisecond
		}
	}
	if g.lastDecreaseAt.IsZero() || now.Sub(g.lastDecreaseAt) >= debounce {
		g.lastDecreaseAt = now
		if g.baseLimits.RPM > 0 {
			g.aimdRPM = maxInt(1, int(math.Floor(float64(g.aimdRPM)*p.opts.AIMDDecreaseFactor)))
		}
		if g.baseLimits.ITPM > 0 {
			g.aimdITPM = maxInt64(100, int64(math.Floor(float64(g.aimdITPM)*p.opts.AIMDDecreaseFactor)))
		}
		if g.baseLimits.OTPM > 0 {
			g.aimdOTPM = maxInt64(50, int64(math.Floor(float64(g.aimdOTPM)*p.opts.AIMDDecreaseFactor)))
		}
		if g.baseLimits.MaxConcurrency > 0 {
			g.aimdConc = maxInt(1, int(math.Floor(float64(g.aimdConc)*p.opts.AIMDDecreaseFactor)))
		}
	}
	return cooldown
}

// DisableKey marks a specific API key disabled on 401/403 (key-level isolation, GD10).
func (p *KeyPool) DisableKey(keyID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ks, ok := p.keyMap[keyID]; ok {
		ks.health = KeyHealthDisabled
	}
}

// DisableQuotaGroup marks an entire quota_group disabled on 402 insufficient balance (GD10).
func (p *KeyPool) DisableQuotaGroup(quotaGroup string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if g, ok := p.groups[quotaGroup]; ok {
		g.health = GroupHealthDisabled
	}
}

// Snapshots returns current health and effective limits for all quota_groups.
func (p *KeyPool) Snapshots() []GroupSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]GroupSnapshot, 0, len(p.groups))
	for _, g := range p.groups {
		snap := GroupSnapshot{
			QuotaGroup:      g.quotaGroup,
			Health:          g.health,
			CoolingUntil:    g.coolingUntil,
			EffectiveLimits: p.effectiveLimitsLocked(g),
		}
		for _, k := range p.keys {
			if k.cfg.QuotaGroup != g.quotaGroup {
				continue
			}
			if k.health == KeyHealthHealthy {
				snap.ActiveKeys++
			} else {
				snap.DisabledKeys++
			}
		}
		out = append(out, snap)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].QuotaGroup < out[j].QuotaGroup })
	return out
}

func (p *KeyPool) applyRateLimitHeadersLocked(g *groupControl, hdr http.Header, now time.Time) (bool, int64) {
	if hdr == nil {
		return false, 0
	}
	if v, err := strconv.Atoi(strings.TrimSpace(hdr.Get("X-Ratelimit-Limit-Requests"))); err == nil && v > 0 {
		g.headerRPM = v
	}
	if v, err := strconv.ParseInt(strings.TrimSpace(hdr.Get("X-Ratelimit-Limit-Tokens")), 10, 64); err == nil && v > 0 {
		g.headerITPM = v
	}

	remTokStr := strings.TrimSpace(hdr.Get("X-Ratelimit-Remaining-Tokens"))
	remReqStr := strings.TrimSpace(hdr.Get("X-Ratelimit-Remaining-Requests"))
	if remTokStr == "" && remReqStr == "" {
		return false, 0
	}

	// Determine period reset timestamp.
	var resetAt time.Time
	if msStr := strings.TrimSpace(hdr.Get("X-Ratelimit-Reset-At")); msStr != "" {
		if ms, err := strconv.ParseInt(msStr, 10, 64); err == nil && ms > 0 {
			resetAt = time.UnixMilli(ms).UTC()
		}
	}
	if resetAt.IsZero() {
		if d, ok := parseResetDuration(hdr.Get("X-Ratelimit-Reset-Tokens")); ok {
			resetAt = now.Add(d)
		} else if d, ok := parseResetDuration(hdr.Get("X-Ratelimit-Reset-Requests")); ok {
			resetAt = now.Add(d)
		} else {
			resetAt = now.Add(g.baseLimits.Window)
		}
	}

	// Ignore responses from an already-expired older reset period.
	if g.hasPeriod && resetAt.Before(g.periodResetAt) {
		return false, 0
	}

	samePeriod := g.hasPeriod && resetAt.Equal(g.periodResetAt)
	if !samePeriod {
		// Entered a brand new reset period.
		g.hasPeriod = true
		g.periodResetAt = resetAt
		g.periodHasRemRPM = false
		g.periodHasRemITPM = false
	}

	if remReqStr != "" {
		if remReq, err := strconv.Atoi(remReqStr); err == nil && remReq >= 0 {
			if p.opts.DisableMonotonicHeaderCalibration || !g.periodHasRemRPM || remReq < g.periodRemRPM {
				g.periodRemRPM = remReq
				g.periodHasRemRPM = true
			}
		}
	}

	if remTokStr != "" {
		if remTok, err := strconv.ParseInt(remTokStr, 10, 64); err == nil && remTok >= 0 {
			if p.opts.DisableMonotonicHeaderCalibration || !g.periodHasRemITPM || remTok < g.periodRemITPM {
				g.periodRemITPM = remTok
				g.periodHasRemITPM = true
				effLim := p.effectiveLimitsLocked(g).ITPM
				if effLim > 0 {
					used := effLim - g.periodRemITPM
					if used < 0 {
						used = 0
					}
					return true, used
				}
			}
		}
	}
	return false, 0
}

func parseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second))
	}
	if t, err := http.ParseTime(raw); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

func parseResetDuration(raw string) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d, true
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil && secs > 0 {
		return time.Duration(secs * float64(time.Second)), true
	}
	return 0, false
}

func minPositiveInt(vals ...int) int {
	best := 0
	for _, v := range vals {
		if v > 0 && (best == 0 || v < best) {
			best = v
		}
	}
	return best
}

func minPositiveInt64(vals ...int64) int64 {
	best := int64(0)
	for _, v := range vals {
		if v > 0 && (best == 0 || v < best) {
			best = v
		}
	}
	return best
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
