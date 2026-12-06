package gateway

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/secacy/agent-harness/internal/gateway/gwverify"
)

// TokenAlgo selects the ITPM/OTPM rate-limiting algorithm in Redis Lua (GD3 / GE1).
type TokenAlgo string

const (
	TokenAlgoSlidingBuckets TokenAlgo = "sliding_buckets"  // Conservative O(N_sub) sub-bucket sliding window
	TokenAlgoDebtGCRA       TokenAlgo = "debt_gcra"        // Debt GCRA (allow when TAT <= now, advance TAT by cost/rate)
	TokenAlgoSmallBurstGCRA TokenAlgo = "small_burst_gcra" // Control: small-tau standard GCRA (livelocks large requests)
	TokenAlgoRPMOnly        TokenAlgo = "rpm_only"         // Control: ignore ITPM/OTPM completely
)

// SettlementKind matches Q6 settlement outcomes in docs/distributed/llm-gateway-spec.md.
type SettlementKind string

const (
	SettleOK                  SettlementKind = "settled_ok"
	SettleRefundTokens        SettlementKind = "refund_tokens"
	SettleRefundAll           SettlementKind = "refund_all"
	SettleUnknownConservative SettlementKind = "unknown_conservative"
)

// BucketKey identifies a quota bucket with Redis Cluster hash-tag compatibility.
type BucketKey struct {
	Provider   string
	Model      string
	QuotaGroup string
}

// BucketLimits defines the active 4D limits for a BucketKey.
type BucketLimits struct {
	Window         time.Duration
	RPM            int
	ITPM           int64
	OTPM           int64
	MaxConcurrency int
}

// ReserveRequest specifies a 4D atomic reservation attempt.
type ReserveRequest struct {
	ResID               string
	KeyID               string
	Bucket              BucketKey
	Limits              BucketLimits
	EstITPM             int64
	EstOTPM             int64
	ConcurrencyTTL      time.Duration // 0 disables TTL expiry (GE5 leak control only!)
	Algo                    TokenAlgo
	SubBuckets              int  // default 20 for sliding_buckets
	SmallBurstRatioBPS      int  // default 2000 (20% of window) for small_burst_gcra
	EnableBigRequestBarrier bool // prevents small requests starving large-context requests under sliding_buckets
}

// ReserveResult captures the outcome of a Redis Lua reservation attempt.
type ReserveResult struct {
	Allowed    bool
	RetryAfter time.Duration
	DeniedBy   string // "rpm" | "itpm" | "otpm" | "concurrency" | "itpm_livelock" | "otpm_livelock"
	RedisNow   time.Time
	InFlight   int
}

// RedisQuotaStore executes atomic 4D reserve / renew / settle Lua scripts on Redis
// and maintains an optional in-memory audit log of reservations for offline Q6 verification.
type RedisQuotaStore struct {
	rdb       *redis.Client
	keyPrefix string

	mu    sync.Mutex
	audit map[string]*gwverify.ReservationRecord
	order []string
}

// NewRedisQuotaStore creates a RedisQuotaStore using keyPrefix for namespace isolation.
func NewRedisQuotaStore(rdb *redis.Client, keyPrefix string) *RedisQuotaStore {
	if keyPrefix == "" {
		keyPrefix = "llmgw"
	}
	return &RedisQuotaStore{
		rdb:       rdb,
		keyPrefix: keyPrefix,
		audit:     make(map[string]*gwverify.ReservationRecord),
	}
}

func (s *RedisQuotaStore) keysFor(b BucketKey) []string {
	// Hash tag {provider:model:quota_group} keeps all keys in one Redis Cluster slot (GD2).
	tag := fmt.Sprintf("%s:{%s:%s:%s}", s.keyPrefix, b.Provider, b.Model, b.QuotaGroup)
	return []string{
		tag + ":rpm",
		tag + ":itpm",
		tag + ":otpm",
		tag + ":conc",
		tag + ":res",
		tag + ":big",
	}
}

// ResetBucket deletes all Redis keys for the given bucket (used in tests).
func (s *RedisQuotaStore) ResetBucket(ctx context.Context, b BucketKey) error {
	return s.rdb.Del(ctx, s.keysFor(b)...).Err()
}

// InFlightCount returns the current live concurrency count in Redis (purging expired leases).
func (s *RedisQuotaStore) InFlightCount(ctx context.Context, b BucketKey, purgeExpired bool) (int64, error) {
	keys := s.keysFor(b)
	res, err := luaInFlightScript.Run(ctx, s.rdb, []string{keys[3]}, boolToInt(purgeExpired)).Int64()
	return res, err
}

// Reserve atomically checks and reserves RPM, ITPM, OTPM, and concurrency in Redis.
func (s *RedisQuotaStore) Reserve(ctx context.Context, req ReserveRequest) (ReserveResult, error) {
	if req.Limits.Window <= 0 {
		req.Limits.Window = 60 * time.Second
	}
	if req.Algo == "" {
		req.Algo = TokenAlgoSlidingBuckets
	}
	if req.SubBuckets <= 0 {
		req.SubBuckets = 20
	}
	if req.SmallBurstRatioBPS <= 0 {
		req.SmallBurstRatioBPS = 2000
	}

	keys := s.keysFor(req.Bucket)
	raw, err := luaReserveScript.Run(ctx, s.rdb, keys,
		req.ResID,
		req.Limits.Window.Microseconds(),
		req.Limits.RPM,
		req.Limits.ITPM,
		req.Limits.OTPM,
		req.Limits.MaxConcurrency,
		req.EstITPM,
		req.EstOTPM,
		req.ConcurrencyTTL.Microseconds(),
		string(req.Algo),
		req.SubBuckets,
		req.SmallBurstRatioBPS,
		boolToInt(req.EnableBigRequestBarrier),
	).Slice()
	if err != nil {
		return ReserveResult{}, fmt.Errorf("redis reserve lua: %w", err)
	}
	if len(raw) < 5 {
		return ReserveResult{}, fmt.Errorf("unexpected lua reserve reply len %d", len(raw))
	}

	allowed := toInt64(raw[0]) == 1
	waitUS := toInt64(raw[1])
	reason := toString(raw[2])
	nowUS := toInt64(raw[3])
	inFlight := int(toInt64(raw[4]))
	redisNow := time.UnixMicro(nowUS).UTC()

	res := ReserveResult{
		Allowed:    allowed,
		RetryAfter: time.Duration(waitUS) * time.Microsecond,
		DeniedBy:   reason,
		RedisNow:   redisNow,
		InFlight:   inFlight,
	}
	if allowed {
		res.DeniedBy = ""
		s.mu.Lock()
		if _, exists := s.audit[req.ResID]; !exists {
			s.audit[req.ResID] = &gwverify.ReservationRecord{
				ResID:        req.ResID,
				QuotaGroup:   req.Bucket.QuotaGroup,
				KeyID:        req.KeyID,
				ReservedAt:   redisNow,
				TTL:          req.ConcurrencyTTL,
				ReservedITPM: req.EstITPM,
				ReservedOTPM: req.EstOTPM,
			}
			s.order = append(s.order, req.ResID)
		}
		s.mu.Unlock()
	}
	return res, nil
}

// RenewConcurrency extends an active concurrency lease by ttl (Watchdog for long inference, GE5).
// Returns false if the lease already expired or was settled.
func (s *RedisQuotaStore) RenewConcurrency(ctx context.Context, b BucketKey, resID string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		return false, nil
	}
	keys := s.keysFor(b)
	raw, err := luaRenewScript.Run(ctx, s.rdb, []string{keys[3], keys[4]}, resID, ttl.Microseconds()).Slice()
	if err != nil {
		return false, fmt.Errorf("redis renew lua: %w", err)
	}
	if len(raw) < 1 {
		return false, nil
	}
	return toInt64(raw[0]) == 1, nil
}

// Settle idempotently settles a reservation in Redis, adjusting ITPM/OTPM and releasing concurrency.
// Returns true if this call performed the settlement, false if already settled/missing.
func (s *RedisQuotaStore) Settle(
	ctx context.Context,
	b BucketKey,
	resID string,
	kind SettlementKind,
	actualITPM, actualOTPM int64,
	limits BucketLimits,
) (bool, error) {
	if limits.Window <= 0 {
		limits.Window = 60 * time.Second
	}
	keys := s.keysFor(b)
	raw, err := luaSettleScript.Run(ctx, s.rdb, keys,
		resID,
		string(kind),
		actualITPM,
		actualOTPM,
		limits.Window.Microseconds(),
		limits.ITPM,
		limits.OTPM,
		limits.RPM,
	).Slice()
	if err != nil {
		return false, fmt.Errorf("redis settle lua: %w", err)
	}
	if len(raw) < 3 {
		return false, fmt.Errorf("unexpected lua settle reply len %d", len(raw))
	}
	settled := toInt64(raw[0]) == 1
	nowUS := toInt64(raw[2])
	settledAt := time.UnixMicro(nowUS).UTC()

	if settled {
		s.mu.Lock()
		if rec, ok := s.audit[resID]; ok {
			rec.SettledAt = &settledAt
			rec.SettlementCount++
			rec.SettlementKind = string(kind)
		}
		s.mu.Unlock()
	}
	return settled, nil
}

// SyncITPMUsed synchronizes the sliding_buckets ITPM usage floor in Redis with an
// upstream X-Ratelimit-Remaining-Tokens calibration. When monotonicOnly is true (GD5),
// it only raises Redis usage (never rolls back on stale out-of-order headers).
func (s *RedisQuotaStore) SyncITPMUsed(ctx context.Context, b BucketKey, window time.Duration, subBuckets int, targetUsed int64, monotonicOnly bool) error {
	if window <= 0 {
		window = 60 * time.Second
	}
	if subBuckets <= 0 {
		subBuckets = 20
	}
	if targetUsed < 0 {
		targetUsed = 0
	}
	keys := s.keysFor(b)
	return luaSyncITPMUsedScript.Run(ctx, s.rdb, []string{keys[1]},
		window.Microseconds(),
		subBuckets,
		targetUsed,
		boolToInt(monotonicOnly),
	).Err()
}

// AuditReservations returns a snapshot of all recorded reservations for Q6 offline verification.
func (s *RedisQuotaStore) AuditReservations() []gwverify.ReservationRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]gwverify.ReservationRecord, 0, len(s.order))
	for _, id := range s.order {
		rec := *s.audit[id]
		out = append(out, rec)
	}
	return out
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}

func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(v)
	}
}

var luaInFlightScript = redis.NewScript(`
local conc_key = KEYS[1]
local purge = tonumber(ARGV[1])
if purge == 1 then
  local t = redis.call('TIME')
  local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])
  redis.call('ZREMRANGEBYSCORE', conc_key, '-inf', now_us)
end
return redis.call('ZCARD', conc_key)
`)

var luaReserveScript = redis.NewScript(`
local rpm_key  = KEYS[1]
local itpm_key = KEYS[2]
local otpm_key = KEYS[3]
local conc_key = KEYS[4]
local res_key  = KEYS[5]
local big_key  = KEYS[6]

local res_id        = ARGV[1]
local window_us     = tonumber(ARGV[2])
local rpm_limit     = tonumber(ARGV[3])
local itpm_limit    = tonumber(ARGV[4])
local otpm_limit    = tonumber(ARGV[5])
local max_conc      = tonumber(ARGV[6])
local est_itpm      = tonumber(ARGV[7])
local est_otpm      = tonumber(ARGV[8])
local conc_ttl_us   = tonumber(ARGV[9])
local algo          = ARGV[10]
local sub_buckets   = tonumber(ARGV[11])
local burst_bps     = tonumber(ARGV[12])
local use_barrier   = tonumber(ARGV[13]) == 1

local t = redis.call('TIME')
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])

-- Idempotent check
if redis.call('HEXISTS', res_key, res_id) == 1 then
  local cur = redis.call('ZCARD', conc_key)
  return {1, 0, 'ok', now_us, cur}
end

-- 1. Concurrency lease check
if conc_ttl_us > 0 then
  redis.call('ZREMRANGEBYSCORE', conc_key, '-inf', now_us)
end
local in_flight = redis.call('ZCARD', conc_key)
if max_conc > 0 and in_flight >= max_conc then
  local soonest = redis.call('ZRANGE', conc_key, 0, 0, 'WITHSCORES')
  local wait_us = 25000
  if #soonest >= 2 then
    local rem = tonumber(soonest[2]) - now_us
    if rem > 0 and rem < wait_us then
      wait_us = rem
    end
  end
  return {0, wait_us, 'concurrency', now_us, in_flight}
end

-- 2. RPM strict GCRA (cost=1, tau=0 => provably <= rpm_limit in every sliding window W)
local new_rpm_tat = 0
if rpm_limit > 0 then
  local rpm_emit = math.ceil(window_us / rpm_limit)
  local rpm_tat = tonumber(redis.call('GET', rpm_key) or '0')
  if rpm_tat > now_us then
    return {0, rpm_tat - now_us, 'rpm', now_us, in_flight}
  end
  new_rpm_tat = now_us + rpm_emit
end

-- Helper for sliding_buckets dimension check
local bucket_us = math.max(1, math.floor(window_us / sub_buckets))
local cur_bkt = math.floor(now_us / bucket_us)
local min_keep_bkt = cur_bkt - sub_buckets

local function check_sliding_bucket(hash_key, limit, cost, dim_name)
  if limit <= 0 or cost <= 0 then
    return true, 0, ''
  end
  if cost > limit then
    return false, window_us, dim_name .. '_exceeds_limit'
  end
  local all = redis.call('HGETALL', hash_key)
  local used = 0
  local active = {}
  local stale = {}
  for i = 1, #all, 2 do
    local b = tonumber(all[i])
    local v = tonumber(all[i + 1])
    if b < min_keep_bkt then
      table.insert(stale, all[i])
    elseif v > 0 then
      used = used + v
      table.insert(active, {b, v})
    end
  end
  if #stale > 0 then
    redis.call('HDEL', hash_key, unpack(stale))
  end
  if used + cost <= limit then
    return true, 0, ''
  end
  -- Compute minimal wait until enough oldest sub-buckets expire
  table.sort(active, function(a, b) return a[1] < b[1] end)
  local need = (used + cost) - limit
  local freed = 0
  local target_bkt = cur_bkt
  for _, pair in ipairs(active) do
    freed = freed + pair[2]
    target_bkt = pair[1]
    if freed >= need then
      break
    end
  end
  local expire_at = (target_bkt + sub_buckets + 1) * bucket_us
  local wait_us = expire_at - now_us
  if wait_us < 1000 then wait_us = 1000 end
  return false, wait_us, dim_name
end

local function check_gcra_token(str_key, limit, cost, dim_name, is_small_burst)
  if limit <= 0 or cost <= 0 then
    return true, 0, '', 0
  end
  local cost_time = math.ceil((cost * window_us) / limit)
  local tat = tonumber(redis.call('GET', str_key) or '0')
  if is_small_burst then
    local tau = math.floor((window_us * burst_bps) / 10000)
    if cost_time > tau then
      return false, window_us, dim_name .. '_livelock', 0
    end
    local base = tat
    if base < now_us then base = now_us end
    local new_tat = base + cost_time
    if new_tat > now_us + tau then
      return false, new_tat - (now_us + tau), dim_name, 0
    end
    return true, 0, '', new_tat
  else
    -- Debt GCRA: allow iff tat <= now_us; advance tat = now_us + cost_time
    if cost > limit then
      return false, window_us, dim_name .. '_exceeds_limit', 0
    end
    if tat > now_us then
      return false, tat - now_us, dim_name, 0
    end
    return true, 0, '', now_us + cost_time
  end
end

-- 3 & 4. ITPM and OTPM checks
local new_itpm_tat = 0
local new_otpm_tat = 0

if algo == 'sliding_buckets' then
  -- Optional head-of-line barrier so small requests don't starve a waiting large-context request.
  local is_big = use_barrier and itpm_limit > 0 and (est_itpm * 4 >= itpm_limit)
  if use_barrier and not is_big then
    local holder = redis.call('GET', big_key)
    if holder and holder ~= res_id then
      return {0, 15000, 'itpm_big_barrier', now_us, in_flight}
    end
  end
  local ok1, w1, d1 = check_sliding_bucket(itpm_key, itpm_limit, est_itpm, 'itpm')
  if not ok1 then
    if is_big and d1 == 'itpm' then
      local b_ttl_ms = math.max(50, math.min(math.ceil(w1 / 1000) + 100, math.ceil(window_us / 1000)))
      local cur_holder = redis.call('GET', big_key)
      if not cur_holder or cur_holder == res_id then
        redis.call('SET', big_key, res_id, 'PX', b_ttl_ms)
      end
    end
    return {0, w1, d1, now_us, in_flight}
  end
  local ok2, w2, d2 = check_sliding_bucket(otpm_key, otpm_limit, est_otpm, 'otpm')
  if not ok2 then return {0, w2, d2, now_us, in_flight} end
  if is_big then
    local cur_holder = redis.call('GET', big_key)
    if cur_holder == res_id then
      redis.call('DEL', big_key)
    end
  end
elseif algo == 'debt_gcra' then
  local ok1, w1, d1, t1 = check_gcra_token(itpm_key, itpm_limit, est_itpm, 'itpm', false)
  if not ok1 then return {0, w1, d1, now_us, in_flight} end
  new_itpm_tat = t1
  local ok2, w2, d2, t2 = check_gcra_token(otpm_key, otpm_limit, est_otpm, 'otpm', false)
  if not ok2 then return {0, w2, d2, now_us, in_flight} end
  new_otpm_tat = t2
elseif algo == 'small_burst_gcra' then
  local ok1, w1, d1, t1 = check_gcra_token(itpm_key, itpm_limit, est_itpm, 'itpm', true)
  if not ok1 then return {0, w1, d1, now_us, in_flight} end
  new_itpm_tat = t1
  local ok2, w2, d2, t2 = check_gcra_token(otpm_key, otpm_limit, est_otpm, 'otpm', true)
  if not ok2 then return {0, w2, d2, now_us, in_flight} end
  new_otpm_tat = t2
end
-- algo == 'rpm_only': intentionally skips ITPM/OTPM checks (GE1 control)

-- Commit all 4 dimensions atomically
local key_ttl_ms = math.max(math.floor(window_us / 1000) * 3, 15000)

if rpm_limit > 0 then
  redis.call('SET', rpm_key, tostring(new_rpm_tat), 'PX', key_ttl_ms)
end

if algo == 'sliding_buckets' then
  if itpm_limit > 0 and est_itpm > 0 then
    redis.call('HINCRBY', itpm_key, tostring(cur_bkt), est_itpm)
    redis.call('PEXPIRE', itpm_key, key_ttl_ms)
  end
  if otpm_limit > 0 and est_otpm > 0 then
    redis.call('HINCRBY', otpm_key, tostring(cur_bkt), est_otpm)
    redis.call('PEXPIRE', otpm_key, key_ttl_ms)
  end
elseif algo == 'debt_gcra' or algo == 'small_burst_gcra' then
  if itpm_limit > 0 and new_itpm_tat > 0 then
    redis.call('SET', itpm_key, tostring(new_itpm_tat), 'PX', key_ttl_ms)
  end
  if otpm_limit > 0 and new_otpm_tat > 0 then
    redis.call('SET', otpm_key, tostring(new_otpm_tat), 'PX', key_ttl_ms)
  end
end

local expire_score = 9000000000000000
if conc_ttl_us > 0 then
  expire_score = now_us + conc_ttl_us
end
redis.call('ZADD', conc_key, expire_score, res_id)
if conc_ttl_us > 0 then
  redis.call('PEXPIRE', conc_key, math.max(math.floor(conc_ttl_us / 1000) * 4, 30000))
end

local meta = string.format('%d|%d|%d|%d|%d|%s|active', est_itpm, est_otpm, cur_bkt, now_us, conc_ttl_us, algo)
redis.call('HSET', res_key, res_id, meta)
redis.call('PEXPIRE', res_key, math.max(key_ttl_ms, 60000))

return {1, 0, 'ok', now_us, in_flight + 1}
`)

var luaRenewScript = redis.NewScript(`
local conc_key = KEYS[1]
local res_key  = KEYS[2]
local res_id   = ARGV[1]
local ttl_us   = tonumber(ARGV[2])

local t = redis.call('TIME')
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])

local meta = redis.call('HGET', res_key, res_id)
if not meta or not string.find(meta, '|active$') then
  return {0, 0}
end
local score = redis.call('ZSCORE', conc_key, res_id)
if not score or tonumber(score) <= now_us then
  return {0, 0}
end

local new_expire = now_us + ttl_us
redis.call('ZADD', conc_key, 'XX', new_expire, res_id)
redis.call('PEXPIRE', conc_key, math.max(math.floor(ttl_us / 1000) * 4, 30000))
return {1, new_expire}
`)

var luaSettleScript = redis.NewScript(`
local rpm_key  = KEYS[1]
local itpm_key = KEYS[2]
local otpm_key = KEYS[3]
local conc_key = KEYS[4]
local res_key  = KEYS[5]

local res_id      = ARGV[1]
local kind        = ARGV[2]
local actual_itpm = tonumber(ARGV[3])
local actual_otpm = tonumber(ARGV[4])
local window_us   = tonumber(ARGV[5])
local itpm_limit  = tonumber(ARGV[6])
local otpm_limit  = tonumber(ARGV[7])
local rpm_limit   = tonumber(ARGV[8])

local t = redis.call('TIME')
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])

local meta = redis.call('HGET', res_key, res_id)
if not meta then
  redis.call('ZREM', conc_key, res_id)
  return {0, 'not_found', now_us}
end

local parts = {}
for tok in string.gmatch(meta, '([^|]+)') do
  table.insert(parts, tok)
end
if #parts < 7 then
  redis.call('ZREM', conc_key, res_id)
  return {0, 'corrupt_meta', now_us}
end

local res_itpm = tonumber(parts[1])
local res_otpm = tonumber(parts[2])
local bkt_id   = parts[3]
local res_at   = parts[4]
local ttl_us   = parts[5]
local algo     = parts[6]
local state    = parts[7]

if state ~= 'active' then
  return {0, 'already_settled', now_us}
end

-- Release concurrency slot immediately
redis.call('ZREM', conc_key, res_id)

local delta_itpm = 0
local delta_otpm = 0
if kind == 'settled_ok' then
  delta_itpm = actual_itpm - res_itpm
  delta_otpm = actual_otpm - res_otpm
elseif kind == 'refund_tokens' or kind == 'refund_all' then
  delta_itpm = -res_itpm
  delta_otpm = -res_otpm
elseif kind == 'unknown_conservative' then
  delta_itpm = 0
  delta_otpm = 0
end

local key_ttl_ms = math.max(math.floor(window_us / 1000) * 3, 15000)

if kind == 'refund_all' and rpm_limit > 0 then
  local rpm_emit = math.ceil(window_us / rpm_limit)
  local rpm_tat = tonumber(redis.call('GET', rpm_key) or '0')
  if rpm_tat > now_us then
    local rewound = rpm_tat - rpm_emit
    if rewound < now_us then rewound = now_us end
    redis.call('SET', rpm_key, tostring(rewound), 'PX', key_ttl_ms)
  end
end

local function adjust_sliding_bucket(hash_key, delta)
  if delta == 0 then return end
  if redis.call('HEXISTS', hash_key, bkt_id) == 0 then
    if delta > 0 then
      redis.call('HINCRBY', hash_key, bkt_id, delta)
      redis.call('PEXPIRE', hash_key, key_ttl_ms)
    end
    return
  end
  local nv = redis.call('HINCRBY', hash_key, bkt_id, delta)
  if nv < 0 then
    redis.call('HSET', hash_key, bkt_id, 0)
  end
  redis.call('PEXPIRE', hash_key, key_ttl_ms)
end

local function adjust_gcra_tat(str_key, limit, delta)
  if limit <= 0 or delta == 0 then return end
  local tat = tonumber(redis.call('GET', str_key) or '0')
  local delta_us = math.floor((delta * window_us) / limit)
  local nt = tat + delta_us
  if delta < 0 and nt < now_us then
    nt = now_us
  end
  if nt < 0 then nt = 0 end
  redis.call('SET', str_key, tostring(nt), 'PX', key_ttl_ms)
end

if algo == 'sliding_buckets' then
  if itpm_limit > 0 then adjust_sliding_bucket(itpm_key, delta_itpm) end
  if otpm_limit > 0 then adjust_sliding_bucket(otpm_key, delta_otpm) end
elseif algo == 'debt_gcra' or algo == 'small_burst_gcra' then
  adjust_gcra_tat(itpm_key, itpm_limit, delta_itpm)
  adjust_gcra_tat(otpm_key, otpm_limit, delta_otpm)
end

local new_meta = string.format('%s|%s|%s|%s|%s|%s|%s', parts[1], parts[2], bkt_id, res_at, ttl_us, algo, kind)
redis.call('HSET', res_key, res_id, new_meta)

return {1, kind, now_us}
`)

var luaSyncITPMUsedScript = redis.NewScript(`
local itpm_key    = KEYS[1]
local window_us   = tonumber(ARGV[1])
local sub_buckets = tonumber(ARGV[2])
local target_used = tonumber(ARGV[3])
local monotonic   = tonumber(ARGV[4]) == 1

local t = redis.call('TIME')
local now_us = tonumber(t[1]) * 1000000 + tonumber(t[2])
local bucket_us = math.max(1, math.floor(window_us / sub_buckets))
local cur_bkt = math.floor(now_us / bucket_us)
local min_keep_bkt = cur_bkt - sub_buckets
local key_ttl_ms = math.max(math.floor(window_us / 1000) * 3, 15000)

local all = redis.call('HGETALL', itpm_key)
local cur_used = 0
local stale = {}
for i = 1, #all, 2 do
  local b = tonumber(all[i])
  local v = tonumber(all[i + 1])
  if b < min_keep_bkt then
    table.insert(stale, all[i])
  elseif v > 0 then
    cur_used = cur_used + v
  end
end
if #stale > 0 then
  redis.call('HDEL', itpm_key, unpack(stale))
end

if monotonic then
  if target_used > cur_used then
    redis.call('HINCRBY', itpm_key, tostring(cur_bkt), target_used - cur_used)
    redis.call('PEXPIRE', itpm_key, key_ttl_ms)
  end
else
  -- Non-monotonic broken control (GE2): blindly overwrite active usage with header value,
  -- allowing stale out-of-order responses to roll back quota and cause over-issuance.
  redis.call('DEL', itpm_key)
  if target_used > 0 then
    redis.call('HSET', itpm_key, tostring(cur_bkt), target_used)
    redis.call('PEXPIRE', itpm_key, key_ttl_ms)
  end
end
return 1
`)
