package quota

import (
	"context"
	"crypto/tls"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/lelin1997/llm_gateway/internal/core"
)

// RedisConfig configures Redis connection options including URL, ACL credentials, DB, prefix, TLS, and timeouts.
type RedisConfig struct {
	URL          string // optional redis:// or rediss:// URL (takes precedence over Addr if set)
	Addr         string // host:port fallback (or redis:// URL for convenience)
	Username     string
	Password     string
	DB           int
	Prefix       string // default "llmgw"
	TLS          bool   // force TLS (MinVersion TLS 1.2) even when connecting via Addr
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// ParseRedisOptions converts RedisConfig into validated redis.Options and normalized key prefix.
func ParseRedisOptions(cfg RedisConfig) (*redis.Options, string, error) {
	urlStr := strings.TrimSpace(cfg.URL)
	addrStr := strings.TrimSpace(cfg.Addr)
	if urlStr == "" && (strings.HasPrefix(addrStr, "redis://") || strings.HasPrefix(addrStr, "rediss://")) {
		urlStr = addrStr
	}

	var opts *redis.Options
	if urlStr != "" {
		parsed, err := redis.ParseURL(urlStr)
		if err != nil {
			return nil, "", fmt.Errorf("parse redis url: %w", err)
		}
		opts = parsed
	} else if addrStr != "" {
		opts = &redis.Options{Addr: addrStr}
	} else {
		return nil, "", fmt.Errorf("redis url or addr is required")
	}

	if cfg.Username != "" {
		opts.Username = cfg.Username
	}
	if cfg.Password != "" {
		opts.Password = cfg.Password
	}
	if cfg.DB > 0 {
		opts.DB = cfg.DB
	}
	if cfg.DialTimeout > 0 {
		opts.DialTimeout = cfg.DialTimeout
	} else if opts.DialTimeout <= 0 {
		opts.DialTimeout = 2 * time.Second
	}
	if cfg.ReadTimeout > 0 {
		opts.ReadTimeout = cfg.ReadTimeout
	} else if opts.ReadTimeout <= 0 {
		opts.ReadTimeout = 2 * time.Second
	}
	if cfg.WriteTimeout > 0 {
		opts.WriteTimeout = cfg.WriteTimeout
	} else if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = 2 * time.Second
	}

	if cfg.TLS && opts.TLSConfig == nil {
		opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	} else if opts.TLSConfig != nil && opts.TLSConfig.MinVersion == 0 {
		opts.TLSConfig.MinVersion = tls.VersionTLS12
	}

	prefix := strings.TrimSpace(cfg.Prefix)
	if prefix == "" {
		prefix = "llmgw"
	}
	return opts, prefix, nil
}

// RedisQuotaEngine implements core.QuotaService using atomic Redis Lua scripts.
// Network/Redis failures always return errors so callers fail closed.
type RedisQuotaEngine struct {
	client *redis.Client
	prefix string
}

func NewRedisQuotaEngine(addr string, prefix string) (*RedisQuotaEngine, error) {
	return NewRedisQuotaEngineWithConfig(RedisConfig{Addr: addr, Prefix: prefix})
}

func NewRedisQuotaEngineWithConfig(cfg RedisConfig) (*RedisQuotaEngine, error) {
	opts, prefix, err := ParseRedisOptions(cfg)
	if err != nil {
		return nil, err
	}
	cl := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := cl.Ping(ctx).Err(); err != nil {
		_ = cl.Close()
		return nil, fmt.Errorf("ping redis %s: %w", opts.Addr, err)
	}
	return &RedisQuotaEngine{client: cl, prefix: prefix}, nil
}

func NewRedisQuotaEngineFromClient(client *redis.Client, prefix string) *RedisQuotaEngine {
	if prefix == "" {
		prefix = "llmgw"
	}
	return &RedisQuotaEngine{client: client, prefix: prefix}
}

func (r *RedisQuotaEngine) Close() error {
	if r != nil && r.client != nil {
		return r.client.Close()
	}
	return nil
}

var reserveLua = redis.NewScript(`
local concKey = KEYS[1]
local rpmKey = KEYS[2]
local tpmKey = KEYS[3]
local chRpmKey = KEYS[4]
local budgetKey = KEYS[5]

local nowMs = tonumber(ARGV[1])
local expireMs = tonumber(ARGV[2])
local leaseID = ARGV[3]
local concLimit = tonumber(ARGV[4])
local rpmLimit = tonumber(ARGV[5])
local tpmLimit = tonumber(ARGV[6])
local estTokens = tonumber(ARGV[7])
local chRpmLimit = tonumber(ARGV[8])
local budgetLimit = tonumber(ARGV[9])
local estCost = tonumber(ARGV[10])

-- 1. Prune expired concurrency leases
redis.call('ZREMRANGEBYSCORE', concKey, '-inf', nowMs)

if concLimit > 0 then
	local curConc = redis.call('ZCARD', concKey)
	if curConc >= concLimit then
		return {0, 'CONCURRENCY_EXCEEDED'}
	end
end

if rpmLimit > 0 then
	local curRpm = tonumber(redis.call('GET', rpmKey) or '0')
	if curRpm + 1 > rpmLimit then
		return {0, 'RPM_EXCEEDED'}
	end
end

if chRpmLimit > 0 then
	local curCh = tonumber(redis.call('GET', chRpmKey) or '0')
	if curCh + 1 > chRpmLimit then
		return {0, 'CHANNEL_RPM_EXCEEDED'}
	end
end

if tpmLimit > 0 and estTokens > 0 then
	local curTpm = tonumber(redis.call('GET', tpmKey) or '0')
	if curTpm + estTokens > tpmLimit then
		return {0, 'TPM_EXCEEDED'}
	end
end

if budgetLimit > 0 and estCost > 0 then
	local curBudget = tonumber(redis.call('GET', budgetKey) or '0')
	if curBudget + estCost > budgetLimit then
		return {0, 'BUDGET_EXCEEDED'}
	end
end

-- All checks passed: apply mutations atomically
if concLimit > 0 then
	redis.call('ZADD', concKey, expireMs, leaseID)
	redis.call('PEXPIRE', concKey, 300000)
end

if rpmLimit > 0 then
	local v = redis.call('INCR', rpmKey)
	if v == 1 then redis.call('EXPIRE', rpmKey, 120) end
end

if chRpmLimit > 0 then
	local v = redis.call('INCR', chRpmKey)
	if v == 1 then redis.call('EXPIRE', chRpmKey, 120) end
end

if tpmLimit > 0 and estTokens > 0 then
	local v = redis.call('INCRBY', tpmKey, estTokens)
	if v == estTokens then redis.call('EXPIRE', tpmKey, 120) end
end

if budgetLimit > 0 and estCost > 0 then
	local v = redis.call('INCRBY', budgetKey, estCost)
	if v == estCost then redis.call('EXPIRE', budgetKey, 90000) end
end

return {1, 'OK'}
`)

var settleLua = redis.NewScript(`
local concKey = KEYS[1]
local tpmKey = KEYS[2]
local budgetKey = KEYS[3]
local settleGuardKey = KEYS[4]

local leaseID = ARGV[1]
local deltaTokens = tonumber(ARGV[2])
local deltaCost = tonumber(ARGV[3])
local uncertain = tonumber(ARGV[4])

local first = redis.call('SET', settleGuardKey, '1', 'NX', 'EX', 3600)
if not first then
	return 0
end

redis.call('ZREM', concKey, leaseID)

-- If uncertain/unknown consumption, preserve reserved counters instead of zeroing!
if uncertain == 0 then
	if deltaTokens ~= 0 then
		local v = redis.call('INCRBY', tpmKey, deltaTokens)
		if v < 0 then redis.call('SET', tpmKey, 0, 'EX', 120) end
	end
	if deltaCost ~= 0 then
		local v = redis.call('INCRBY', budgetKey, deltaCost)
		if v < 0 then redis.call('SET', budgetKey, 0, 'EX', 90000) end
	end
end

return 1
`)

func (r *RedisQuotaEngine) keys(tenantID, model, channel string, now time.Time) (concKey, rpmKey, tpmKey, chRpmKey, budgetKey string) {
	minuteBucket := now.UTC().Format("200601021504")
	dayBucket := now.UTC().Format("20060102")
	concKey = fmt.Sprintf("%s:conc:%s:%s", r.prefix, tenantID, model)
	rpmKey = fmt.Sprintf("%s:rpm:%s:%s:%s", r.prefix, tenantID, model, minuteBucket)
	tpmKey = fmt.Sprintf("%s:tpm:%s:%s:%s", r.prefix, tenantID, model, minuteBucket)
	chRpmKey = fmt.Sprintf("%s:chrpm:%s:%s", r.prefix, channel, minuteBucket)
	budgetKey = fmt.Sprintf("%s:budget:%s:%s", r.prefix, tenantID, dayBucket)
	return
}

func (r *RedisQuotaEngine) Reserve(ctx context.Context, req core.QuotaReserveRequest) error {
	now := time.Now().UTC()
	ttl := req.LeaseTTL
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	nowMs := now.UnixMilli()
	expireMs := now.Add(ttl).UnixMilli()
	concKey, rpmKey, tpmKey, chRpmKey, budgetKey := r.keys(req.TenantID, req.Model, req.Channel, now)

	res, err := reserveLua.Run(ctx, r.client,
		[]string{concKey, rpmKey, tpmKey, chRpmKey, budgetKey},
		nowMs, expireMs, req.LeaseID,
		req.ConcurrencyLimit, req.RPMLimit, req.TPMLimit, req.EstimatedTokens,
		req.ChannelRPMLimit, req.DailyBudgetMicroUSD, req.EstimatedCostMicroUSD,
	).Result()
	if err != nil {
		// Fail closed on Redis errors!
		return core.NewError(core.CodeServiceUnavailable, core.SourceKernel, "quota store unavailable (fail closed)", false).WithCause(err)
	}
	arr, ok := res.([]any)
	if !ok || len(arr) < 2 {
		return core.NewError(core.CodeInternalError, core.SourceKernel, "unexpected quota script response", false)
	}
	allowed, _ := parseInt64(arr[0])
	reason, _ := arr[1].(string)
	if allowed == 1 {
		return nil
	}
	code := core.CodeRateLimited
	if reason == "TPM_EXCEEDED" || reason == "BUDGET_EXCEEDED" {
		code = core.CodeQuotaExceeded
	}
	return core.NewError(code, core.SourceComponent, fmt.Sprintf("quota denied: %s", reason), false)
}

func (r *RedisQuotaEngine) Settle(ctx context.Context, req core.QuotaSettleRequest) error {
	refTime := req.ReservedAt
	if refTime.IsZero() {
		refTime = time.Now().UTC()
	}
	concKey, _, tpmKey, _, budgetKey := r.keys(req.TenantID, req.Model, req.Channel, refTime)
	settleGuardKey := fmt.Sprintf("%s:settled:%s", r.prefix, req.LeaseID)

	deltaTokens := req.ActualTokens - req.ReservedTokens
	deltaCost := req.ActualCostMicro - req.ReservedCostMicro
	unc := 0
	if req.Uncertain {
		unc = 1
	}

	return settleLua.Run(ctx, r.client,
		[]string{concKey, tpmKey, budgetKey, settleGuardKey},
		req.LeaseID, deltaTokens, deltaCost, unc,
	).Err()
}

func (r *RedisQuotaEngine) ReleaseLease(ctx context.Context, leaseID, tenantID, model string) error {
	concKey, _, _, _, _ := r.keys(tenantID, model, "", time.Now().UTC())
	return r.client.ZRem(ctx, concKey, leaseID).Err()
}

func parseInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}
