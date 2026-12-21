package service

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/pkg/cachex"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/samber/hot"
)

const (
	channelSoftCooldownCacheNamespace = "new-api:channel_soft_cooldown:v1"
	channelSoftCooldownCacheCapacity  = 10_000
	channelSoftCooldownCacheTimeout   = 200 * time.Millisecond
	ginKeySoftCooldownLogInfo         = "channel_soft_cooldown_log_info"

	SoftFailoverOutcomeSameRequestSuccess  = "same_request_success"
	SoftFailoverOutcomeDeferredAfterCommit = "deferred_after_commit"
	SoftFailoverOutcomeExhausted           = "exhausted"
	SoftFailoverOutcomeAllCooling          = "all_cooling"
)

var (
	channelSoftCooldownCacheOnce sync.Once
	channelSoftCooldownCache     *cachex.HybridCache[ChannelSoftCooldownEntry]

	cooldownClockMu sync.RWMutex
	cooldownClock   = time.Now

	channelSoftCooldownApplied = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "newapi_channel_soft_cooldown_applied_total",
			Help: "成功写入的渠道软故障冷却总数",
		},
		[]string{"channel_id", "error_class"},
	)
	channelSoftCooldownSkipped = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "newapi_channel_soft_cooldown_skipped_total",
			Help: "选路时因软故障冷却跳过渠道的总数",
		},
		[]string{"channel_id"},
	)
	channelSoftFailover = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "newapi_channel_soft_failover_total",
			Help: "渠道软故障切换结果总数",
		},
		[]string{"outcome"},
	)
	channelSoftCooldownCacheErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "newapi_channel_soft_cooldown_cache_errors_total",
			Help: "渠道软故障冷却缓存操作错误总数",
		},
		[]string{"operation"},
	)
)

type channelSoftCooldownLogInfo struct {
	Applied                 bool
	Seconds                 int
	ReasonClass             string
	SkippedChannelIDs       []int
	CacheBackend            string
	CacheDegraded           bool
	AffinityCleared         bool
	FailoverOutcomeRecorded bool
}

type ChannelSoftCooldownEntry struct {
	ExpiresAt        time.Time `json:"expires_at"`
	StatusCode       int       `json:"status_code"`
	ErrorClass       string    `json:"error_class"`
	ProbeAfterExpiry bool      `json:"probe_after_expiry,omitempty"`
	// 连续冷却的次数：冷却期内再失败不加，冷却到期或放行试探后又失败才加；试探成功会删掉整条记录。
	Strikes int `json:"strikes,omitempty"`
	// 到期时间的毫秒数，供 Redis 脚本原子比较。
	ExpiresAtMs int64 `json:"expires_at_ms,omitempty"`
	// WaitUntil 只在读取时填：到期后试探名额被别人占着，要再等到这个时间；ExpiresAt 保持不变，作为这次故障的代次。
	WaitUntil time.Time `json:"-"`
}

// AvailableAt 这个渠道最早什么时候能再选：冷却到期，或试探名额释放。
func (e ChannelSoftCooldownEntry) AvailableAt() time.Time {
	if e.WaitUntil.After(e.ExpiresAt) {
		return e.WaitUntil
	}
	return e.ExpiresAt
}

// 读旧次数、算新次数、写入在 Redis 里一步完成，并发失败与试探确认不会互相覆盖。
const recordCooldownStrikesScript = `local current = redis.call('GET', KEYS[1])
local strikes = 1
if current then
  local ok, previous = pcall(cjson.decode, current)
  if ok and type(previous) == 'table' and tonumber(previous.strikes or 0) > 0 then
    strikes = tonumber(previous.strikes)
    if ARGV[3] == '1' or tonumber(previous.expires_at_ms or 0) <= tonumber(ARGV[2]) then strikes = strikes + 1 end
  end
end
local value = string.gsub(ARGV[1], '"strikes":%-1', '"strikes":' .. strikes)
redis.call('SET', KEYS[1], value, 'PX', ARGV[4])
return strikes`

// nextCooldownStrikes 冷却期内再失败沿用次数；到期后或本请求就是放行的试探，失败才算新的一次。
func nextCooldownStrikes(previous ChannelSoftCooldownEntry, now time.Time, probing bool) int {
	if previous.Strikes <= 0 {
		return 1
	}
	if probing || !previous.ExpiresAt.After(now) {
		return previous.Strikes + 1
	}
	return previous.Strikes
}

func isRecoveryProbeFor(c *gin.Context, key string) bool {
	if c == nil {
		return false
	}
	value, ok := c.Get(responsesRecoveryProbeContextKey)
	if !ok {
		return false
	}
	probe, ok := value.(responsesRecoveryProbe)
	return ok && probe.Key == key
}

func init() {
	prometheus.MustRegister(
		channelSoftCooldownApplied,
		channelSoftCooldownSkipped,
		channelSoftFailover,
		channelSoftCooldownCacheErrors,
	)
}

func channelSoftCooldownCacheBackend() string {
	if common.RedisEnabled && common.RDB != nil {
		return "redis"
	}
	return "local"
}

func getSoftCooldownLogInfo(c *gin.Context) (*channelSoftCooldownLogInfo, bool) {
	if c == nil {
		return nil, false
	}
	value, ok := c.Get(ginKeySoftCooldownLogInfo)
	if !ok || value == nil {
		return nil, false
	}
	info, ok := value.(*channelSoftCooldownLogInfo)
	return info, ok && info != nil
}

func getOrCreateSoftCooldownLogInfo(c *gin.Context) *channelSoftCooldownLogInfo {
	if c == nil {
		return nil
	}
	if info, ok := getSoftCooldownLogInfo(c); ok {
		return info
	}
	info := &channelSoftCooldownLogInfo{
		SkippedChannelIDs: make([]int, 0),
		CacheBackend:      channelSoftCooldownCacheBackend(),
	}
	c.Set(ginKeySoftCooldownLogInfo, info)
	return info
}

func recordSoftCooldownCacheAccessForLog(c *gin.Context, degraded bool) {
	info := getOrCreateSoftCooldownLogInfo(c)
	if info == nil {
		return
	}
	info.CacheBackend = channelSoftCooldownCacheBackend()
	info.CacheDegraded = info.CacheDegraded || degraded
}

func softCooldownCacheCircuitOpen(c *gin.Context) bool {
	info, ok := getSoftCooldownLogInfo(c)
	return ok && info.CacheDegraded
}

func channelSoftCooldownCacheContext(c *gin.Context) (context.Context, context.CancelFunc) {
	requestContext := context.Background()
	if c != nil && c.Request != nil {
		requestContext = c.Request.Context()
	}
	return context.WithTimeout(requestContext, channelSoftCooldownCacheTimeout)
}

func channelSoftCooldownRequestCanceled(c *gin.Context, err error) bool {
	if c == nil || c.Request == nil {
		return false
	}
	return errors.Is(err, c.Request.Context().Err())
}

func classifyChannelSoftCooldownError(statusCode int, errorType string) string {
	if statusCode == 429 {
		return "rate_limit"
	}
	if statusCode == 529 {
		return "overloaded"
	}

	switch strings.ToLower(strings.TrimSpace(errorType)) {
	case "rate_limit", "rate_limit_error", "rate_limit_exceeded", "resource_exhausted":
		return "rate_limit"
	case "overloaded", "overloaded_error", "system_cpu_overloaded", "system_memory_overloaded", "system_disk_overloaded", "model_capacity_exhausted":
		return "overloaded"
	}
	if statusCode >= 500 && statusCode <= 599 {
		return "server_error"
	}
	return "unknown"
}

func recordSoftCooldownAppliedForLog(c *gin.Context, seconds int, reasonClass string, cacheDegraded bool) {
	info := getOrCreateSoftCooldownLogInfo(c)
	if info == nil {
		return
	}
	info.Applied = info.Applied || !cacheDegraded
	info.Seconds = seconds
	info.ReasonClass = reasonClass
	info.CacheBackend = channelSoftCooldownCacheBackend()
	info.CacheDegraded = info.CacheDegraded || cacheDegraded
}

func recordSoftCooldownSkippedChannelForLog(c *gin.Context, channelID int) {
	if channelID <= 0 {
		return
	}
	info := getOrCreateSoftCooldownLogInfo(c)
	if info == nil {
		return
	}
	for _, recordedChannelID := range info.SkippedChannelIDs {
		if recordedChannelID == channelID {
			return
		}
	}
	info.SkippedChannelIDs = append(info.SkippedChannelIDs, channelID)
}

func RecordAffinityClearedForLog(c *gin.Context) {
	info := getOrCreateSoftCooldownLogInfo(c)
	if info != nil {
		info.AffinityCleared = true
	}
}

func AppendChannelSoftCooldownAdminInfo(c *gin.Context, adminInfo map[string]interface{}) {
	if c == nil || adminInfo == nil || !operation_setting.IsSoftFailureCooldownEnabled() {
		return
	}
	info, hasInfo := getSoftCooldownLogInfo(c)
	if !hasInfo {
		return
	}
	if !info.Applied && len(info.SkippedChannelIDs) == 0 && !info.CacheDegraded && !info.AffinityCleared {
		return
	}
	streamCommitted := common.GetContextKeyBool(c, constant.ContextKeyClaudeStreamCommitted) || TworkResponsesStreamCommitted(c)
	cacheBackend := info.CacheBackend
	if cacheBackend == "" {
		cacheBackend = channelSoftCooldownCacheBackend()
	}
	adminInfo["soft_cooldown"] = map[string]interface{}{
		"applied":                   info.Applied,
		"seconds":                   info.Seconds,
		"reason_class":              info.ReasonClass,
		"skipped_channel_ids":       append([]int{}, info.SkippedChannelIDs...),
		"cache_backend":             cacheBackend,
		"cache_degraded":            info.CacheDegraded,
		"stream_semantic_committed": streamCommitted,
		"affinity_cleared":          info.AffinityCleared,
	}
}

func RecordChannelSoftFailoverOutcome(c *gin.Context, outcome string) {
	if !operation_setting.IsSoftFailureCooldownEnabled() {
		return
	}
	switch outcome {
	case SoftFailoverOutcomeSameRequestSuccess,
		SoftFailoverOutcomeDeferredAfterCommit,
		SoftFailoverOutcomeExhausted,
		SoftFailoverOutcomeAllCooling:
	default:
		return
	}
	info, ok := getSoftCooldownLogInfo(c)
	if !ok || (!info.Applied && len(info.SkippedChannelIDs) == 0 && !info.AffinityCleared) || info.FailoverOutcomeRecorded {
		return
	}
	info.FailoverOutcomeRecorded = true
	channelSoftFailover.WithLabelValues(outcome).Inc()
}

func getChannelSoftCooldownCache() *cachex.HybridCache[ChannelSoftCooldownEntry] {
	channelSoftCooldownCacheOnce.Do(func() {
		defaultTTL := time.Duration(operation_setting.GetSoftFailureCooldownSeconds()) * time.Second
		channelSoftCooldownCache = cachex.NewHybridCache[ChannelSoftCooldownEntry](cachex.HybridCacheConfig[ChannelSoftCooldownEntry]{
			Namespace: cachex.Namespace(channelSoftCooldownCacheNamespace),
			Redis:     common.RDB,
			RedisEnabled: func() bool {
				return common.RedisEnabled && common.RDB != nil
			},
			RedisCodec: cachex.JSONCodec[ChannelSoftCooldownEntry]{},
			Memory: func() *hot.HotCache[string, ChannelSoftCooldownEntry] {
				return hot.NewHotCache[string, ChannelSoftCooldownEntry](hot.LRU, channelSoftCooldownCacheCapacity).
					WithTTL(defaultTTL).
					WithJanitor().
					Build()
			},
		})
	})
	return channelSoftCooldownCache
}

func CooldownNow() time.Time {
	cooldownClockMu.RLock()
	clock := cooldownClock
	cooldownClockMu.RUnlock()
	return clock()
}

func SetCooldownClockForTest(fn func() time.Time) func() {
	cooldownClockMu.Lock()
	previous := cooldownClock
	if fn != nil {
		cooldownClock = fn
	} else {
		cooldownClock = time.Now
	}
	cooldownClockMu.Unlock()
	return func() {
		cooldownClockMu.Lock()
		cooldownClock = previous
		cooldownClockMu.Unlock()
	}
}

func RecordChannelSoftCooldown(c *gin.Context, channelID int, modelName string, statusCode int, errorClass string) {
	RecordChannelFailureCooldown(c, channelID, modelName, statusCode, errorClass)
}

// RecordChannelFailureCooldown 记一次渠道×模型冷却，返回连续冷却次数（缓存不可用时为 0）。
func RecordChannelFailureCooldown(c *gin.Context, channelID int, modelName string, statusCode int, errorClass string) int {
	if !operation_setting.IsSoftFailureCooldownEnabled() {
		return 0
	}
	if softCooldownCacheCircuitOpen(c) {
		return 0
	}

	seconds := operation_setting.GetSoftFailureCooldownSeconds()
	ttl := time.Duration(seconds) * time.Second
	now := CooldownNow()
	errorClass = classifyChannelSoftCooldownError(statusCode, errorClass)
	entry := ChannelSoftCooldownEntry{
		ProbeAfterExpiry: ChannelFailoverEligible(c),
		ExpiresAt:        now.Add(ttl),
		ExpiresAtMs:      now.Add(ttl).UnixMilli(),
		StatusCode:       statusCode,
		ErrorClass:       errorClass,
		Strikes:          1,
	}
	key := fmt.Sprintf("%d:%s", channelID, modelName)
	ctx, cancel := channelSoftCooldownCacheContext(c)
	defer cancel()
	cacheTTL := ttl
	if entry.ProbeAfterExpiry {
		cacheTTL += 24 * time.Hour
	}
	probing := isRecoveryProbeFor(c, key)
	var err error
	if common.RedisEnabled && common.RDB != nil {
		entry.Strikes = -1 // 由脚本替换成实际次数
		var raw string
		if raw, err = (cachex.JSONCodec[ChannelSoftCooldownEntry]{}).Encode(entry); err == nil {
			probeFlag := "0"
			if probing {
				probeFlag = "1"
			}
			entry.Strikes, err = common.RDB.Eval(ctx, recordCooldownStrikesScript, []string{getChannelSoftCooldownCache().FullKey(key)},
				raw, now.UnixMilli(), probeFlag, cacheTTL.Milliseconds()).Int()
		}
	} else {
		// 本地：读、算、写与恢复确认在同一把锁里，防止旧试探清掉新故障或并发覆盖次数。
		responsesRecoveryMutex.Lock()
		if ctx.Err() == nil {
			if previous, found, getErr := getChannelSoftCooldownCache().GetWithContext(ctx, key); getErr == nil && found {
				entry.Strikes = nextCooldownStrikes(previous, now, probing)
			}
		}
		err = getChannelSoftCooldownCache().SetWithTTLContext(ctx, key, entry, cacheTTL)
		responsesRecoveryMutex.Unlock()
	}
	if err != nil && channelSoftCooldownRequestCanceled(c, err) {
		return 0
	}
	recordSoftCooldownAppliedForLog(c, seconds, errorClass, err != nil)
	if err != nil {
		channelSoftCooldownCacheErrors.WithLabelValues("set").Inc()
		common.SysError(fmt.Sprintf("channel soft cooldown cache set failed: err=%v", err))
		return 0
	}
	channelSoftCooldownApplied.WithLabelValues(strconv.Itoa(channelID), errorClass).Inc()
	recordAffinityCoolingCandidate(c, channelID, modelName)
	return entry.Strikes
}

func GetChannelSoftCooldown(c *gin.Context, channelID int, modelName string) (entry ChannelSoftCooldownEntry, cooling bool) {
	if !operation_setting.IsSoftFailureCooldownEnabled() {
		return ChannelSoftCooldownEntry{}, false
	}
	if softCooldownCacheCircuitOpen(c) {
		return ChannelSoftCooldownEntry{}, false
	}

	key := fmt.Sprintf("%d:%s", channelID, modelName)
	ctx, cancel := channelSoftCooldownCacheContext(c)
	defer cancel()
	entry, found, err := getChannelSoftCooldownCache().GetWithContext(ctx, key)
	if err != nil && channelSoftCooldownRequestCanceled(c, err) {
		return ChannelSoftCooldownEntry{}, false
	}
	recordSoftCooldownCacheAccessForLog(c, err != nil)
	if err != nil {
		channelSoftCooldownCacheErrors.WithLabelValues("get").Inc()
		common.SysError(fmt.Sprintf("channel soft cooldown cache get failed: err=%v", err))
		return ChannelSoftCooldownEntry{}, false
	}
	if !found {
		return ChannelSoftCooldownEntry{}, false
	}
	now := CooldownNow()
	if !entry.ExpiresAt.After(now) {
		if entry.ProbeAfterExpiry && ChannelFailoverEligible(c) && !allowResponsesRecoveryProbe(c, key, entry) {
			// 不改 ExpiresAt：试探名额与恢复确认都按它认同一次故障，改了会让并发请求各拿一个名额。
			entry.WaitUntil = now.Add(responsesRecoveryProbeInterval)
			return entry, true
		}
		return ChannelSoftCooldownEntry{}, false
	}
	return entry, true
}
