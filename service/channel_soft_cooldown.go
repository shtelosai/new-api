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

	// ChannelFailureConfirmWindow 偶发故障需在首次失败后持续达到该时长再失败才冷却渠道。
	ChannelFailureConfirmWindow = 3 * time.Second
	// ChannelFailureObservationTTL 首次失败时间记录保留时长（低流量渠道坏了也能在 24 小时内确认；成功仍会清除）。
	ChannelFailureObservationTTL = 24 * time.Hour

	channelFailureObservationNamespace = "new-api:channel_failure_obs:v1"
	channelFailureObservationCapacity  = 50_000

	SoftFailoverOutcomeSameRequestSuccess  = "same_request_success"
	SoftFailoverOutcomeDeferredAfterCommit = "deferred_after_commit"
	SoftFailoverOutcomeExhausted           = "exhausted"
	SoftFailoverOutcomeAllCooling          = "all_cooling"
)

var (
	channelSoftCooldownCacheOnce sync.Once
	channelSoftCooldownCache     *cachex.HybridCache[ChannelSoftCooldownEntry]

	channelFailureObservationOnce  sync.Once
	channelFailureObservationCache *cachex.HybridCache[channelFailureObservation]
	channelFailureObservationMu    sync.Mutex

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
	AvoidedChannelID        int
	CacheBackend            string
	CacheDegraded           bool
	AffinityCleared         bool
	FailoverOutcomeRecorded bool
	StreamBreakAction       string
	StreamBreakSinceLast    time.Duration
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
if KEYS[2] and KEYS[2] ~= '' then redis.call('DEL', KEYS[2]) end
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

func recordSoftCooldownAvoidedChannelForLog(c *gin.Context, channelID int) {
	if channelID <= 0 {
		return
	}
	info := getOrCreateSoftCooldownLogInfo(c)
	if info != nil {
		info.AvoidedChannelID = channelID
	}
}

func RecordAffinityClearedForLog(c *gin.Context) {
	info := getOrCreateSoftCooldownLogInfo(c)
	if info != nil {
		info.AffinityCleared = true
	}
}

// RecordSoftCooldownObservedForLog 记录未冷却但判定为第 1/2 类故障的观测信息（congestion / transient）。
func RecordSoftCooldownObservedForLog(c *gin.Context, reasonClass string) {
	info := getOrCreateSoftCooldownLogInfo(c)
	if info == nil {
		return
	}
	if !info.Applied && reasonClass != "" {
		info.ReasonClass = reasonClass
	}
}

// RecordStreamBreakActionForLog 记录已写出内容后偶发断流的处理动作："stay"（首断留原渠道）或 "switch"（窗口内再断并已写避让或删绑定）。
func RecordStreamBreakActionForLog(c *gin.Context, action string, sinceLast time.Duration) {
	info := getOrCreateSoftCooldownLogInfo(c)
	if info == nil {
		return
	}
	info.StreamBreakAction = action
	info.StreamBreakSinceLast = sinceLast
}

func AppendChannelSoftCooldownAdminInfo(c *gin.Context, adminInfo map[string]interface{}) {
	if c == nil || adminInfo == nil || !operation_setting.IsSoftFailureCooldownEnabled() {
		return
	}
	info, hasInfo := getSoftCooldownLogInfo(c)
	if !hasInfo {
		return
	}
	if !info.Applied && len(info.SkippedChannelIDs) == 0 && !info.CacheDegraded && !info.AffinityCleared && info.ReasonClass == "" && info.AvoidedChannelID == 0 && info.StreamBreakAction == "" {
		return
	}
	streamCommitted := common.GetContextKeyBool(c, constant.ContextKeyClaudeStreamCommitted) || common.GetContextKeyBool(c, constant.ContextKeyOpenAIStreamCommitted) || TworkResponsesStreamCommitted(c)
	cacheBackend := info.CacheBackend
	if cacheBackend == "" {
		cacheBackend = channelSoftCooldownCacheBackend()
	}
	softCooldown := map[string]interface{}{
		"applied":                   info.Applied,
		"seconds":                   info.Seconds,
		"reason_class":              info.ReasonClass,
		"skipped_channel_ids":       append([]int{}, info.SkippedChannelIDs...),
		"cache_backend":             cacheBackend,
		"cache_degraded":            info.CacheDegraded,
		"stream_semantic_committed": streamCommitted,
		"affinity_cleared":          info.AffinityCleared,
	}
	if info.AvoidedChannelID > 0 {
		softCooldown["avoided_channel_id"] = info.AvoidedChannelID
	}
	if info.StreamBreakAction != "" {
		softCooldown["stream_break_action"] = info.StreamBreakAction
		if info.StreamBreakSinceLast > 0 {
			softCooldown["stream_break_since_last_seconds"] = int(info.StreamBreakSinceLast / time.Second)
		}
	}
	adminInfo["soft_cooldown"] = softCooldown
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
	if !ok || (!info.Applied && len(info.SkippedChannelIDs) == 0 && !info.AffinityCleared && info.ReasonClass == "") || info.FailoverOutcomeRecorded {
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

// ResetSoftCooldownAndAffinityCachesForTest 供跨包测试在切换 miniredis 时重建绑定到 common.RDB 的混合缓存。
func ResetSoftCooldownAndAffinityCachesForTest() {
	channelSoftCooldownCache = nil
	channelSoftCooldownCacheOnce = sync.Once{}
	channelFailureObservationCache = nil
	channelFailureObservationOnce = sync.Once{}
	channelAffinityCache = nil
	channelAffinityCacheOnce = sync.Once{}
	channelStreamBreakCache = nil
	channelStreamBreakCacheOnce = sync.Once{}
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
		if c == nil || c.Request == nil || c.Request.Context().Err() == nil {
			recordAffinityCoolingCandidate(c, channelID, modelName)
		}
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
			entry.Strikes, err = common.RDB.Eval(ctx, recordCooldownStrikesScript,
				[]string{getChannelSoftCooldownCache().FullKey(key), getChannelFailureObservationCache().FullKey(key)},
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
		if err == nil {
			channelFailureObservationMu.Lock()
			_, _ = getChannelFailureObservationCache().DeleteMany([]string{key})
			channelFailureObservationMu.Unlock()
		}
	}
	if err != nil && channelSoftCooldownRequestCanceled(c, err) {
		return 0
	}
	recordAffinityCoolingCandidate(c, channelID, modelName)
	recordSoftCooldownAppliedForLog(c, seconds, errorClass, err != nil)
	if err != nil {
		channelSoftCooldownCacheErrors.WithLabelValues("set").Inc()
		common.SysError(fmt.Sprintf("channel soft cooldown cache set failed: err=%v", err))
		return 0
	}
	channelSoftCooldownApplied.WithLabelValues(strconv.Itoa(channelID), errorClass).Inc()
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

type channelFailureObservation struct {
	FirstFailureMs int64
	Count          int
}

type channelFailureObsCodec struct{}

func (channelFailureObsCodec) Encode(v channelFailureObservation) (string, error) {
	return fmt.Sprintf("%d:%d", v.FirstFailureMs, v.Count), nil
}

func (channelFailureObsCodec) Decode(s string) (channelFailureObservation, error) {
	firstStr, countStr, ok := strings.Cut(strings.TrimSpace(s), ":")
	if !ok {
		return channelFailureObservation{}, fmt.Errorf("invalid observation format")
	}
	firstMs, err := strconv.ParseInt(firstStr, 10, 64)
	if err != nil {
		return channelFailureObservation{}, err
	}
	count, err := strconv.Atoi(countStr)
	if err != nil {
		return channelFailureObservation{}, err
	}
	return channelFailureObservation{FirstFailureMs: firstMs, Count: count}, nil
}

func getChannelFailureObservationCache() *cachex.HybridCache[channelFailureObservation] {
	channelFailureObservationOnce.Do(func() {
		channelFailureObservationCache = cachex.NewHybridCache[channelFailureObservation](cachex.HybridCacheConfig[channelFailureObservation]{
			Namespace:  cachex.Namespace(channelFailureObservationNamespace),
			Redis:      common.RDB,
			RedisCodec: channelFailureObsCodec{},
			RedisEnabled: func() bool {
				return common.RedisEnabled && common.RDB != nil
			},
			Memory: func() *hot.HotCache[string, channelFailureObservation] {
				return hot.NewHotCache[string, channelFailureObservation](hot.LRU, channelFailureObservationCapacity).
					WithTTL(ChannelFailureObservationTTL).
					WithJanitor().
					Build()
			},
		})
	})
	return channelFailureObservationCache
}

// 原子记录 {首次失败时间, 计数}：
// 无记录或已过期建立（计数 1）；距首次失败 >=3 秒删除并返回 1；否则计数 +1 并返回 0。
const observeFailureWindowScript = `local current = redis.call('GET', KEYS[1])
local now_ms = tonumber(ARGV[1])
local confirm_ms = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])
if current then
  local f, cnt = string.match(current, '^(%-?%d+):(%d+)$')
  local first_ms, count = tonumber(f), tonumber(cnt)
  if first_ms and count and count > 0 and (now_ms - first_ms) <= ttl_ms then
    if (now_ms - first_ms) >= confirm_ms then
      redis.call('DEL', KEYS[1])
      return 1
    end
    redis.call('SET', KEYS[1], first_ms .. ':' .. (count + 1), 'PX', ttl_ms)
    return 0
  end
end
redis.call('SET', KEYS[1], now_ms .. ':1', 'PX', ttl_ms)
return 0`

// 仅当本次成功尝试晚于首次失败开始时计数 -1，减到 0 删除记录。
const clearFailureWindowScript = `local current = redis.call('GET', KEYS[1])
if not current then return 0 end
local f, cnt = string.match(current, '^(%-?%d+):(%d+)$')
local first_ms, count = tonumber(f), tonumber(cnt)
local attempt_ms = tonumber(ARGV[1])
local now_ms = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])
if not first_ms or not count or count <= 0 or (now_ms - first_ms) > ttl_ms then
  return redis.call('DEL', KEYS[1])
end
if attempt_ms > first_ms then
  if count <= 1 then
    return redis.call('DEL', KEYS[1])
  end
  redis.call('SET', KEYS[1], first_ms .. ':' .. (count - 1), 'PX', ttl_ms)
  return 1
end
return 0`

func observeFailureWindow(c *gin.Context, key string, now time.Time) (bool, error) {
	ctx, cancel := channelSoftCooldownCacheContext(c)
	defer cancel()
	nowMs := now.UnixMilli()
	confirmMs := ChannelFailureConfirmWindow.Milliseconds()
	ttlMs := ChannelFailureObservationTTL.Milliseconds()

	cache := getChannelFailureObservationCache()
	if common.RedisEnabled && common.RDB != nil {
		n, err := common.RDB.Eval(ctx, observeFailureWindowScript, []string{cache.FullKey(key)}, nowMs, confirmMs, ttlMs).Int()
		return n == 1, err
	}

	channelFailureObservationMu.Lock()
	defer channelFailureObservationMu.Unlock()
	obs, found, err := cache.GetWithContext(ctx, key)
	if err != nil {
		return false, err
	}
	if found && obs.Count > 0 && nowMs-obs.FirstFailureMs <= ttlMs {
		if nowMs-obs.FirstFailureMs >= confirmMs {
			_, _ = cache.DeleteMany([]string{key})
			return true, nil
		}
		obs.Count++
		return false, cache.SetWithTTLContext(ctx, key, obs, ChannelFailureObservationTTL)
	}
	return false, cache.SetWithTTLContext(ctx, key, channelFailureObservation{FirstFailureMs: nowMs, Count: 1}, ChannelFailureObservationTTL)
}

func clearFailureWindowOnSuccess(c *gin.Context, key string, attemptStart time.Time) error {
	reqCtx := context.Background()
	if c != nil && c.Request != nil {
		reqCtx = context.WithoutCancel(c.Request.Context())
	}
	ctx, cancel := context.WithTimeout(reqCtx, channelSoftCooldownCacheTimeout)
	defer cancel()

	attemptMs := attemptStart.UnixMilli()
	nowMs := CooldownNow().UnixMilli()
	ttlMs := ChannelFailureObservationTTL.Milliseconds()
	cache := getChannelFailureObservationCache()

	if common.RedisEnabled && common.RDB != nil {
		// 没有失败记录，或本次尝试早于首次失败开始（抵消不了）：只读一次，不写。
		obs, found, err := cache.GetWithContext(ctx, key)
		if err != nil || !found || attemptMs <= obs.FirstFailureMs {
			return err
		}
		return common.RDB.Eval(ctx, clearFailureWindowScript, []string{cache.FullKey(key)}, attemptMs, nowMs, ttlMs).Err()
	}

	channelFailureObservationMu.Lock()
	defer channelFailureObservationMu.Unlock()
	obs, found, err := cache.GetWithContext(ctx, key)
	if err != nil || !found {
		return err
	}
	if obs.Count <= 0 || nowMs-obs.FirstFailureMs > ttlMs {
		_, err = cache.DeleteMany([]string{key})
		return err
	}
	if attemptMs > obs.FirstFailureMs {
		if obs.Count <= 1 {
			_, err = cache.DeleteMany([]string{key})
			return err
		}
		obs.Count--
		return cache.SetWithTTLContext(ctx, key, obs, ChannelFailureObservationTTL)
	}
	return nil
}

// IsChannelCoolingOrRecoveryProbe 判断本次失败是否发生在恢复试探中或该渠道×模型已在冷却期内（不领试探名额）。
// 缓存出错（非客户端取消）或本请求缓存已熔断时返回 active=true，按旧行为处理且不再重复访问 Redis。
func IsChannelCoolingOrRecoveryProbe(c *gin.Context, channelID int, modelName string) (active bool, canceled bool) {
	if !operation_setting.IsSoftFailureCooldownEnabled() || channelID <= 0 || modelName == "" {
		return false, false
	}
	key := fmt.Sprintf("%d:%s", channelID, modelName)
	if isRecoveryProbeFor(c, key) {
		return true, false
	}
	if softCooldownCacheCircuitOpen(c) {
		return true, false
	}
	ctx, cancel := channelSoftCooldownCacheContext(c)
	defer cancel()
	entry, found, err := getChannelSoftCooldownCache().GetWithContext(ctx, key)
	if err != nil {
		if channelSoftCooldownRequestCanceled(c, err) {
			return false, true
		}
		recordSoftCooldownCacheAccessForLog(c, true)
		channelSoftCooldownCacheErrors.WithLabelValues("observe").Inc()
		common.SysError(fmt.Sprintf("channel cooldown peek failed, falling back to immediate cooldown: err=%v", err))
		return true, false
	}
	return found && entry.ExpiresAt.After(CooldownNow()), false
}

// ObserveTransientChannelFailure 记录渠道×模型偶发失败；达到持续故障窗口、已熔断或缓存出错（非客户端取消）时返回 shouldCool=true。
func ObserveTransientChannelFailure(c *gin.Context, channelID int, modelName string) (shouldCool bool, canceled bool) {
	if !operation_setting.IsSoftFailureCooldownEnabled() || channelID <= 0 || modelName == "" {
		return false, false
	}
	if softCooldownCacheCircuitOpen(c) {
		return true, false
	}
	sustained, err := observeFailureWindow(c, fmt.Sprintf("%d:%s", channelID, modelName), CooldownNow())
	if err != nil {
		if channelSoftCooldownRequestCanceled(c, err) {
			return false, true
		}
		recordSoftCooldownCacheAccessForLog(c, true)
		channelSoftCooldownCacheErrors.WithLabelValues("observe").Inc()
		common.SysError(fmt.Sprintf("channel failure observation failed, falling back to immediate cooldown: err=%v", err))
		return true, false
	}
	return sustained, false
}

// ClearChannelFailureObservationsOnSuccess 尝试成功后按本次尝试开始时间抵消渠道×模型失败计数；记录不存在时最多一次读。
func ClearChannelFailureObservationsOnSuccess(c *gin.Context, channelID int, modelName string, attemptStart time.Time) {
	if !operation_setting.IsSoftFailureCooldownEnabled() || channelID <= 0 || modelName == "" || softCooldownCacheCircuitOpen(c) {
		return
	}
	if err := clearFailureWindowOnSuccess(c, fmt.Sprintf("%d:%s", channelID, modelName), attemptStart); err != nil {
		recordSoftCooldownCacheAccessForLog(c, true)
		channelSoftCooldownCacheErrors.WithLabelValues("observe_clear").Inc()
		common.SysError(fmt.Sprintf("clear channel failure observation failed: err=%v", err))
	}
}
