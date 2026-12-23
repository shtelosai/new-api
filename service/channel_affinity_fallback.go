package service

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
)

// 降级绑定：会话原本的高优先级渠道在软冷却（选路时跳过了冷却中的渠道、亲和渠道因冷却被拒，或本请求在它上面失败被冷却），
// 请求落到了低优先级渠道。成功后若照常按完整 TTL 绑定，之后每次成功都会续期，冷却结束也回不去；
// 2026-11-23 P-000133（214→228）、P-000135（269→216）都是这样被粘在缓存不稳的备用渠道上。
//
// 做法：把「这个绑定只到何时」直接编码进绑定值（一次原子写入，不另存一条记录）：
//   - 读绑定时，过了期限就当没有绑定，重新按优先级选；
//   - 选路时把读到的期限记在请求上，收尾续绑沿用同一期限、绝不超过它；过了期限的旧请求不再写入；
//   - 绑定 TTL 取普通 TTL 与剩余期限的较小值，普通 TTL 较短时也不会被一次次续过期限。

const (
	// 降级绑定值 = -(渠道 ID + 期限 Unix 毫秒 × 系数)，约 -1.8e18，在 int64 内；用负数标记新格式，
	// 普通绑定仍是正的渠道 ID，取值范围不受影响。渠道 ID 不小于系数时不做降级（生产最大 289）。
	affinityDeadlineFactor = 1_000_000
	// 避让标记值 = -(渠道 ID + 期限 Unix 秒 × 系数)，约 -1.8e15；与毫秒级降级绑定（约 1.8e12）用该阈值区分：
	// v/系数 < 100_000_000_000 为秒级避让标记（覆盖到公元 5138 年），>= 该阈值为毫秒级降级绑定（1973 年之后）。
	// 兼容旧版本：旧代码按毫秒解码会得到 1970 年初已过期的期限，视为没有绑定，滚动发布混跑与回滚都无害。
	affinityAvoidTimestampThreshold = 100_000_000_000
	// 降级期限剩得比这还少就不再写绑定，交给下一请求按优先级选。要大于缓存写超时（cachex 默认 2 秒）：
	// 通过检查的写入在期限前就完成或超时，不会在期限后才落下、盖掉并发请求刚写回的主渠道绑定。
	minFallbackBindingTTL = 3 * time.Second
	// 降级相关的冷却读取单独计时：收尾时请求可能已断开，不能用请求 context。
	affinityFallbackReadTimeout = 200 * time.Millisecond
	// 普通绑定写入沿用亲和缓存原来的 2 秒超时（cachex 默认值）。
	affinityBindingWriteTimeout = 2 * time.Second

	ginKeyAffinityCoolingCandidates = "channel_affinity_cooling_candidates"
	ginKeyAffinityBindingSnapshot   = "channel_affinity_binding_snapshot"
	ginKeyAffinityBindingDeleted    = "channel_affinity_binding_deleted"
	ginKeyAffinityAvoidedChannelID  = "channel_affinity_avoided_channel_id"
)

type affinityCoolingCandidate struct {
	ChannelID        int
	ModelName        string
	UncooledFallback bool // 未全局冷却，收尾按备用成功时刻 + 冷却时长写降级绑定，不查冷却缓存。
}

// affinityBindingSnapshot 选路时读到的绑定：缓存键、原始值、渠道与降级期限（零值表示普通绑定）。
type affinityBindingSnapshot struct {
	CacheKey  string
	RawValue  int
	ChannelID int
	Deadline  time.Time
}

func encodeAffinityValue(channelID int, deadline time.Time) int {
	if deadline.IsZero() || channelID <= 0 || channelID >= affinityDeadlineFactor {
		return channelID
	}
	return -(channelID + int(deadline.UnixMilli())*affinityDeadlineFactor)
}

func encodeAffinityAvoidValue(channelID int, deadline time.Time) (int, bool) {
	if deadline.IsZero() || channelID <= 0 || channelID >= affinityDeadlineFactor {
		return 0, false
	}
	sec := deadline.Unix()
	if sec <= 0 || sec >= affinityAvoidTimestampThreshold {
		return 0, false
	}
	return -(channelID + int(sec)*affinityDeadlineFactor), true
}

func decodeAffinityValue(value int) (int, time.Time, bool) {
	if value >= 0 {
		return value, time.Time{}, false
	}
	v := -value
	ts := int64(v / affinityDeadlineFactor)
	if ts < affinityAvoidTimestampThreshold {
		return v % affinityDeadlineFactor, time.Unix(ts, 0), true
	}
	return v % affinityDeadlineFactor, time.UnixMilli(ts), false
}

func setAffinityAvoidedChannelID(c *gin.Context, channelID int) {
	if c != nil {
		c.Set(ginKeyAffinityAvoidedChannelID, channelID)
	}
}

func getAffinityAvoidedChannelID(c *gin.Context) int {
	if c == nil {
		return 0
	}
	return c.GetInt(ginKeyAffinityAvoidedChannelID)
}

// AvoidChannelForCurrentConversation 在当前对话的亲和键里原子写入避让标记：仅让本对话在冷却时长内避开原渠道，不冷却全局渠道。
// 写入成功返回 true；无亲和键、渠道 ID 超限、缓存已熔断或写入失败时返回 false。
func AvoidChannelForCurrentConversation(c *gin.Context, channelID int) bool {
	if c == nil || channelID <= 0 || channelID >= affinityDeadlineFactor || softCooldownCacheCircuitOpen(c) {
		return false
	}
	cacheKey, _, ok := getChannelAffinityContext(c)
	if !ok || cacheKey == "" {
		return false
	}
	ttl := time.Duration(operation_setting.GetSoftFailureCooldownSeconds()) * time.Second
	val, valid := encodeAffinityAvoidValue(channelID, CooldownNow().Add(ttl))
	if !valid {
		return false
	}
	written, err := writeAffinityBinding(cacheKey, affinityBindingWrite{Value: val, TTL: ttl})
	if err != nil {
		common.SysError(fmt.Sprintf("channel affinity avoid write failed: key=%s, err=%v", cacheKey, err))
		return false
	}
	return written
}

// affinityChannelPriority 取渠道优先级；测试里替换。
// 已知局限：关闭内存缓存的旧路由按 abilities.priority、auto 先按分组顺序，与渠道优先级不一致时可能误判：
// 漏判等于维持原行为；误判只会让绑定早些到期，下一请求重新选路后照常绑定。
var affinityChannelPriority = func(channelID int) (int64, bool) {
	channel, err := model.CacheGetChannel(channelID)
	if err != nil || channel == nil {
		return 0, false
	}
	return channel.GetPriority(), true
}

// recordAffinityCoolingCandidate 记下本请求里确认在冷却的渠道，连同写冷却用的模型名，收尾时按同一个键去查。
func recordAffinityCoolingCandidate(c *gin.Context, channelID int, modelName string) {
	if c == nil || channelID <= 0 || modelName == "" {
		return
	}
	var list []affinityCoolingCandidate
	if v, ok := c.Get(ginKeyAffinityCoolingCandidates); ok {
		list, _ = v.([]affinityCoolingCandidate)
	}
	for _, item := range list {
		if item.ChannelID == channelID && item.ModelName == modelName {
			return
		}
	}
	c.Set(ginKeyAffinityCoolingCandidates, append(list, affinityCoolingCandidate{ChannelID: channelID, ModelName: modelName}))
}

// RecordAffinityCoolingCandidate 供 distributor 在亲和渠道因冷却被拒时记下它。
func RecordAffinityCoolingCandidate(c *gin.Context, channelID int, modelName string) {
	recordAffinityCoolingCandidate(c, channelID, modelName)
}

// RecordAffinityUncooledFallbackCandidate 记下未全局冷却但本次换备用的渠道；收尾按备用成功时刻 + 冷却时长写降级绑定。
func RecordAffinityUncooledFallbackCandidate(c *gin.Context, channelID int, modelName string) {
	if c == nil || channelID <= 0 || modelName == "" {
		return
	}
	var list []affinityCoolingCandidate
	if v, ok := c.Get(ginKeyAffinityCoolingCandidates); ok {
		list, _ = v.([]affinityCoolingCandidate)
	}
	for i, item := range list {
		if item.ChannelID == channelID && item.ModelName == modelName {
			list[i].UncooledFallback = true
			c.Set(ginKeyAffinityCoolingCandidates, list)
			return
		}
	}
	c.Set(ginKeyAffinityCoolingCandidates, append(list, affinityCoolingCandidate{
		ChannelID:        channelID,
		ModelName:        modelName,
		UncooledFallback: true,
	}))
}

func affinityCoolingCandidates(c *gin.Context) []affinityCoolingCandidate {
	if c == nil {
		return nil
	}
	v, ok := c.Get(ginKeyAffinityCoolingCandidates)
	if !ok {
		return nil
	}
	list, _ := v.([]affinityCoolingCandidate)
	return list
}

func setAffinityBindingSnapshot(c *gin.Context, snapshot affinityBindingSnapshot) {
	if c != nil {
		c.Set(ginKeyAffinityBindingSnapshot, snapshot)
	}
}

func getAffinityBindingSnapshot(c *gin.Context) (affinityBindingSnapshot, bool) {
	if c == nil {
		return affinityBindingSnapshot{}, false
	}
	v, ok := c.Get(ginKeyAffinityBindingSnapshot)
	if !ok {
		return affinityBindingSnapshot{}, false
	}
	snapshot, ok := v.(affinityBindingSnapshot)
	return snapshot, ok
}

// peekChannelSoftCooldownExpiresAt 只读冷却记录的到期时间，不领恢复试探名额（GetChannelSoftCooldown 到期后会领）。
// 已到期（含等恢复试探的）一律算可选：试探名额与再失败由正常选路负责。
func peekChannelSoftCooldownExpiresAt(channelID int, modelName string, now time.Time) (time.Time, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), affinityFallbackReadTimeout)
	defer cancel()
	entry, found, err := getChannelSoftCooldownCache().GetWithContext(ctx, fmt.Sprintf("%d:%s", channelID, modelName))
	if err != nil {
		return time.Time{}, false, err
	}
	if !found || !entry.ExpiresAt.After(now) {
		return time.Time{}, false, nil
	}
	return entry.ExpiresAt, true, nil
}

// newFallbackDeadline 本请求是否因更高优先级渠道冷却才落到 boundChannelID；是则返回绑定的期限。
// 那些渠道此刻已恢复（如被并发试探放开、记录已删）时期限就是 now，不会再绑。
func newFallbackDeadline(c *gin.Context, boundChannelID int, now time.Time) (time.Time, bool) {
	candidates := affinityCoolingCandidates(c)
	if len(candidates) == 0 {
		return time.Time{}, false
	}
	boundPriority, ok := affinityChannelPriority(boundChannelID)
	if !ok {
		return time.Time{}, false
	}
	fallbackDuration := time.Duration(operation_setting.GetSoftFailureCooldownSeconds()) * time.Second
	// 只要候选里有未冷却的高优先级渠道，期限就按 now + 冷却时长，不被其他已过期候选拉短。
	for _, item := range candidates {
		if item.ChannelID == boundChannelID || !item.UncooledFallback {
			continue
		}
		if priority, ok := affinityChannelPriority(item.ChannelID); ok && priority > boundPriority {
			return now.Add(fallbackDuration), true
		}
	}
	var deadline time.Time
	found := false
	for _, item := range candidates {
		if item.ChannelID == boundChannelID {
			continue
		}
		priority, ok := affinityChannelPriority(item.ChannelID)
		if !ok || priority <= boundPriority {
			continue
		}
		var expiresAt time.Time
		if softCooldownCacheCircuitOpen(c) {
			expiresAt = now.Add(fallbackDuration)
		} else {
			var cooling bool
			var err error
			expiresAt, cooling, err = peekChannelSoftCooldownExpiresAt(item.ChannelID, item.ModelName, now)
			if err != nil {
				recordSoftCooldownCacheAccessForLog(c, true)
				channelSoftCooldownCacheErrors.WithLabelValues("affinity_fallback_get").Inc()
				// 读不到就按冷却时长兜底：宁可早点回去试，也不绑满完整 TTL。
				expiresAt, cooling = now.Add(fallbackDuration), true
			}
			if !cooling {
				expiresAt = now
			}
		}
		if !found || expiresAt.Before(deadline) {
			deadline, found = expiresAt, true
		}
	}
	return deadline, found
}

// affinityBindingWrite 一次绑定写入：写什么、写多久；Conditional 时只在绑定仍是本请求看到的样子才写：
// ExpectAbsent=true 要求当时没有绑定（没读到或本请求已删掉），否则要求当前值等于 Expect。
type affinityBindingWrite struct {
	Value        int
	TTL          time.Duration
	Conditional  bool
	ExpectAbsent bool
	Expect       int
	// KeepUnseenTemporary 普通绑定用：只有当前值是本请求没看到过的临时绑定（避让标记或降级绑定，均为负数）才不写，其余照写。
	KeepUnseenTemporary bool
	// Renewal 首次绑定或续期（本请求没换过渠道）：绑定已被并发请求换成别的值就不写；键已到期或被删仍可重新写。
	Renewal bool
}

// markAffinityBindingDeleted 本请求删掉了当前键的绑定（如亲和渠道在冷却），之后的降级写入按「没有绑定」做比较。
func markAffinityBindingDeleted(c *gin.Context) {
	if c != nil {
		c.Set(ginKeyAffinityBindingDeleted, true)
	}
}

// expectedAffinityBinding 本请求看到的绑定：读到过且没删就是那个原始值，否则是「没有绑定」。
func expectedAffinityBinding(c *gin.Context, cacheKey string) (absent bool, raw int) {
	if c != nil && c.GetBool(ginKeyAffinityBindingDeleted) {
		return true, 0
	}
	if snapshot, ok := getAffinityBindingSnapshot(c); ok && snapshot.CacheKey == cacheKey {
		return false, snapshot.RawValue
	}
	return true, 0
}

// affinityBindingValue 写绑定前决定写什么、写多久；write=false 表示这次不写（不删现有绑定，免得误删并发请求刚写的新绑定）。
// 普通绑定分两种，保证较早开始的请求晚成功不会让避让提前结束：
//   - 首次绑定或续期（本请求没换过渠道）：绑定已被并发请求换掉就不写；
//   - 本请求换过渠道：照常覆盖，只是不盖掉本请求没看到过的避让标记或降级绑定。
func affinityBindingValue(c *gin.Context, cacheKey string, boundChannelID int, fullTTL time.Duration) (affinityBindingWrite, bool) {
	plain := affinityBindingWrite{Value: boundChannelID, TTL: fullTTL}
	if c == nil || boundChannelID <= 0 || boundChannelID >= affinityDeadlineFactor || !operation_setting.IsSoftFailureCooldownEnabled() {
		return plain, true
	}
	now := CooldownNow()
	deadline, fallback := newFallbackDeadline(c, boundChannelID, now)
	if !fallback {
		// 本请求是靠同一个键上的降级绑定选到这个渠道的：续绑沿用同一期限。
		if snapshot, ok := getAffinityBindingSnapshot(c); ok && !snapshot.Deadline.IsZero() && snapshot.CacheKey == cacheKey && snapshot.ChannelID == boundChannelID {
			deadline, fallback = snapshot.Deadline, true
		}
	}
	absent, raw := expectedAffinityBinding(c, cacheKey)
	if !fallback {
		renewal := !c.GetBool(ginKeyAffinityBindingDeleted) && (absent || raw == boundChannelID)
		return affinityBindingWrite{Value: boundChannelID, TTL: fullTTL, KeepUnseenTemporary: true, Renewal: renewal, ExpectAbsent: absent, Expect: raw}, true
	}
	deadline = time.UnixMilli(deadline.UnixMilli()) // 绑定值存到毫秒，读写两边按同一个期限判断
	remaining := deadline.Sub(now)
	if remaining < minFallbackBindingTTL {
		return affinityBindingWrite{}, false
	}
	ttl := fullTTL
	if remaining < fullTTL {
		ttl = remaining
	}
	// 降级写入（首写与续绑）都只在绑定仍是本请求看到的样子时才写：并发请求已经写回主渠道（如提前试探恢复）就不盖回去。
	return affinityBindingWrite{Value: encodeAffinityValue(boundChannelID, deadline), TTL: ttl, Conditional: true, ExpectAbsent: absent, Expect: raw}, true
}

// 比较写入：ARGV[1] 为空表示要求键不存在，否则要求当前值等于它；Redis 下一步完成，晚到的命令也按执行时的值判断。
const compareAndSetAffinityScript = `local current = redis.call('GET', KEYS[1])
if (ARGV[1] == '' and not current) or (ARGV[1] ~= '' and current == ARGV[1]) then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  return 1
end
return 0`

// 普通绑定写入：当前值不是本请求看到的（ARGV[1]），且本次是首次绑定或续期（ARGV[4]=='1'）或当前值是临时绑定（负数）时跳过，其余直接覆盖。
const setAffinityKeepingTemporaryScript = `local current = redis.call('GET', KEYS[1])
if current and current ~= ARGV[1] and (ARGV[4] == '1' or string.sub(current, 1, 1) == '-') then
  return 0
end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
return 1`

// 内存缓存（单实例）下，绑定的写入与删除都过这把锁，比较写入才不会和普通写入、删绑交错。
var affinityBindingWriteMu sync.Mutex

func affinityBindingUsesRedis() bool {
	return common.RedisEnabled && common.RDB != nil
}

// lockAffinityBindingForMemory 内存缓存下拿锁，返回解锁函数；Redis 下不需要（比较写入在脚本里原子完成）。
func lockAffinityBindingForMemory() func() {
	if affinityBindingUsesRedis() {
		return func() {}
	}
	affinityBindingWriteMu.Lock()
	return affinityBindingWriteMu.Unlock
}

// writeAffinityBinding 写绑定；Conditional 时做比较写入，返回是否写入。
func writeAffinityBinding(cacheKey string, w affinityBindingWrite) (bool, error) {
	cache := getChannelAffinityCache()
	if affinityBindingUsesRedis() {
		if !w.Conditional && !w.KeepUnseenTemporary {
			return true, cache.SetWithTTL(cacheKey, w.Value, w.TTL)
		}
		script, timeout := compareAndSetAffinityScript, affinityFallbackReadTimeout
		if w.KeepUnseenTemporary {
			script, timeout = setAffinityKeepingTemporaryScript, affinityBindingWriteTimeout
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		ms := w.TTL.Milliseconds()
		if ms <= 0 {
			ms = 1
		}
		expect := ""
		if !w.ExpectAbsent {
			expect = strconv.Itoa(w.Expect)
		}
		renewal := "0"
		if w.Renewal {
			renewal = "1"
		}
		n, err := common.RDB.Eval(ctx, script, []string{cache.FullKey(cacheKey)},
			expect, strconv.Itoa(w.Value), ms, renewal).Int()
		return n == 1, err
	}
	defer lockAffinityBindingForMemory()()
	if w.Conditional || w.KeepUnseenTemporary {
		current, found, err := cache.Get(cacheKey)
		if err != nil {
			return false, err
		}
		seen := found && !w.ExpectAbsent && current == w.Expect
		if w.KeepUnseenTemporary && found && !seen && (w.Renewal || current < 0) {
			return false, nil
		}
		if w.Conditional && !seen && !(w.ExpectAbsent && !found) {
			return false, nil
		}
	}
	return true, cache.SetWithTTL(cacheKey, w.Value, w.TTL)
}
