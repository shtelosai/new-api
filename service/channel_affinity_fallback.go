package service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/cachex"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/samber/hot"
)

// 降级绑定：会话原本的高优先级渠道在软冷却（选路时跳过了冷却中的渠道，或本请求在它上面失败被冷却），
// 请求落到了低优先级渠道。成功后若照常按完整 TTL 绑定，之后每次成功都会续期，冷却结束也回不去；
// 2026-11-23 P-000133（214→228）、P-000135（269→216）都是这样被粘在缓存不稳的备用渠道上。
// 这里把这种绑定的有效期压到「那些高优先级渠道恢复可选」为止，并把这个期限单独存下来：
// 冷却期内同一会话再次直接命中备用渠道成功，也只续到原期限，不会恢复完整 TTL；到期后重新按优先级选。

const (
	channelAffinityFallbackNamespace = "new-api:channel_affinity_fallback:v1"
	channelAffinityFallbackCapacity  = 50_000
	channelAffinityFallbackTimeout   = 200 * time.Millisecond
	ginKeyAffinityCoolingCandidates  = "channel_affinity_cooling_candidates"
)

// channelAffinityFallbackEntry 某个会话绑定是降级绑定：绑在 ChannelID 上，只到 UntilMs 为止。
type channelAffinityFallbackEntry struct {
	ChannelID int   `json:"channel_id"`
	UntilMs   int64 `json:"until_ms"`
}

type affinityCoolingCandidate struct {
	ChannelID int
	ModelName string
}

var (
	channelAffinityFallbackOnce  sync.Once
	channelAffinityFallbackCache *cachex.HybridCache[channelAffinityFallbackEntry]
)

func getChannelAffinityFallbackCache() *cachex.HybridCache[channelAffinityFallbackEntry] {
	channelAffinityFallbackOnce.Do(func() {
		channelAffinityFallbackCache = cachex.NewHybridCache[channelAffinityFallbackEntry](cachex.HybridCacheConfig[channelAffinityFallbackEntry]{
			Namespace: cachex.Namespace(channelAffinityFallbackNamespace),
			Redis:     common.RDB,
			RedisEnabled: func() bool {
				return common.RedisEnabled && common.RDB != nil
			},
			RedisCodec: cachex.JSONCodec[channelAffinityFallbackEntry]{},
			Memory: func() *hot.HotCache[string, channelAffinityFallbackEntry] {
				return hot.NewHotCache[string, channelAffinityFallbackEntry](hot.LRU, channelAffinityFallbackCapacity).
					WithTTL(time.Hour).
					WithJanitor().
					Build()
			},
		})
	})
	return channelAffinityFallbackCache
}

// 收尾时请求可能已经结束（读完即断开），缓存读写不能用请求的 context，否则 Redis 直接失败。
func channelAffinityFallbackContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), channelAffinityFallbackTimeout)
}

// affinityChannelPriority 取渠道优先级；测试里替换。
var affinityChannelPriority = func(channelID int) (int64, bool) {
	channel, err := model.CacheGetChannel(channelID)
	if err != nil || channel == nil {
		return 0, false
	}
	return channel.GetPriority(), true
}

// recordAffinityCoolingCandidate 记下本请求里确认在冷却的渠道（选路跳过的、本请求失败被冷却的），
// 连同当时写冷却用的模型名，收尾写绑定时按同一个键去查。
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

// peekChannelSoftCooldownExpiresAt 只读冷却记录的到期时间，不领恢复试探名额（GetChannelSoftCooldown 到期后会领）。
// 已到期（含等恢复试探的）一律算可选：试探名额与再失败由正常选路负责。
func peekChannelSoftCooldownExpiresAt(channelID int, modelName string, now time.Time) (time.Time, bool, error) {
	ctx, cancel := channelAffinityFallbackContext()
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

// newFallbackDeadline 本请求是否因更高优先级渠道冷却才落到 boundChannelID；是则返回该绑定保留到何时。
// 高优先级渠道在本请求里确实冷却过、此刻已恢复（如被并发试探放开）时，返回 now：绑定立刻到期，下一请求就回去。
func newFallbackDeadline(c *gin.Context, boundChannelID int, now time.Time) (time.Time, bool) {
	candidates := affinityCoolingCandidates(c)
	if len(candidates) == 0 {
		return time.Time{}, false
	}
	boundPriority, ok := affinityChannelPriority(boundChannelID)
	if !ok {
		return time.Time{}, false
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
		expiresAt, cooling, err := peekChannelSoftCooldownExpiresAt(item.ChannelID, item.ModelName, now)
		if err != nil {
			channelSoftCooldownCacheErrors.WithLabelValues("affinity_fallback_get").Inc()
			// 读不到就按冷却时长兜底，宁可早点回去试，也不绑满完整 TTL。
			expiresAt, cooling = now.Add(time.Duration(operation_setting.GetSoftFailureCooldownSeconds())*time.Second), true
		}
		if !cooling {
			expiresAt = now
		}
		if !found || expiresAt.Before(deadline) {
			deadline, found = expiresAt, true
		}
	}
	return deadline, found
}

// affinityBindingTTL 写绑定前算有效期，返回 bind=false 表示这次不写绑定（并删掉现有绑定），下一请求重新按优先级选：
//   - 新的降级绑定：存下期限，绑定只保留到那时；高优先级渠道此刻已恢复则不绑。
//   - 冷却期内同一备用渠道续绑：沿用原期限，过了期限就不再绑。
//   - 绑到别的渠道（已回到主渠道或换了渠道）：清掉降级记录，按完整 TTL。
func affinityBindingTTL(c *gin.Context, cacheKey string, boundChannelID int, fullTTL time.Duration) (time.Duration, bool) {
	if c == nil || cacheKey == "" || boundChannelID <= 0 || !operation_setting.IsSoftFailureCooldownEnabled() {
		return fullTTL, true
	}
	now := time.Now()
	cache := getChannelAffinityFallbackCache()
	ctx, cancel := channelAffinityFallbackContext()
	defer cancel()

	if deadline, ok := newFallbackDeadline(c, boundChannelID, now); ok {
		ttl := deadline.Sub(now)
		if ttl < fullTTL {
			if ttl < minFallbackBindingTTL {
				_, _ = cache.DeleteMany([]string{cacheKey})
				return 0, false
			}
			if err := cache.SetWithTTLContext(ctx, cacheKey, channelAffinityFallbackEntry{ChannelID: boundChannelID, UntilMs: deadline.UnixMilli()}, ttl); err != nil {
				common.SysError(fmt.Sprintf("channel affinity fallback set failed: err=%v", err))
			}
			return ttl, true
		}
	}

	entry, found, err := cache.GetWithContext(ctx, cacheKey)
	if err != nil || !found {
		return fullTTL, true
	}
	if entry.ChannelID == boundChannelID {
		ttl := time.UnixMilli(entry.UntilMs).Sub(now)
		if ttl >= minFallbackBindingTTL {
			if ttl > fullTTL {
				ttl = fullTTL
			}
			return ttl, true
		}
		_, _ = cache.DeleteMany([]string{cacheKey})
		return 0, false
	}
	_, _ = cache.DeleteMany([]string{cacheKey})
	return fullTTL, true
}

// minFallbackBindingTTL 降级期限剩得比这还少就不再绑定，直接让下一请求按优先级选。
const minFallbackBindingTTL = 100 * time.Millisecond
