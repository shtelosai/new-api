package service

import (
	"fmt"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
)

// 降级绑定：会话原本的高优先级渠道在软冷却（自己这次失败换了渠道，或选路时跳过了冷却中的渠道），
// 请求落到了低优先级渠道。成功后若照常按完整 TTL 绑定，之后每次成功都会续期，冷却结束也回不去；
// 2026-11-23 P-000133（214→228）、P-000135（269→216）都是这样被粘在缓存不稳的备用渠道上。
// 这里把这种绑定的有效期压到「被跳过的高优先级渠道恢复可选」为止，到期后重新按优先级选回主渠道。

// affinityChannelPriority 取渠道优先级；测试里替换。
var affinityChannelPriority = func(channelID int) (int64, bool) {
	channel, err := model.CacheGetChannel(channelID)
	if err != nil || channel == nil {
		return 0, false
	}
	return channel.GetPriority(), true
}

// peekChannelSoftCooldownAvailableAt 只读冷却记录，不领恢复试探名额（GetChannelSoftCooldown 到期后会领）。
func peekChannelSoftCooldownAvailableAt(c *gin.Context, channelID int, modelName string, now time.Time) (time.Time, bool) {
	if !operation_setting.IsSoftFailureCooldownEnabled() || softCooldownCacheCircuitOpen(c) {
		return time.Time{}, false
	}
	ctx, cancel := channelSoftCooldownCacheContext(c)
	defer cancel()
	entry, found, err := getChannelSoftCooldownCache().GetWithContext(ctx, fmt.Sprintf("%d:%s", channelID, modelName))
	if err != nil || !found {
		return time.Time{}, false
	}
	if entry.ExpiresAt.After(now) {
		return entry.ExpiresAt, true
	}
	if entry.ProbeAfterExpiry {
		// 已到期、等恢复试探：很快就能再选，按一个试探间隔算。
		return now.Add(responsesRecoveryProbeInterval), true
	}
	return time.Time{}, false
}

// coolingCandidateChannelIDs 本请求里因冷却没用上的渠道：选路时跳过的，加上本请求失败后换掉的。
func coolingCandidateChannelIDs(c *gin.Context, boundChannelID int) []int {
	seen := map[int]struct{}{boundChannelID: {}}
	ids := make([]int, 0, 4)
	add := func(id int) {
		if id <= 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if info, ok := getSoftCooldownLogInfo(c); ok {
		for _, id := range info.SkippedChannelIDs {
			add(id)
		}
	}
	if c != nil {
		for _, raw := range c.GetStringSlice("use_channel") {
			if id, err := strconv.Atoi(raw); err == nil {
				add(id)
			}
		}
	}
	return ids
}

// fallbackAffinityTTL 若这次绑定的渠道是因更高优先级渠道冷却而降级选中的，返回绑定该保留多久。
func fallbackAffinityTTL(c *gin.Context, boundChannelID int, modelName string, now time.Time) (time.Duration, bool) {
	if c == nil || boundChannelID <= 0 || modelName == "" || !operation_setting.IsSoftFailureCooldownEnabled() {
		return 0, false
	}
	candidates := coolingCandidateChannelIDs(c, boundChannelID)
	if len(candidates) == 0 {
		return 0, false
	}
	boundPriority, ok := affinityChannelPriority(boundChannelID)
	if !ok {
		return 0, false
	}
	var earliest time.Time
	for _, id := range candidates {
		priority, ok := affinityChannelPriority(id)
		if !ok || priority <= boundPriority {
			continue
		}
		availableAt, cooling := peekChannelSoftCooldownAvailableAt(c, id, modelName, now)
		if !cooling {
			continue
		}
		if earliest.IsZero() || availableAt.Before(earliest) {
			earliest = availableAt
		}
	}
	if earliest.IsZero() {
		return 0, false
	}
	ttl := earliest.Sub(now)
	if ttl < time.Second {
		ttl = time.Second
	}
	return ttl, true
}

func recordAffinityFallbackForLog(c *gin.Context, ttl time.Duration) {
	info := getOrCreateSoftCooldownLogInfo(c)
	if info != nil {
		info.AffinityFallbackSeconds = int((ttl + time.Second - 1) / time.Second)
	}
}
