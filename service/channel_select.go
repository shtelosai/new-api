package service

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
)

type RetryParam struct {
	Ctx                    *gin.Context
	TokenGroup             string
	ModelName              string
	RequestPath            string
	TokenId                int
	Retry                  *int
	ExcludedChannelIds     map[int]struct{}
	UseSoftFailureCooldown bool
	resetNextTry           bool
}

var ErrNoUntriedChannel = errors.New("no untried channel")

// ErrAllChannelsCooling distinguishes temporary cooldown exhaustion from an
// ordinary lack of eligible channels.
var ErrAllChannelsCooling = errors.New("all eligible channels are cooling down")

// AllChannelsCoolingError carries the earliest time at which selection can be retried.
type AllChannelsCoolingError struct {
	earliestExpiresAt time.Time
}

func (e *AllChannelsCoolingError) Error() string {
	return ErrAllChannelsCooling.Error()
}

func (e *AllChannelsCoolingError) Unwrap() error {
	return ErrAllChannelsCooling
}

func (e *AllChannelsCoolingError) RetryAfterSeconds() int {
	if e == nil {
		return 1
	}
	seconds := int(math.Ceil(time.Until(e.earliestExpiresAt).Seconds()))
	if seconds < 1 {
		return 1
	}
	return seconds
}

func (p *RetryParam) GetRetry() int {
	if p.Retry == nil {
		return 0
	}
	return *p.Retry
}

func (p *RetryParam) SetRetry(retry int) {
	p.Retry = &retry
}

func (p *RetryParam) IncreaseRetry() {
	if p.resetNextTry {
		p.resetNextTry = false
		return
	}
	if p.Retry == nil {
		p.Retry = new(int)
	}
	*p.Retry++
}

func (p *RetryParam) ResetRetryNextTry() {
	p.resetNextTry = true
}

func (p *RetryParam) ExcludeChannel(channelId int) {
	if channelId <= 0 {
		return
	}
	if p.ExcludedChannelIds == nil {
		p.ExcludedChannelIds = make(map[int]struct{})
	}
	p.ExcludedChannelIds[channelId] = struct{}{}
}

func (p *RetryParam) HasExcludedChannels() bool {
	return len(p.ExcludedChannelIds) > 0
}

func (p *RetryParam) selectChannel(group string, retry int, excluded map[int]struct{}) (*model.Channel, error) {
	policy, present := common.GetContextKeyType[model.TworkRoutePolicy](p.Ctx, constant.ContextKeyTworkRoutePolicy)
	if !present || !policy.ModelRoute {
		return model.GetRandomSatisfiedChannelExcluding(group, p.ModelName, retry, p.RequestPath, p.TokenId, excluded, policy)
	}
	name := p.ModelName
	if policy.ModelRoute {
		name = common.GetContextKeyString(p.Ctx, constant.ContextKeyTworkRouteModel)
	}
	preferredID := 0
	if len(excluded) == 0 {
		preferredID, _ = GetPreferredChannelByAffinity(p.Ctx, name, group)
	}
	channel, err := model.GetTworkRoutedChannel(p.Ctx.Request.Context(), group, name, p.TokenId, p.RequestPath, policy, excluded, preferredID)
	if channel != nil && channel.Id == preferredID {
		MarkChannelAffinityUsed(p.Ctx, group, channel.Id)
	}
	return channel, err
}

func getRandomSatisfiedChannelSkippingSoftCooldown(param *RetryParam, group string, retry int, excludedChannelIds map[int]struct{}) (*model.Channel, map[int]struct{}, time.Time, error) {
	if !operation_setting.IsSoftFailureCooldownEnabled() {
		channel, err := param.selectChannel(group, retry, excludedChannelIds)
		return channel, excludedChannelIds, time.Time{}, err
	}

	localExcludedChannelIds := excludedChannelIds
	copiedExclusions := false
	var earliestExpiresAt time.Time
	var earliestChannel *model.Channel
	var earliestEntry ChannelSoftCooldownEntry
	avoidedChannelID := 0
	avoidReleased := false
	for {
		channel, err := param.selectChannel(group, retry, localExcludedChannelIds)
		if err == nil && channel == nil && avoidedChannelID > 0 && !avoidReleased {
			// 其他渠道不可用或仅此一个渠道：先放开避让，让原渠道走正常冷却检查，绝不因避让返回 503。
			delete(localExcludedChannelIds, avoidedChannelID)
			avoidReleased = true
			continue
		}
		if err == nil && channel == nil && earliestChannel != nil && claimCoolingFallback(param.Ctx, fmt.Sprintf("%d:%s", earliestChannel.Id, param.ModelName), earliestEntry) {
			// 候选全在冷却：先放行最早到期的那个试一次，还失败才算全部不可用；每个请求只放行一次。
			return earliestChannel, localExcludedChannelIds, time.Time{}, nil
		}
		if err != nil || channel == nil {
			return channel, localExcludedChannelIds, earliestExpiresAt, err
		}

		if !avoidReleased {
			if targetAvoidID := getAffinityAvoidedChannelID(param.Ctx); targetAvoidID > 0 && channel.Id == targetAvoidID {
				avoidedChannelID = targetAvoidID
				RecordAffinityUncooledFallbackCandidate(param.Ctx, channel.Id, param.ModelName)
				if !copiedExclusions {
					localExcludedChannelIds = make(map[int]struct{}, len(excludedChannelIds)+1)
					for channelID := range excludedChannelIds {
						localExcludedChannelIds[channelID] = struct{}{}
					}
					copiedExclusions = true
				}
				localExcludedChannelIds[channel.Id] = struct{}{}
				continue
			}
		}

		entry, cooling := GetChannelSoftCooldown(param.Ctx, channel.Id, param.ModelName)
		if !cooling {
			if avoidedChannelID > 0 && !avoidReleased {
				recordSoftCooldownAvoidedChannelForLog(param.Ctx, avoidedChannelID)
			}
			return channel, localExcludedChannelIds, earliestExpiresAt, nil
		}
		if earliestExpiresAt.IsZero() || entry.AvailableAt().Before(earliestExpiresAt) {
			earliestExpiresAt = entry.AvailableAt()
			earliestChannel = channel
			earliestEntry = entry
		}
		recordSoftCooldownSkippedChannelForLog(param.Ctx, channel.Id)
		recordAffinityCoolingCandidate(param.Ctx, channel.Id, param.ModelName)
		channelSoftCooldownSkipped.WithLabelValues(strconv.Itoa(channel.Id)).Inc()
		if !copiedExclusions {
			localExcludedChannelIds = make(map[int]struct{}, len(excludedChannelIds)+1)
			for channelID := range excludedChannelIds {
				localExcludedChannelIds[channelID] = struct{}{}
			}
			copiedExclusions = true
		}
		localExcludedChannelIds[channel.Id] = struct{}{}
	}
}

// CacheGetRandomSatisfiedChannel tries to get a random channel that satisfies the requirements.
// 尝试获取一个满足要求的随机渠道。
//
// For "auto" tokenGroup with cross-group Retry enabled:
// 对于启用了跨分组重试的 "auto" tokenGroup：
//
//   - Each group will exhaust all its priorities before moving to the next group.
//     每个分组会用完所有优先级后才会切换到下一个分组。
//
//   - Uses ContextKeyAutoGroupIndex to track current group index.
//     使用 ContextKeyAutoGroupIndex 跟踪当前分组索引。
//
//   - Uses ContextKeyAutoGroupRetryIndex to track the global Retry count when current group started.
//     使用 ContextKeyAutoGroupRetryIndex 跟踪当前分组开始时的全局重试次数。
//
//   - priorityRetry = Retry - startRetryIndex, represents the priority level within current group.
//     priorityRetry = Retry - startRetryIndex，表示当前分组内的优先级级别。
//
//   - When GetRandomSatisfiedChannel returns nil (priorities exhausted), moves to next group.
//     当 GetRandomSatisfiedChannel 返回 nil（优先级用完）时，切换到下一个分组。
//
// Example flow (2 groups, each with 2 priorities, RetryTimes=3):
// 示例流程（2个分组，每个有2个优先级，RetryTimes=3）：
//
//	Retry=0: GroupA, priority0 (startRetryIndex=0, priorityRetry=0)
//	         分组A, 优先级0
//
//	Retry=1: GroupA, priority1 (startRetryIndex=0, priorityRetry=1)
//	         分组A, 优先级1
//
//	Retry=2: GroupA exhausted → GroupB, priority0 (startRetryIndex=2, priorityRetry=0)
//	         分组A用完 → 分组B, 优先级0
//
//	Retry=3: GroupB, priority1 (startRetryIndex=2, priorityRetry=1)
//	         分组B, 优先级1
func CacheGetRandomSatisfiedChannel(param *RetryParam) (*model.Channel, string, error) {
	var channel *model.Channel
	var err error
	selectGroup := param.TokenGroup
	userGroup := common.GetContextKeyString(param.Ctx, constant.ContextKeyUserGroup)
	useSoftFailureCooldown := param.UseSoftFailureCooldown && operation_setting.IsSoftFailureCooldownEnabled()
	cooldownExcludedChannelIds := param.ExcludedChannelIds
	var earliestCooldownExpiry time.Time

	if param.TokenGroup == "auto" {
		if len(setting.GetAutoGroups()) == 0 {
			return nil, selectGroup, errors.New("auto groups is not enabled")
		}
		autoGroups := GetUserAutoGroup(userGroup)

		// startGroupIndex: the group index to start searching from
		// startGroupIndex: 开始搜索的分组索引
		startGroupIndex := 0
		crossGroupRetry := common.GetContextKeyBool(param.Ctx, constant.ContextKeyTokenCrossGroupRetry)

		if lastGroupIndex, exists := common.GetContextKey(param.Ctx, constant.ContextKeyAutoGroupIndex); exists {
			if idx, ok := lastGroupIndex.(int); ok {
				startGroupIndex = idx
			}
		}

		for i := startGroupIndex; i < len(autoGroups); i++ {
			autoGroup := autoGroups[i]
			// Calculate priorityRetry for current group
			// 计算当前分组的 priorityRetry
			priorityRetry := param.GetRetry()
			// If moved to a new group, reset priorityRetry and update startRetryIndex
			// 如果切换到新分组，重置 priorityRetry 并更新 startRetryIndex
			if i > startGroupIndex {
				priorityRetry = 0
			}
			logger.LogDebug(param.Ctx, "Auto selecting group: %s, priorityRetry: %d", autoGroup, priorityRetry)

			if useSoftFailureCooldown {
				var groupEarliestExpiry time.Time
				channel, cooldownExcludedChannelIds, groupEarliestExpiry, _ = getRandomSatisfiedChannelSkippingSoftCooldown(param, autoGroup, priorityRetry, cooldownExcludedChannelIds)
				if !groupEarliestExpiry.IsZero() && (earliestCooldownExpiry.IsZero() || groupEarliestExpiry.Before(earliestCooldownExpiry)) {
					earliestCooldownExpiry = groupEarliestExpiry
				}
			} else {
				channel, _ = param.selectChannel(autoGroup, priorityRetry, param.ExcludedChannelIds)
			}
			if channel == nil {
				// Current group has no available channel for this model, try next group
				// 当前分组没有该模型的可用渠道，尝试下一个分组
				logger.LogDebug(param.Ctx, "No available channel in group %s for model %s at priorityRetry %d, trying next group", autoGroup, param.ModelName, priorityRetry)
				// 重置状态以尝试下一个分组
				common.SetContextKey(param.Ctx, constant.ContextKeyAutoGroupIndex, i+1)
				common.SetContextKey(param.Ctx, constant.ContextKeyAutoGroupRetryIndex, 0)
				// Reset retry counter so outer loop can continue for next group
				// 重置重试计数器，以便外层循环可以为下一个分组继续
				if !param.HasExcludedChannels() {
					param.SetRetry(0)
				}
				continue
			}
			common.SetContextKey(param.Ctx, constant.ContextKeyAutoGroup, autoGroup)
			selectGroup = autoGroup
			logger.LogDebug(param.Ctx, "Auto selected group: %s", autoGroup)

			// Prepare state for next retry
			// 为下一次重试准备状态
			if !param.HasExcludedChannels() && crossGroupRetry && priorityRetry >= common.RetryTimes {
				// Current group has exhausted all retries, prepare to switch to next group
				// This request still uses current group, but next retry will use next group
				// 当前分组已用完所有重试次数，准备切换到下一个分组
				// 本次请求仍使用当前分组，但下次重试将使用下一个分组
				logger.LogDebug(param.Ctx, "Current group %s retries exhausted (priorityRetry=%d >= RetryTimes=%d), preparing switch to next group for next retry", autoGroup, priorityRetry, common.RetryTimes)
				common.SetContextKey(param.Ctx, constant.ContextKeyAutoGroupIndex, i+1)
				// Reset retry counter so outer loop can continue for next group
				// 重置重试计数器，以便外层循环可以为下一个分组继续
				param.SetRetry(0)
				param.ResetRetryNextTry()
			} else {
				// Stay in current group, save current state
				// 保持在当前分组，保存当前状态
				common.SetContextKey(param.Ctx, constant.ContextKeyAutoGroupIndex, i)
			}
			break
		}
	} else {
		if useSoftFailureCooldown {
			channel, cooldownExcludedChannelIds, earliestCooldownExpiry, err = getRandomSatisfiedChannelSkippingSoftCooldown(param, param.TokenGroup, param.GetRetry(), cooldownExcludedChannelIds)
		} else {
			channel, err = param.selectChannel(param.TokenGroup, param.GetRetry(), param.ExcludedChannelIds)
		}
		if err != nil {
			return nil, param.TokenGroup, err
		}
	}
	if channel == nil && !earliestCooldownExpiry.IsZero() {
		RecordChannelSoftFailoverOutcome(param.Ctx, SoftFailoverOutcomeAllCooling)
		return nil, selectGroup, &AllChannelsCoolingError{earliestExpiresAt: earliestCooldownExpiry}
	}
	if channel == nil && param.HasExcludedChannels() {
		return nil, selectGroup, ErrNoUntriedChannel
	}
	return channel, selectGroup, nil
}

// claimCoolingFallback 「全部冷却时试最早到期的渠道」：每个请求最多一次，且要拿到该渠道×模型的试探名额，
// 同一时刻只放一个请求过去，其余照旧回繁忙；成功清零连续次数，失败算新的一次。
func claimCoolingFallback(c *gin.Context, key string, entry ChannelSoftCooldownEntry) bool {
	if !ChannelFailoverEligible(c) || common.GetContextKeyBool(c, constant.ContextKeyCoolingFallbackUsed) {
		return false
	}
	if !allowResponsesRecoveryProbe(c, key, entry) {
		return false
	}
	common.SetContextKey(c, constant.ContextKeyCoolingFallbackUsed, true)
	return true
}
