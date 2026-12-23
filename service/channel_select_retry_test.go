package service

import (
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seedRetryChannel(t *testing.T, id int, modelName string, priority int64) {
	t.Helper()
	weight := uint(30)
	require.NoError(t, model.DB.Create(&model.Channel{
		Id:       id,
		Type:     1,
		Name:     "retry-channel",
		Key:      "sk-test",
		Status:   common.ChannelStatusEnabled,
		Models:   modelName,
		Group:    "default",
		Priority: &priority,
		Weight:   &weight,
	}).Error)
	require.NoError(t, model.DB.Create(&model.Ability{
		Group:     "default",
		Model:     modelName,
		ChannelId: id,
		Enabled:   true,
		Priority:  &priority,
		Weight:    weight,
	}).Error)
}

func newRetrySelectionParam(modelName string) *RetryParam {
	rec := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(rec)
	common.SetContextKey(ctx, constant.ContextKeyUserGroup, "default")
	return &RetryParam{
		Ctx:         ctx,
		TokenGroup:  "default",
		ModelName:   modelName,
		RequestPath: "/v1/messages",
		Retry:       common.GetPointer(0),
	}
}

func TestCacheGetRandomSatisfiedChannelDoesNotReuseFailedChannel(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })

	modelName := "retry-without-replacement"
	for _, channelID := range []int{3201, 3202} {
		seedRetryChannel(t, channelID, modelName, 95)
	}
	model.InitChannelCache()

	param := newRetrySelectionParam(modelName)
	first, _, err := CacheGetRandomSatisfiedChannel(param)
	require.NoError(t, err)
	require.NotNil(t, first)

	param.ExcludeChannel(first.Id)
	param.SetRetry(1)
	second, _, err := CacheGetRandomSatisfiedChannel(param)
	require.NoError(t, err)
	require.NotNil(t, second)
	assert.NotEqual(t, first.Id, second.Id)
}

func TestCacheGetRandomSatisfiedChannelExhaustsSamePriorityBeforeFallback(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })

	modelName := "retry-priority-fallback"
	seedRetryChannel(t, 3211, modelName, 95)
	seedRetryChannel(t, 3212, modelName, 95)
	seedRetryChannel(t, 3213, modelName, 10)
	model.InitChannelCache()

	param := newRetrySelectionParam(modelName)
	param.ExcludeChannel(3211)
	param.SetRetry(1)

	channel, _, err := CacheGetRandomSatisfiedChannel(param)
	require.NoError(t, err)
	require.NotNil(t, channel)
	assert.Equal(t, 3212, channel.Id)

	param.ExcludeChannel(3212)
	param.SetRetry(2)
	channel, _, err = CacheGetRandomSatisfiedChannel(param)
	require.NoError(t, err)
	require.NotNil(t, channel)
	assert.Equal(t, 3213, channel.Id)
}

func TestCacheGetRandomSatisfiedChannelReportsExhaustedCandidates(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })

	modelName := "retry-candidates-exhausted"
	seedRetryChannel(t, 3221, modelName, 95)
	model.InitChannelCache()

	param := newRetrySelectionParam(modelName)
	param.ExcludeChannel(3221)
	param.SetRetry(1)

	channel, _, err := CacheGetRandomSatisfiedChannel(param)
	assert.Nil(t, channel)
	require.ErrorIs(t, err, ErrNoUntriedChannel)
}

func TestCacheGetRandomSatisfiedChannelSoftCooldownDisabledPreservesSelection(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })
	setupChannelSoftCooldownTest(t, true, 30)

	modelName := "retry-cooldown-disabled"
	seedRetryChannel(t, 3231, modelName, 95)
	seedRetryChannel(t, 3232, modelName, 10)
	model.InitChannelCache()
	cleanupChannelSoftCooldownKey(t, 3231, modelName)
	RecordChannelSoftCooldown(nil, 3231, modelName, 529, "overloaded_error")
	operation_setting.GetChannelHealthSetting().SoftFailureCooldownEnabled = false

	param := newRetrySelectionParam(modelName)
	param.UseSoftFailureCooldown = true
	skippedBefore := readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3231"))
	channel, _, err := CacheGetRandomSatisfiedChannel(param)

	require.NoError(t, err)
	require.NotNil(t, channel)
	assert.Equal(t, 3231, channel.Id)
	assert.Equal(t, 0, param.GetRetry())
	assert.Equal(t, skippedBefore, readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3231")))
	adminInfo := map[string]interface{}{}
	AppendChannelSoftCooldownAdminInfo(param.Ctx, adminInfo)
	assert.NotContains(t, adminInfo, "soft_cooldown")
}

func TestCacheGetRandomSatisfiedChannelSkipsCoolingChannelWithoutConsumingRetry(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })
	setupChannelSoftCooldownTest(t, true, 30)

	modelName := "retry-skip-cooling"
	seedRetryChannel(t, 3241, modelName, 95)
	seedRetryChannel(t, 3242, modelName, 10)
	model.InitChannelCache()
	cleanupChannelSoftCooldownKey(t, 3241, modelName)
	RecordChannelSoftCooldown(nil, 3241, modelName, 529, "overloaded_error")

	param := newRetrySelectionParam(modelName)
	param.UseSoftFailureCooldown = true
	skippedBefore := readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3241"))
	channel, _, err := CacheGetRandomSatisfiedChannel(param)

	require.NoError(t, err)
	require.NotNil(t, channel)
	assert.Equal(t, 3242, channel.Id)
	assert.Equal(t, 0, param.GetRetry(), "跳过冷却渠道不能消耗真实请求的重试计数")
	assert.Empty(t, param.ExcludedChannelIds, "冷却排除只能存在于本次选择调用内部")
	assert.Equal(t, skippedBefore+1, readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3241")))
	adminInfo := map[string]interface{}{}
	AppendChannelSoftCooldownAdminInfo(param.Ctx, adminInfo)
	softCooldown, ok := adminInfo["soft_cooldown"].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, []int{3241}, softCooldown["skipped_channel_ids"])
}

func TestCacheGetRandomSatisfiedChannelSkipsCoolingChannelInAutoGroup(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })
	setupChannelSoftCooldownTest(t, true, 30)

	modelName := "retry-auto-skip-cooling"
	seedRetryChannel(t, 3251, modelName, 95)
	seedRetryChannel(t, 3252, modelName, 10)
	model.InitChannelCache()
	cleanupChannelSoftCooldownKey(t, 3251, modelName)
	RecordChannelSoftCooldown(nil, 3251, modelName, 529, "overloaded_error")

	param := newRetrySelectionParam(modelName)
	param.TokenGroup = "auto"
	param.UseSoftFailureCooldown = true
	channel, group, err := CacheGetRandomSatisfiedChannel(param)

	require.NoError(t, err)
	require.NotNil(t, channel)
	assert.Equal(t, 3252, channel.Id)
	assert.Equal(t, "default", group)
	assert.Equal(t, 0, param.GetRetry())
}

func TestCacheGetRandomSatisfiedChannelReportsAllCandidatesCooling(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })
	setupChannelSoftCooldownTest(t, true, 30)

	modelName := "retry-all-cooling"
	seedRetryChannel(t, 3261, modelName, 95)
	seedRetryChannel(t, 3262, modelName, 10)
	model.InitChannelCache()
	now := time.Now()
	for channelID, expiresAt := range map[int]time.Time{
		3261: now.Add(5 * time.Second),
		3262: now.Add(2 * time.Second),
	} {
		cleanupChannelSoftCooldownKey(t, channelID, modelName)
		require.NoError(t, getChannelSoftCooldownCache().SetWithTTL(
			fmt.Sprintf("%d:%s", channelID, modelName),
			ChannelSoftCooldownEntry{ExpiresAt: expiresAt, StatusCode: 529, ErrorClass: "overloaded"},
			30*time.Second,
		))
	}

	param := newRetrySelectionParam(modelName)
	param.UseSoftFailureCooldown = true
	// 本请求已经放行过一次最早到期的渠道，这里只看全部冷却的报告。
	common.SetContextKey(param.Ctx, constant.ContextKeyCoolingFallbackUsed, true)
	allCoolingBefore := readCounterValue(t, channelSoftFailover.WithLabelValues(SoftFailoverOutcomeAllCooling))
	firstSkippedBefore := readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3261"))
	secondSkippedBefore := readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3262"))
	channel, _, err := CacheGetRandomSatisfiedChannel(param)

	assert.Nil(t, channel)
	require.ErrorIs(t, err, ErrAllChannelsCooling)
	var coolingErr *AllChannelsCoolingError
	require.ErrorAs(t, err, &coolingErr)
	assert.InDelta(t, 2, coolingErr.RetryAfterSeconds(), 1)
	assert.Equal(t, 0, param.GetRetry())
	assert.Empty(t, param.ExcludedChannelIds)
	assert.Equal(t, allCoolingBefore+1, readCounterValue(t, channelSoftFailover.WithLabelValues(SoftFailoverOutcomeAllCooling)))
	assert.Equal(t, firstSkippedBefore+1, readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3261")))
	assert.Equal(t, secondSkippedBefore+1, readCounterValue(t, channelSoftCooldownSkipped.WithLabelValues("3262")))
}

func TestCacheGetRandomSatisfiedChannelTriesEarliestCoolingChannelOnce(t *testing.T) {
	cleanServiceTokenRoutingTables(t)
	previousMemoryCacheEnabled := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = true
	t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })
	setupChannelSoftCooldownTest(t, true, 30)
	modelName := "retry-cooling-fallback"
	seedRetryChannel(t, 3271, modelName, 10)
	seedRetryChannel(t, 3272, modelName, 10)
	model.InitChannelCache()
	now := time.Now()
	for channelID, expiresAt := range map[int]time.Time{
		3271: now.Add(5 * time.Second),
		3272: now.Add(2 * time.Second),
	} {
		cleanupChannelSoftCooldownKey(t, channelID, modelName)
		require.NoError(t, getChannelSoftCooldownCache().SetWithTTL(
			fmt.Sprintf("%d:%s", channelID, modelName),
			ChannelSoftCooldownEntry{ExpiresAt: expiresAt, StatusCode: 529, ErrorClass: "overloaded"},
			30*time.Second,
		))
	}

	param := newRetrySelectionParam(modelName)
	param.UseSoftFailureCooldown = true
	// 候选全在冷却：先放行最早到期的那个试一次。
	channel, _, err := CacheGetRandomSatisfiedChannel(param)
	require.NoError(t, err)
	require.NotNil(t, channel)
	assert.Equal(t, 3272, channel.Id)

	// 它也失败后不再放行第二个，照旧报告全部冷却。
	param.ExcludeChannel(channel.Id)
	channel, _, err = CacheGetRandomSatisfiedChannel(param)
	assert.Nil(t, channel)
	require.ErrorIs(t, err, ErrAllChannelsCooling)
}

func TestAllChannelsCoolingErrorRetryAfterUsesEarliestExpiry(t *testing.T) {
	err := &AllChannelsCoolingError{earliestExpiresAt: time.Now().Add(1500 * time.Millisecond)}
	assert.Equal(t, 2, err.RetryAfterSeconds())

	err.earliestExpiresAt = time.Now().Add(-time.Second)
	assert.Equal(t, 1, err.RetryAfterSeconds())
}

// ⑩ + 避让选路单元测试（内存与 miniredis 两种缓存）：
//  1. 避让跳过原渠道时不调用 GetChannelSoftCooldown（不占用原渠道的恢复试探名额），不改调用方 ExcludedChannelIds，
//     日志只在 admin_info.soft_cooldown 输出 avoided_channel_id 且不写入 skipped_channel_ids；
//  2. 仅一个渠道或备用都在冷却时，在 claimCoolingFallback 之前放开避让照常用原渠道，绝不返回 503/ErrAllChannelsCooling。
func TestCacheGetRandomSatisfiedChannelAvoidsWithoutProbeLeaseAndReleasesWhenNecessary(t *testing.T) {
	for _, backend := range []string{"memory", "redis"} {
		t.Run(backend, func(t *testing.T) {
			cleanServiceTokenRoutingTables(t)
			previousMemoryCacheEnabled := common.MemoryCacheEnabled
			common.MemoryCacheEnabled = true
			t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCacheEnabled })
			setupChannelSoftCooldownTest(t, true, 60)
			if backend == "redis" {
				useMiniRedisForAffinity(t)
			}

			modelName := "retry-avoid-" + backend
			seedRetryChannel(t, 3281, modelName, 95)
			seedRetryChannel(t, 3282, modelName, 10)
			model.InitChannelCache()

			// 给主渠道 3281 放一条已过期的冷却记录（等待 30s 恢复试探名额）。
			key := fmt.Sprintf("%d:%s", 3281, modelName)
			t.Cleanup(func() { _, _ = getChannelSoftCooldownCache().DeleteMany([]string{key}) })
			expiredAt := time.Now().Add(-time.Second)
			require.NoError(t, getChannelSoftCooldownCache().SetWithTTL(key, ChannelSoftCooldownEntry{
				ExpiresAt:        expiredAt,
				ExpiresAtMs:      expiredAt.UnixMilli(),
				ProbeAfterExpiry: true,
				Strikes:          1,
			}, time.Hour))

			// 1. 避让 3281 -> 选到 3282，不改调用方 ExcludedChannelIds，日志记 avoided_channel_id 且不进 skipped_channel_ids。
			callerExcluded := map[int]struct{}{9999: {}}
			param := newRetrySelectionParam(modelName)
			param.UseSoftFailureCooldown = true
			param.ExcludedChannelIds = callerExcluded
			setAffinityAvoidedChannelID(param.Ctx, 3281)

			ch, _, err := CacheGetRandomSatisfiedChannel(param)
			require.NoError(t, err)
			require.NotNil(t, ch)
			assert.Equal(t, 3282, ch.Id)
			assert.Equal(t, map[int]struct{}{9999: {}}, callerExcluded, "避让不得修改调用方传入的 ExcludedChannelIds")
			adminInfo := map[string]interface{}{}
			AppendChannelSoftCooldownAdminInfo(param.Ctx, adminInfo)
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok, "仅有 avoided_channel_id 时也必须输出 admin_info.soft_cooldown")
			assert.Equal(t, 3281, sc["avoided_channel_id"])
			assert.Empty(t, sc["skipped_channel_ids"])

			// 另一请求立刻检查 3281 的冷却：必须能拿到恢复试探名额（证明上面的避让未调用 GetChannelSoftCooldown）。
			probeParam := newRetrySelectionParam(modelName)
			probeParam.Ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			_, cooling := GetChannelSoftCooldown(probeParam.Ctx, 3281, modelName)
			assert.False(t, cooling, "避让不能占用原渠道的恢复试探名额")

			// 清理 3281 冷却记录，令备用 3282 冷却 -> 避让 3281 发现无其他可用渠道时放开避让，直接选回 3281。
			_, _ = getChannelSoftCooldownCache().DeleteMany([]string{key})
			cleanupChannelSoftCooldownKey(t, 3282, modelName)
			RecordChannelSoftCooldown(nil, 3282, modelName, 429, "rate_limit_error")

			releaseExcluded := map[int]struct{}{9998: {}}
			releaseParam := newRetrySelectionParam(modelName)
			releaseParam.UseSoftFailureCooldown = true
			releaseParam.ExcludedChannelIds = releaseExcluded
			setAffinityAvoidedChannelID(releaseParam.Ctx, 3281)

			ch, _, err = CacheGetRandomSatisfiedChannel(releaseParam)
			require.NoError(t, err)
			require.NotNil(t, ch)
			assert.Equal(t, 3281, ch.Id, "备用冷却时必须放开避让返回原渠道，不能报 ErrAllChannelsCooling")
			assert.Equal(t, map[int]struct{}{9998: {}}, releaseExcluded, "放开避让也不得修改调用方传入的 ExcludedChannelIds")
		})
	}
}
