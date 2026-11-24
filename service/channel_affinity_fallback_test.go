package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func withAffinityPriorities(t *testing.T, priorities map[int]int64) {
	t.Helper()
	original := affinityChannelPriority
	affinityChannelPriority = func(id int) (int64, bool) {
		p, ok := priorities[id]
		return p, ok
	}
	t.Cleanup(func() { affinityChannelPriority = original })
}

func uniqueFallbackModel(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func fallbackKey(t *testing.T, name string) string {
	key := "fallback-test:" + name
	t.Cleanup(func() { _, _ = getChannelAffinityFallbackCache().DeleteMany([]string{key}) })
	return key
}

// P-000133：主渠道 214 被别人的失败冷却，会话改走 228；冷却期内一直留在 228（含第二次直接命中 228 成功），
// 冷却结束后绑定到期，重新按优先级选回 214。
func TestFallbackAffinityLastsOnlyUntilPrimaryRecoversEvenAcrossRepeatedSuccess(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 1)
	const primary, backup = 92140, 92280
	model := uniqueFallbackModel("gpt-fallback")
	withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
	cleanupChannelSoftCooldownKey(t, primary, model)
	session := fmt.Sprintf("session-%d", time.Now().UnixNano())

	RecordChannelSoftCooldown(nil, primary, model, 502, "server_error")
	first := newTworkSessionAffinityContext("/v1/responses", model, session)
	_, _ = GetPreferredChannelByAffinity(first, model, "default")
	recordAffinityCoolingCandidate(first, primary, model) // 选路跳过冷却中的主渠道
	RecordChannelAffinity(first, backup)
	t.Cleanup(func() {
		ClearCurrentChannelAffinityCache(first)
		_, _ = getChannelAffinityFallbackCache().DeleteMany([]string{getChannelAffinityMetaKey(first)})
	})

	// 第二个请求直接命中 228 成功：没有任何冷却候选信息，也不能把绑定续成完整 TTL。
	second := newTworkSessionAffinityContext("/v1/responses", model, session)
	channelID, found := GetPreferredChannelByAffinity(second, model, "default")
	require.True(t, found)
	require.Equal(t, backup, channelID, "冷却期间仍粘在备用渠道，不来回切")
	RecordChannelAffinity(second, backup)

	require.Eventually(t, func() bool {
		_, found := GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", model, session), model, "default")
		return !found
	}, 3*time.Second, 50*time.Millisecond, "主渠道冷却结束后降级绑定到期，重新按优先级选")
}

func getChannelAffinityMetaKey(c *gin.Context) string {
	key, _, _ := getChannelAffinityContext(c)
	return key
}

// P-000135：本请求在 269 上失败被冷却，换到 216 成功；冷却由本请求写入，按同一模型名查。
func TestFallbackAffinityCoversChannelThatFailedInThisRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const primary, backup = 92690, 92160
	model := uniqueFallbackModel("claude-fallback")
	withAffinityPriorities(t, map[int]int64{primary: 150, backup: 130})
	cleanupChannelSoftCooldownKey(t, primary, model)

	c := newTworkSessionAffinityContext("/v1/messages", model, "s")
	RecordChannelFailureCooldown(c, primary, model, 500, "server_error")
	require.Equal(t, []affinityCoolingCandidate{{ChannelID: primary, ModelName: model}}, affinityCoolingCandidates(c))

	ttl, bind := affinityBindingTTL(c, fallbackKey(t, model), backup, time.Hour)
	require.True(t, bind)
	assert.InDelta(t, 60, ttl.Seconds(), 2)
}

// 读完即断开：收尾时请求 context 已取消，仍要算出降级期限（Redis 下用请求 context 会直接读失败）。
func TestFallbackAffinityWorksAfterClientDisconnected(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const primary, backup = 92691, 92161
	model := uniqueFallbackModel("gone")
	withAffinityPriorities(t, map[int]int64{primary: 150, backup: 130})
	cleanupChannelSoftCooldownKey(t, primary, model)
	RecordChannelSoftCooldown(nil, primary, model, 500, "server_error")

	c := newTworkSessionAffinityContext("/v1/messages", model, "s")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.Request = c.Request.WithContext(ctx)
	recordAffinityCoolingCandidate(c, primary, model)
	ttl, bind := affinityBindingTTL(c, fallbackKey(t, model), backup, time.Hour)
	require.True(t, bind)
	assert.InDelta(t, 60, ttl.Seconds(), 2)
}

// 高优先级渠道本请求里冷却过、收尾时已被并发试探放开：不绑，下一请求就回去。
func TestFallbackAffinityExpiresImmediatelyWhenPrimaryAlreadyRecovered(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const primary, backup = 93031, 93032
	withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
	c := newTworkSessionAffinityContext("/v1/responses", "m-recovered", "s")
	recordAffinityCoolingCandidate(c, primary, "m-recovered") // 冷却记录已被删
	_, bind := affinityBindingTTL(c, fallbackKey(t, "recovered"), backup, time.Hour)
	assert.False(t, bind)
}

func TestFallbackAffinityKeepsFullTTLWhenNotADowngrade(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const cooled, bound = 93001, 93002
	model := uniqueFallbackModel("m")
	cleanupChannelSoftCooldownKey(t, cooled, model)
	RecordChannelSoftCooldown(nil, cooled, model, 502, "server_error")
	c := newTworkSessionAffinityContext("/v1/responses", model, "s")
	recordAffinityCoolingCandidate(c, cooled, model)

	withAffinityPriorities(t, map[int]int64{cooled: 90, bound: 100})
	ttl, bind := affinityBindingTTL(c, fallbackKey(t, model+"a"), bound, time.Hour)
	assert.True(t, bind)
	assert.Equal(t, time.Hour, ttl, "落到的渠道优先级更高，不算降级")
	withAffinityPriorities(t, map[int]int64{cooled: 100, bound: 100})
	ttl, _ = affinityBindingTTL(c, fallbackKey(t, model+"b"), bound, time.Hour)
	assert.Equal(t, time.Hour, ttl, "同优先级不算降级")
}

// 回到主渠道（或换到别的渠道）后清掉降级记录，恢复完整 TTL。
func TestFallbackRecordClearedWhenBoundElsewhere(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	key := fallbackKey(t, uniqueFallbackModel("back"))
	until := time.Now().Add(30 * time.Second)
	require.NoError(t, getChannelAffinityFallbackCache().SetWithTTL(key, channelAffinityFallbackEntry{ChannelID: 2, UntilMs: until.UnixMilli()}, time.Minute))
	c := newTworkSessionAffinityContext("/v1/responses", "m", "s")

	ttl, bind := affinityBindingTTL(c, key, 2, time.Hour)
	require.True(t, bind)
	assert.InDelta(t, 30, ttl.Seconds(), 2, "同一备用渠道续绑沿用原期限")
	ttl, bind = affinityBindingTTL(c, key, 1, time.Hour)
	assert.True(t, bind)
	assert.Equal(t, time.Hour, ttl, "绑到主渠道恢复完整 TTL")
	_, found, err := getChannelAffinityFallbackCache().Get(key)
	require.NoError(t, err)
	assert.False(t, found, "降级记录已清")
}

// 期限已过（续绑时剩不到 100 毫秒）：不再续绑，否则会被当成普通绑定续满完整 TTL。
func TestFallbackAffinityStopsBindingOncePastDeadline(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	key := fallbackKey(t, uniqueFallbackModel("past"))
	require.NoError(t, getChannelAffinityFallbackCache().SetWithTTL(key, channelAffinityFallbackEntry{ChannelID: 2, UntilMs: time.Now().Add(-time.Millisecond).UnixMilli()}, time.Minute))
	c := newTworkSessionAffinityContext("/v1/responses", "m", "s")
	_, bind := affinityBindingTTL(c, key, 2, time.Hour)
	assert.False(t, bind)
}

func TestFallbackAffinityDisabledWithSoftCooldownOff(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, false, 60)
	withAffinityPriorities(t, map[int]int64{1: 100, 2: 90})
	c := newTworkSessionAffinityContext("/v1/responses", "m", "s")
	recordAffinityCoolingCandidate(c, 1, "m")
	ttl, bind := affinityBindingTTL(c, "k-off", 2, time.Hour)
	assert.True(t, bind)
	assert.Equal(t, time.Hour, ttl)
}

// 已到期等恢复试探：算可选（交给正常选路领试探名额），且只读不改记录。
func TestPeekCooldownTreatsExpiredAsAvailableWithoutTouchingProbe(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 60)
	const channelID = 93021
	model := uniqueFallbackModel("m-probe")
	key := fmt.Sprintf("%d:%s", channelID, model)
	t.Cleanup(func() { _, _ = getChannelSoftCooldownCache().DeleteMany([]string{key}) })
	past := time.Now().Add(-time.Second)
	require.NoError(t, getChannelSoftCooldownCache().SetWithTTL(key, ChannelSoftCooldownEntry{
		ExpiresAt: past, ExpiresAtMs: past.UnixMilli(), ProbeAfterExpiry: true, Strikes: 1,
	}, time.Hour))

	_, cooling, err := peekChannelSoftCooldownExpiresAt(channelID, model, time.Now())
	require.NoError(t, err)
	assert.False(t, cooling)
	entry, found, err := getChannelSoftCooldownCache().Get(key)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, entry.ExpiresAt.Equal(past), "只读，不改记录")
}
