package service

import (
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

// P-000133：主渠道 214 被别人的失败冷却，会话改走 228；冷却结束后应能回到 214，而不是一直粘在 228。
func TestFallbackAffinityExpiresWhenHigherPriorityChannelRecovers(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 1)
	const primary, backup = 92140, 92280
	model := fmt.Sprintf("gpt-fallback-%d", time.Now().UnixNano())
	withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
	cleanupChannelSoftCooldownKey(t, primary, model)
	session := fmt.Sprintf("session-%d", time.Now().UnixNano())

	RecordChannelSoftCooldown(nil, primary, model, 502, "server_error")
	c := newTworkSessionAffinityContext("/v1/responses", model, session)
	_, _ = GetPreferredChannelByAffinity(c, model, "default")
	recordSoftCooldownSkippedChannelForLog(c, primary)
	RecordChannelAffinity(c, backup)
	t.Cleanup(func() { ClearCurrentChannelAffinityCache(c) })

	info, ok := getSoftCooldownLogInfo(c)
	require.True(t, ok)
	assert.Equal(t, 1, info.AffinityFallbackSeconds, "降级绑定只保留到主渠道冷却结束")

	again := newTworkSessionAffinityContext("/v1/responses", model, session)
	channelID, found := GetPreferredChannelByAffinity(again, model, "default")
	require.True(t, found)
	assert.Equal(t, backup, channelID, "冷却期间仍粘在备用渠道，不来回切")

	require.Eventually(t, func() bool {
		_, found := GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", model, session), model, "default")
		return !found
	}, 3*time.Second, 50*time.Millisecond, "主渠道恢复后绑定到期，重新按优先级选")
}

// P-000135：本请求在 269 上失败（冷却），换到 216 成功；269 记在 use_channel 里而不在跳过列表里。
func TestFallbackAffinityCoversChannelThatFailedInThisRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const primary, backup = 92690, 92160
	model := fmt.Sprintf("claude-fallback-%d", time.Now().UnixNano())
	withAffinityPriorities(t, map[int]int64{primary: 150, backup: 130})
	cleanupChannelSoftCooldownKey(t, primary, model)

	c := newTworkSessionAffinityContext("/v1/messages", model, fmt.Sprintf("s-%d", time.Now().UnixNano()))
	_, _ = GetPreferredChannelByAffinity(c, model, "default")
	c.Set("use_channel", []string{fmt.Sprint(primary), fmt.Sprint(backup)})
	RecordChannelSoftCooldown(c, primary, model, 500, "server_error")

	ttl, ok := fallbackAffinityTTL(c, backup, model, time.Now())
	require.True(t, ok)
	assert.InDelta(t, 60, ttl.Seconds(), 2)
}

func TestFallbackAffinityKeepsFullTTLWhenNotADowngrade(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const cooled, bound = 93001, 93002
	model := fmt.Sprintf("m-%d", time.Now().UnixNano())
	cleanupChannelSoftCooldownKey(t, cooled, model)
	RecordChannelSoftCooldown(nil, cooled, model, 502, "server_error")

	c := newTworkSessionAffinityContext("/v1/responses", model, "s")
	recordSoftCooldownSkippedChannelForLog(c, cooled)

	withAffinityPriorities(t, map[int]int64{cooled: 90, bound: 100})
	_, ok := fallbackAffinityTTL(c, bound, model, time.Now())
	assert.False(t, ok, "落到的渠道优先级不低于冷却渠道，不算降级")

	withAffinityPriorities(t, map[int]int64{cooled: 100, bound: 100})
	_, ok = fallbackAffinityTTL(c, bound, model, time.Now())
	assert.False(t, ok, "同优先级不算降级")
}

func TestFallbackAffinityIgnoresChannelsNotCooling(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const other, bound = 93011, 93012
	withAffinityPriorities(t, map[int]int64{other: 100, bound: 90})
	c := newTworkSessionAffinityContext("/v1/responses", "m-not-cooling", "s")
	c.Set("use_channel", []string{fmt.Sprint(other), fmt.Sprint(bound)}) // 失败了但没进冷却（如 400）
	_, ok := fallbackAffinityTTL(c, bound, "m-not-cooling", time.Now())
	assert.False(t, ok)
}

func TestFallbackAffinityDisabledWithSoftCooldownOff(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, false, 60)
	withAffinityPriorities(t, map[int]int64{1: 100, 2: 90})
	c := newTworkSessionAffinityContext("/v1/responses", "m", "s")
	c.Set("use_channel", []string{"1", "2"})
	_, ok := fallbackAffinityTTL(c, 2, "m", time.Now())
	assert.False(t, ok)
}

// 已到期等恢复试探的渠道：按一个试探间隔算，而且只读不领试探名额。
func TestPeekCooldownDoesNotTakeRecoveryProbeSlot(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 60)
	const channelID = 93021
	model := fmt.Sprintf("m-probe-%d", time.Now().UnixNano())
	key := fmt.Sprintf("%d:%s", channelID, model)
	t.Cleanup(func() { _, _ = getChannelSoftCooldownCache().DeleteMany([]string{key}) })
	past := time.Now().Add(-time.Second)
	require.NoError(t, getChannelSoftCooldownCache().SetWithTTL(key, ChannelSoftCooldownEntry{
		ExpiresAt: past, ExpiresAtMs: past.UnixMilli(), ProbeAfterExpiry: true, Strikes: 1,
	}, time.Hour))

	now := time.Now()
	at, cooling := peekChannelSoftCooldownAvailableAt(nil, channelID, model, now)
	require.True(t, cooling)
	assert.Equal(t, now.Add(responsesRecoveryProbeInterval), at)
	entry, found, err := getChannelSoftCooldownCache().Get(key)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, entry.ExpiresAt.Equal(past), "只读，不改记录")
}
