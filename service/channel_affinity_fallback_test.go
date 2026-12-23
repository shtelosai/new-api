package service

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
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

func TestAffinityValueEncodingKeepsLegacyValues(t *testing.T) {
	id, deadline, avoid := decodeAffinityValue(228)
	assert.Equal(t, 228, id)
	assert.True(t, deadline.IsZero(), "旧绑定值就是渠道 ID")
	assert.False(t, avoid)

	at := time.UnixMilli(1795500000123)
	encoded := encodeAffinityValue(228, at)
	assert.Less(t, encoded, 0, "新格式用负数标记")
	id, deadline, avoid = decodeAffinityValue(encoded)
	assert.Equal(t, 228, id)
	assert.True(t, deadline.Equal(at))
	assert.False(t, avoid)
	assert.Equal(t, 228, encodeAffinityValue(228, time.Time{}))

	// 避让标记编解码与边界：值为 -(渠道 ID + 期限 Unix 秒 × 系数)，大渠道 ID 不编码。
	avoidEncoded, ok := encodeAffinityAvoidValue(228, at)
	require.True(t, ok)
	assert.Equal(t, -(228 + int(at.Unix())*affinityDeadlineFactor), avoidEncoded)
	id, deadline, avoid = decodeAffinityValue(avoidEncoded)
	assert.Equal(t, 228, id)
	assert.True(t, deadline.Equal(time.Unix(at.Unix(), 0)))
	assert.True(t, avoid)
	// 兼容旧版本：用旧解码公式（v%factor 与 UnixMilli(v/factor)）解出来的期限早于现在（1970 年初），旧实例会当无绑定处理。
	legacyV := -avoidEncoded
	assert.Equal(t, 228, legacyV%affinityDeadlineFactor)
	legacyDeadline := time.UnixMilli(int64(legacyV / affinityDeadlineFactor))
	assert.True(t, legacyDeadline.Before(time.Now()), "旧解码公式解出的期限必须早于现在，实际=%v", legacyDeadline)
	_, ok = encodeAffinityAvoidValue(affinityDeadlineFactor, at)
	assert.False(t, ok, "渠道 ID >= affinityDeadlineFactor 不写避让标记")
	_, ok = encodeAffinityAvoidValue(228, time.Time{})
	assert.False(t, ok, "零期限不写避让标记")

	// 渠道 ID 没有上限：大 ID 的普通绑定原样读回，不会被误当成过期的降级绑定。
	id, deadline, avoid = decodeAffinityValue(1000228)
	assert.Equal(t, 1000228, id)
	assert.True(t, deadline.IsZero())
	assert.False(t, avoid)
	assert.Equal(t, 1000228, encodeAffinityValue(1000228, at), "大 ID 不做降级编码")
}

// P-000133：主渠道 214 被别人的失败冷却，会话改走 228；冷却期内一直留在 228（含第二次直接命中 228 成功），
// 冷却结束后绑定失效，重新按优先级选回 214。
func TestFallbackAffinityLastsOnlyUntilPrimaryRecoversEvenAcrossRepeatedSuccess(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 4)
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
	t.Cleanup(func() { ClearCurrentChannelAffinityCache(first) })

	// 第二个请求直接命中 228 成功：没有任何冷却候选信息，也不能把绑定续过期限。
	second := newTworkSessionAffinityContext("/v1/responses", model, session)
	channelID, found := GetPreferredChannelByAffinity(second, model, "default")
	require.True(t, found)
	require.Equal(t, backup, channelID, "冷却期间仍粘在备用渠道，不来回切")
	RecordChannelAffinity(second, backup)

	require.Eventually(t, func() bool {
		c := newTworkSessionAffinityContext("/v1/responses", model, session)
		if id, found := GetPreferredChannelByAffinity(c, model, "default"); found {
			RecordChannelAffinity(c, id) // 期间不断有请求命中备用并续绑
			return false
		}
		return true
	}, 7*time.Second, 100*time.Millisecond, "主渠道冷却结束后降级绑定失效，重新按优先级选")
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

	w, ok := affinityBindingValue(c, "k", backup, time.Hour)
	require.True(t, ok)
	assert.InDelta(t, 60, w.TTL.Seconds(), 2)
	assert.True(t, w.Conditional && w.ExpectAbsent, "新的降级绑定：本请求没读到绑定，要求写入时仍没有绑定")
	id, deadline, avoid := decodeAffinityValue(w.Value)
	assert.Equal(t, backup, id)
	assert.False(t, avoid)
	assert.InDelta(t, 60, time.Until(deadline).Seconds(), 2)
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
	w, ok := affinityBindingValue(c, "k", backup, time.Hour)
	require.True(t, ok)
	assert.InDelta(t, 60, w.TTL.Seconds(), 2)
}

// 高优先级渠道本请求里冷却过、收尾时已被并发试探放开：不写，下一请求就回去。
func TestFallbackAffinitySkipsWriteWhenPrimaryAlreadyRecovered(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const primary, backup = 93031, 93032
	withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
	c := newTworkSessionAffinityContext("/v1/responses", "m-recovered", "s")
	recordAffinityCoolingCandidate(c, primary, "m-recovered") // 冷却记录已被删
	_, ok := affinityBindingValue(c, "k", backup, time.Hour)
	assert.False(t, ok)
}

// 跨过期限的备用请求：选路时读到的降级期限已过，收尾不再写，也不删掉并发请求刚写的主渠道绑定。
func TestStaleFallbackRequestDoesNotOverwriteNewBinding(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	const primary, backup = 93041, 93042
	model := uniqueFallbackModel("stale")
	withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
	session := fmt.Sprintf("s-%d", time.Now().UnixNano())

	stale := newTworkSessionAffinityContext("/v1/responses", model, session)
	_, _ = GetPreferredChannelByAffinity(stale, model, "default")
	setAffinityBindingSnapshot(stale, affinityBindingSnapshot{CacheKey: getChannelAffinityMetaKeyForTest(stale), ChannelID: backup, Deadline: time.Now().Add(time.Second)})

	fresh := newTworkSessionAffinityContext("/v1/responses", model, session)
	_, _ = GetPreferredChannelByAffinity(fresh, model, "default")
	RecordChannelAffinity(fresh, primary) // 并发请求已回到主渠道
	t.Cleanup(func() { ClearCurrentChannelAffinityCache(fresh) })

	RecordChannelAffinity(stale, backup) // 旧的备用流此刻才结束
	id, found := GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", model, session), model, "default")
	require.True(t, found)
	assert.Equal(t, primary, id)
}

// 普通 TTL 比剩余期限短：每次续绑只按普通 TTL，但期限跟着值走，续多少次也不超过它。
func TestFallbackRenewalNeverPassesDeadlineWithShortNormalTTL(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, true, 60)
	c := newTworkSessionAffinityContext("/v1/responses", "m", "s")
	deadline := time.UnixMilli(time.Now().Add(5 * time.Second).UnixMilli())
	raw := encodeAffinityValue(2, deadline)
	setAffinityBindingSnapshot(c, affinityBindingSnapshot{CacheKey: "k", RawValue: raw, ChannelID: 2, Deadline: deadline})

	w, ok := affinityBindingValue(c, "k", 2, 10*time.Second)
	require.True(t, ok)
	assert.LessOrEqual(t, w.TTL, time.Until(deadline)+time.Millisecond)
	_, kept, avoid := decodeAffinityValue(w.Value)
	assert.True(t, kept.Equal(deadline), "续绑沿用原期限")
	assert.False(t, avoid)
	assert.True(t, w.Conditional && !w.ExpectAbsent && w.Expect == raw, "续绑要求当前值仍是读到的那条")

	w, ok = affinityBindingValue(c, "k", 2, 2*time.Second)
	require.True(t, ok)
	assert.Equal(t, 2*time.Second, w.TTL, "普通 TTL 更短就按普通 TTL")
	_, kept, avoid = decodeAffinityValue(w.Value)
	assert.True(t, kept.Equal(deadline))
	assert.False(t, avoid)

	// 选路读到的是别的渠道（本请求换了渠道成功）：不沿用那个期限。
	w, _ = affinityBindingValue(c, "k", 3, time.Hour)
	assert.Equal(t, 3, w.Value)
	assert.Equal(t, time.Hour, w.TTL)
	// auto 逐组读：前一组的快照不能串到另一个键上。
	w, _ = affinityBindingValue(c, "k-other-group", 2, time.Hour)
	assert.Equal(t, 2, w.Value)
	assert.Equal(t, time.Hour, w.TTL)
	// 剩余期限不到 3 秒（大于缓存写超时）就不再续写。
	setAffinityBindingSnapshot(c, affinityBindingSnapshot{CacheKey: "k", ChannelID: 2, Deadline: time.Now().Add(2 * time.Second)})
	_, ok = affinityBindingValue(c, "k", 2, time.Hour)
	assert.False(t, ok)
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
	w, ok := affinityBindingValue(c, "k", bound, time.Hour)
	assert.True(t, ok)
	assert.Equal(t, bound, w.Value)
	assert.Equal(t, time.Hour, w.TTL, "落到的渠道优先级更高，不算降级")
	withAffinityPriorities(t, map[int]int64{cooled: 100, bound: 100})
	w, _ = affinityBindingValue(c, "k", bound, time.Hour)
	assert.Equal(t, bound, w.Value)
	assert.Equal(t, time.Hour, w.TTL, "同优先级不算降级")
}

func TestFallbackAffinityDisabledWithSoftCooldownOff(t *testing.T) {
	gin.SetMode(gin.TestMode)
	setupChannelSoftCooldownTest(t, false, 60)
	withAffinityPriorities(t, map[int]int64{1: 100, 2: 90})
	c := newTworkSessionAffinityContext("/v1/responses", "m", "s")
	recordAffinityCoolingCandidate(c, 1, "m")
	w, ok := affinityBindingValue(c, "k", 2, time.Hour)
	assert.True(t, ok)
	assert.Equal(t, 2, w.Value)
	assert.Equal(t, time.Hour, w.TTL)
}

// 并发：同一会话两个请求都靠降级绑定走备用；其中一个让主渠道提前恢复并写回主渠道绑定，
// 另一个备用请求随后才成功（期限还剩很多）——续绑是比较写入，不能把主渠道盖回去。内存与 Redis 两种后端。
func TestFallbackRenewalDoesNotOverwritePrimaryRestoredMeanwhile(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, backend := range []string{"memory", "redis"} {
		t.Run(backend, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			if backend == "redis" {
				useMiniRedisForAffinity(t)
			}
			const primary, backup = 93051, 93052
			model := uniqueFallbackModel("cas-" + backend)
			withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
			session := fmt.Sprintf("s-%s-%d", backend, time.Now().UnixNano())

			// 先有一条降级绑定：会话绑在备用渠道，期限 40 秒后。
			seed := newTworkSessionAffinityContext("/v1/responses", model, session)
			_, _ = GetPreferredChannelByAffinity(seed, model, "default")
			key := getChannelAffinityMetaKeyForTest(seed)
			_, err := writeAffinityBinding(key, affinityBindingWrite{Value: encodeAffinityValue(backup, time.Now().Add(40*time.Second)), TTL: time.Minute})
			require.NoError(t, err)
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(seed) })

			slow := newTworkSessionAffinityContext("/v1/responses", model, session)
			id, found := GetPreferredChannelByAffinity(slow, model, "default")
			require.True(t, found)
			require.Equal(t, backup, id)

			fast := newTworkSessionAffinityContext("/v1/responses", model, session)
			_, _ = GetPreferredChannelByAffinity(fast, model, "default")
			RecordChannelAffinity(fast, primary) // 并发请求已回到主渠道

			RecordChannelAffinity(slow, backup) // 慢的备用请求此刻才成功
			id, found = GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", model, session), model, "default")
			require.True(t, found)
			assert.Equal(t, primary, id, "主渠道绑定不能被备用续绑盖回去")

			// 对照：没有并发改动时，同样的续绑会写成功。
			again := newTworkSessionAffinityContext("/v1/responses", model, session+"-solo")
			_, _ = GetPreferredChannelByAffinity(again, model, "default")
			soloKey := getChannelAffinityMetaKeyForTest(again)
			_, err = writeAffinityBinding(soloKey, affinityBindingWrite{Value: encodeAffinityValue(backup, time.Now().Add(40*time.Second)), TTL: time.Minute})
			require.NoError(t, err)
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(again) })
			renew := newTworkSessionAffinityContext("/v1/responses", model, session+"-solo")
			_, _ = GetPreferredChannelByAffinity(renew, model, "default")
			RecordChannelAffinity(renew, backup)
			id, found = GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", model, session+"-solo"), model, "default")
			require.True(t, found)
			assert.Equal(t, backup, id)
		})
	}
}

func getChannelAffinityMetaKeyForTest(c *gin.Context) string {
	key, _, _ := getChannelAffinityContext(c)
	return key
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

// 首次降级：本请求读到冷却、算出备用绑定期间，并发请求已经恢复主渠道并写回绑定——首写也不能盖回去。
func TestFirstFallbackWriteDoesNotOverwritePrimaryRestoredMeanwhile(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, backend := range []string{"memory", "redis"} {
		t.Run(backend, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			if backend == "redis" {
				useMiniRedisForAffinity(t)
			}
			const primary, backup = 93061, 93062
			model := uniqueFallbackModel("first-" + backend)
			withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
			cleanupChannelSoftCooldownKey(t, primary, model)
			session := fmt.Sprintf("s-%s-%d", backend, time.Now().UnixNano())
			RecordChannelSoftCooldown(nil, primary, model, 502, "server_error")

			slow := newTworkSessionAffinityContext("/v1/responses", model, session)
			_, found := GetPreferredChannelByAffinity(slow, model, "default")
			require.False(t, found)
			recordAffinityCoolingCandidate(slow, primary, model)

			fast := newTworkSessionAffinityContext("/v1/responses", model, session)
			_, _ = GetPreferredChannelByAffinity(fast, model, "default")
			RecordChannelAffinity(fast, primary) // 主渠道已恢复、并发请求写回
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(fast) })

			RecordChannelAffinity(slow, backup)
			id, found := GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", model, session), model, "default")
			require.True(t, found)
			assert.Equal(t, primary, id)
		})
	}
}

// 续绑与删绑交错：续绑读到旧值后，别的请求删掉了绑定（如亲和渠道在冷却）——续绑不能把它重建回来。
func TestFallbackRenewalDoesNotRecreateBindingDeletedMeanwhile(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, backend := range []string{"memory", "redis"} {
		t.Run(backend, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			if backend == "redis" {
				useMiniRedisForAffinity(t)
			}
			const backup = 93072
			model := uniqueFallbackModel("del-" + backend)
			withAffinityPriorities(t, map[int]int64{backup: 90})
			session := fmt.Sprintf("s-%s-%d", backend, time.Now().UnixNano())

			seed := newTworkSessionAffinityContext("/v1/responses", model, session)
			_, _ = GetPreferredChannelByAffinity(seed, model, "default")
			_, err := writeAffinityBinding(getChannelAffinityMetaKeyForTest(seed), affinityBindingWrite{Value: encodeAffinityValue(backup, time.Now().Add(40*time.Second)), TTL: time.Minute})
			require.NoError(t, err)

			slow := newTworkSessionAffinityContext("/v1/responses", model, session)
			id, found := GetPreferredChannelByAffinity(slow, model, "default")
			require.True(t, found)
			require.Equal(t, backup, id)

			other := newTworkSessionAffinityContext("/v1/responses", model, session)
			_, _ = GetPreferredChannelByAffinity(other, model, "default")
			require.True(t, DeleteCurrentChannelAffinityBinding(other))

			RecordChannelAffinity(slow, backup)
			_, found = GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", model, session), model, "default")
			assert.False(t, found, "已删的绑定不能被续绑重建")
		})
	}
}

// ⑨ 避让标记：写入、读取、过期、大渠道 ID/无亲和键/熔断不写、以及比较写入（同对话并发写回主渠道时不覆盖）。
// 内存与 miniredis 两种缓存各跑一遍。
func TestAffinityAvoidMarkerReadExpireAndCompareAndSet(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, backend := range []string{"memory", "redis"} {
		t.Run(backend, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			now := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
			restoreClock := SetCooldownClockForTest(func() time.Time { return now })
			t.Cleanup(restoreClock)

			var hook *redisCmdCounterHook
			if backend == "redis" {
				mr := miniredis.RunT(t)
				client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
				hook = &redisCmdCounterHook{}
				client.AddHook(hook)
				originalRDB, originalEnabled := common.RDB, common.RedisEnabled
				common.RDB, common.RedisEnabled = client, true
				ResetSoftCooldownAndAffinityCachesForTest()
				t.Cleanup(func() {
					common.RDB, common.RedisEnabled = originalRDB, originalEnabled
					ResetSoftCooldownAndAffinityCachesForTest()
					_ = client.Close()
				})
			}

			const primary, backup = 93081, 93082
			modelName := uniqueFallbackModel("avoid-" + backend)
			withAffinityPriorities(t, map[int]int64{primary: 100, backup: 90})
			session := fmt.Sprintf("s-avoid-%s-%d", backend, time.Now().UnixNano())

			// 1. 无亲和键、大渠道 ID、缓存已熔断均不写且返回 false。
			noKeyCtx, _ := gin.CreateTestContext(nil)
			assert.False(t, AvoidChannelForCurrentConversation(noKeyCtx, primary))

			bigIDCtx := newTworkSessionAffinityContext("/v1/responses", modelName, session+"-big")
			_, _ = GetPreferredChannelByAffinity(bigIDCtx, modelName, "default")
			assert.False(t, AvoidChannelForCurrentConversation(bigIDCtx, affinityDeadlineFactor))
			_, found := GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", modelName, session+"-big"), modelName, "default")
			assert.False(t, found)

			circuitCtx := newTworkSessionAffinityContext("/v1/responses", modelName, session+"-circuit")
			_, _ = GetPreferredChannelByAffinity(circuitCtx, modelName, "default")
			recordSoftCooldownCacheAccessForLog(circuitCtx, true)
			if hook != nil {
				hook.take()
			}
			assert.False(t, AvoidChannelForCurrentConversation(circuitCtx, primary))
			if hook != nil {
				assert.Empty(t, hook.take(), "缓存已熔断时不得再写避让标记到 Redis")
			}

			// 2. 写入避让标记 -> 未过期读到时返回 0,false，记录 snapshot(RawValue=原值,ChannelID=0,Deadline=零) 与被避让渠道 ID。
			writer := newTworkSessionAffinityContext("/v1/responses", modelName, session)
			_, _ = GetPreferredChannelByAffinity(writer, modelName, "default")
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(writer) })
			assert.True(t, AvoidChannelForCurrentConversation(writer, primary))

			reader := newTworkSessionAffinityContext("/v1/responses", modelName, session)
			id, found := GetPreferredChannelByAffinity(reader, modelName, "default")
			assert.False(t, found)
			assert.Zero(t, id)
			assert.Equal(t, primary, getAffinityAvoidedChannelID(reader))
			snap, hasSnap := getAffinityBindingSnapshot(reader)
			require.True(t, hasSnap)
			assert.Zero(t, snap.ChannelID)
			assert.True(t, snap.Deadline.IsZero())
			decodedID, decodedDeadline, decodedAvoid := decodeAffinityValue(snap.RawValue)
			assert.Equal(t, primary, decodedID)
			assert.True(t, decodedAvoid)
			assert.Equal(t, now.Add(60*time.Second).Unix(), decodedDeadline.Unix())

			// 3. 并发写回主渠道时，基于避让快照的降级比较写入不得覆盖主渠道。
			RecordAffinityUncooledFallbackCandidate(reader, primary, modelName)
			fast := newTworkSessionAffinityContext("/v1/responses", modelName, session)
			_, _ = GetPreferredChannelByAffinity(fast, modelName, "default")
			RecordChannelAffinity(fast, primary) // 同对话并发请求已写回主渠道

			RecordChannelAffinity(reader, backup) // 慢请求拿旧避让快照做比较写入，不能盖回备用
			check := newTworkSessionAffinityContext("/v1/responses", modelName, session)
			id, found = GetPreferredChannelByAffinity(check, modelName, "default")
			require.True(t, found)
			assert.Equal(t, primary, id, "同对话并发写回主渠道后，避让比较写入不得覆盖主渠道")

			// 4. 无并发修改时，避让后备用成功通过比较写入成功转为 60s 降级绑定。
			soloSession := session + "-cas-ok"
			soloW := newTworkSessionAffinityContext("/v1/responses", modelName, soloSession)
			_, _ = GetPreferredChannelByAffinity(soloW, modelName, "default")
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(soloW) })
			AvoidChannelForCurrentConversation(soloW, primary)

			soloR := newTworkSessionAffinityContext("/v1/responses", modelName, soloSession)
			_, found = GetPreferredChannelByAffinity(soloR, modelName, "default")
			require.False(t, found)
			require.Equal(t, primary, getAffinityAvoidedChannelID(soloR))
			RecordAffinityUncooledFallbackCandidate(soloR, primary, modelName)
			RecordChannelAffinity(soloR, backup)

			afterBackup := newTworkSessionAffinityContext("/v1/responses", modelName, soloSession)
			id, found = GetPreferredChannelByAffinity(afterBackup, modelName, "default")
			require.True(t, found)
			assert.Equal(t, backup, id)
			assert.Zero(t, getAffinityAvoidedChannelID(afterBackup))

			// 5. 过期后当没有绑定，不再记录被避让渠道 ID。
			expSession := session + "-exp"
			expW := newTworkSessionAffinityContext("/v1/responses", modelName, expSession)
			_, _ = GetPreferredChannelByAffinity(expW, modelName, "default")
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(expW) })
			AvoidChannelForCurrentConversation(expW, primary)

			now = now.Add(61 * time.Second)
			expR := newTworkSessionAffinityContext("/v1/responses", modelName, expSession)
			id, found = GetPreferredChannelByAffinity(expR, modelName, "default")
			assert.False(t, found)
			assert.Zero(t, id)
			assert.Zero(t, getAffinityAvoidedChannelID(expR), "过期的避让标记应当作无绑定")
		})
	}
}

// 同对话并发：请求 A 先在主渠道开始；请求 B 断流写避让标记；A 晚成功分别发生在
// ① 续发之前 ② 备用正在执行 ③ 备用已成功 三种时序，避让标记与降级绑定都不得被 A 盖回主渠道，且备用降级绑定可正常写入。
// 内存与 miniredis 两种缓存各跑一遍。
func TestLatePrimarySuccessDoesNotOverwriteAvoidOrFallbackBinding(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		backend        string
		backupPriority int64
	}{{"memory", 90}, {"redis", 90}, {"memory", 100}, {"redis", 100}} {
		backend := tc.backend
		t.Run(fmt.Sprintf("%s_backup_priority_%d", backend, tc.backupPriority), func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			now := time.Date(2026, 12, 23, 10, 45, 0, 0, time.UTC)
			restoreClock := SetCooldownClockForTest(func() time.Time { return now })
			t.Cleanup(restoreClock)
			if backend == "redis" {
				useMiniRedisForAffinity(t)
			}

			const primary, backup = 93091, 93092
			modelName := uniqueFallbackModel("late-primary-" + backend)
			withAffinityPriorities(t, map[int]int64{primary: 100, backup: tc.backupPriority})

			seedPrimary := func(session string) {
				s := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, _ = GetPreferredChannelByAffinity(s, modelName, "default")
				RecordChannelAffinity(s, primary)
				t.Cleanup(func() { ClearCurrentChannelAffinityCache(s) })
			}

			t.Run("①_A晚成功发生在续发之前", func(t *testing.T) {
				session := fmt.Sprintf("s-before-retry-%s-%d", backend, time.Now().UnixNano())
				seedPrimary(session)

				reqA := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				idA, foundA := GetPreferredChannelByAffinity(reqA, modelName, "default")
				require.True(t, foundA)
				require.Equal(t, primary, idA)

				reqB := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, _ = GetPreferredChannelByAffinity(reqB, modelName, "default")
				require.True(t, AvoidChannelForCurrentConversation(reqB, primary))

				// A 随后在主渠道成功：比较写入发现值已变为避让标记，不得盖回主渠道。
				RecordChannelAffinity(reqA, primary)

				reqNext := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				id, found := GetPreferredChannelByAffinity(reqNext, modelName, "default")
				assert.False(t, found, "避让标记不能被 A 的晚成功盖回主渠道")
				assert.Zero(t, id)
				assert.Equal(t, primary, getAffinityAvoidedChannelID(reqNext))
			})

			t.Run("②_A晚成功发生在备用正在执行期间", func(t *testing.T) {
				session := fmt.Sprintf("s-during-backup-%s-%d", backend, time.Now().UnixNano())
				seedPrimary(session)

				reqA := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				idA, foundA := GetPreferredChannelByAffinity(reqA, modelName, "default")
				require.True(t, foundA)
				require.Equal(t, primary, idA)

				reqB := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, _ = GetPreferredChannelByAffinity(reqB, modelName, "default")
				require.True(t, AvoidChannelForCurrentConversation(reqB, primary))

				// 续发请求 C 读到避让标记并切到备用执行中。
				reqC := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, foundC := GetPreferredChannelByAffinity(reqC, modelName, "default")
				require.False(t, foundC)
				require.Equal(t, primary, getAffinityAvoidedChannelID(reqC))
				RecordAffinityUncooledFallbackCandidate(reqC, primary, modelName)

				// 备用执行期间 A 晚成功：不得盖掉避让标记。
				RecordChannelAffinity(reqA, primary)

				// 随后 C 在备用成功：应能顺利把避让标记写成 60s 降级绑定。
				RecordChannelAffinity(reqC, backup)

				check := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				id, found := GetPreferredChannelByAffinity(check, modelName, "default")
				require.True(t, found)
				assert.Equal(t, backup, id, "备用成功后应写入降级绑定，不能被并发 A 破坏")
				snap, ok := getAffinityBindingSnapshot(check)
				require.True(t, ok)
				assert.Equal(t, tc.backupPriority == 100, snap.Deadline.IsZero(), "备用优先级较低时为限时降级绑定，同级时为普通绑定")
			})

			t.Run("④_A是没有绑定的首个请求且在备用成功后才成功", func(t *testing.T) {
				session := fmt.Sprintf("s-first-%s-%d", backend, time.Now().UnixNano())
				reqA := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				reqB := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, _ = GetPreferredChannelByAffinity(reqA, modelName, "default")
				_, _ = GetPreferredChannelByAffinity(reqB, modelName, "default")
				t.Cleanup(func() { ClearCurrentChannelAffinityCache(reqA) })
				require.True(t, AvoidChannelForCurrentConversation(reqB, primary))
				reqC := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, _ = GetPreferredChannelByAffinity(reqC, modelName, "default")
				RecordAffinityUncooledFallbackCandidate(reqC, primary, modelName)
				RecordChannelAffinity(reqC, backup)
				RecordChannelAffinity(reqA, primary)
				id, found := GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", modelName, session), modelName, "default")
				require.True(t, found)
				assert.Equal(t, backup, id)
			})

			t.Run("③_A晚成功发生在备用已成功之后", func(t *testing.T) {
				session := fmt.Sprintf("s-after-backup-%s-%d", backend, time.Now().UnixNano())
				seedPrimary(session)

				reqA := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				idA, foundA := GetPreferredChannelByAffinity(reqA, modelName, "default")
				require.True(t, foundA)
				require.Equal(t, primary, idA)

				reqB := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, _ = GetPreferredChannelByAffinity(reqB, modelName, "default")
				require.True(t, AvoidChannelForCurrentConversation(reqB, primary))

				reqC := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				_, foundC := GetPreferredChannelByAffinity(reqC, modelName, "default")
				require.False(t, foundC)
				require.Equal(t, primary, getAffinityAvoidedChannelID(reqC))
				RecordAffinityUncooledFallbackCandidate(reqC, primary, modelName)
				RecordChannelAffinity(reqC, backup)

				// 备用已写降级绑定后，A 才晚成功：不得把降级绑定盖回主渠道。
				RecordChannelAffinity(reqA, primary)

				check := newTworkSessionAffinityContext("/v1/responses", modelName, session)
				id, found := GetPreferredChannelByAffinity(check, modelName, "default")
				require.True(t, found)
				assert.Equal(t, backup, id, "降级绑定不能被 A 的晚成功盖回主渠道")
			})
		})
	}
}

// 普通绑定写入全路径验证（内存与 miniredis 两种缓存）：
// 重试删绑、无快照新对话、同对话并发正常成功续期 TTL、避让放开后原渠道成功、过期降级/避让键仍在缓存时恢复写回主渠道，
// 以及大渠道 ID / 软冷却关闭时保持无条件写。
func TestNormalAffinityBindingKeepsUnseenTemporaryAllPaths(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, backend := range []string{"memory", "redis"} {
		t.Run(backend, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			now := time.Date(2026, 12, 23, 10, 50, 0, 0, time.UTC)
			restoreClock := SetCooldownClockForTest(func() time.Time { return now })
			t.Cleanup(restoreClock)

			var mr *miniredis.Miniredis
			if backend == "redis" {
				mr = miniredis.RunT(t)
				client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
				originalRDB, originalEnabled := common.RDB, common.RedisEnabled
				common.RDB, common.RedisEnabled = client, true
				ResetSoftCooldownAndAffinityCachesForTest()
				t.Cleanup(func() {
					common.RDB, common.RedisEnabled = originalRDB, originalEnabled
					ResetSoftCooldownAndAffinityCachesForTest()
					_ = client.Close()
				})
			}

			const primary, backup = 93101, 93102
			modelName := uniqueFallbackModel("cas-paths-" + backend)
			withAffinityPriorities(t, map[int]int64{primary: 100, backup: 100})

			// 1. 无快照新对话 -> 正常写入主渠道。
			sNew := fmt.Sprintf("s-new-%s-%d", backend, time.Now().UnixNano())
			cNew := newTworkSessionAffinityContext("/v1/responses", modelName, sNew)
			_, found := GetPreferredChannelByAffinity(cNew, modelName, "default")
			require.False(t, found)
			RecordChannelAffinity(cNew, primary)
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(cNew) })
			id, found := GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", modelName, sNew), modelName, "default")
			require.True(t, found)
			assert.Equal(t, primary, id)

			// 2. 重试中删除过绑定 -> 期望无绑定，成功写入备用渠道。
			cRetry := newTworkSessionAffinityContext("/v1/responses", modelName, sNew)
			id, found = GetPreferredChannelByAffinity(cRetry, modelName, "default")
			require.True(t, found)
			require.Equal(t, primary, id)
			require.True(t, DeleteCurrentChannelAffinityBinding(cRetry))
			RecordChannelAffinity(cRetry, backup)
			id, found = GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", modelName, sNew), modelName, "default")
			require.True(t, found)
			assert.Equal(t, backup, id, "重试删绑后应能写入新渠道绑定")

			// 2b. B 因上游拒绝这段对话删绑换备用，A 晚成功先写回主渠道 -> B 备用成功仍以自己为准，不留在拒绝它的渠道。
			reqA := newTworkSessionAffinityContext("/v1/responses", modelName, sNew)
			reqB := newTworkSessionAffinityContext("/v1/responses", modelName, sNew)
			_, _ = GetPreferredChannelByAffinity(reqA, modelName, "default")
			_, _ = GetPreferredChannelByAffinity(reqB, modelName, "default")
			require.True(t, DeleteCurrentChannelAffinityBinding(reqB))
			RecordChannelAffinity(reqA, primary)
			RecordChannelAffinity(reqB, backup)
			id, found = GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", modelName, sNew), modelName, "default")
			require.True(t, found)
			assert.Equal(t, backup, id)

			// 3. 同一对话并发正常成功（值相同）-> 照常续期 TTL。
			sConc := fmt.Sprintf("s-conc-%s-%d", backend, time.Now().UnixNano())
			cSeed := newTworkSessionAffinityContext("/v1/responses", modelName, sConc)
			_, _ = GetPreferredChannelByAffinity(cSeed, modelName, "default")
			RecordChannelAffinity(cSeed, primary)
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(cSeed) })

			c1 := newTworkSessionAffinityContext("/v1/responses", modelName, sConc)
			c2 := newTworkSessionAffinityContext("/v1/responses", modelName, sConc)
			id1, ok1 := GetPreferredChannelByAffinity(c1, modelName, "default")
			id2, ok2 := GetPreferredChannelByAffinity(c2, modelName, "default")
			require.True(t, ok1 && ok2 && id1 == primary && id2 == primary)
			RecordChannelAffinity(c1, primary)
			if mr != nil {
				fullKey := getChannelAffinityCache().FullKey(getChannelAffinityMetaKeyForTest(cSeed))
				mr.SetTTL(fullKey, 5*time.Second)
				RecordChannelAffinity(c2, primary)
				assert.Greater(t, mr.TTL(fullKey), 100*time.Second, "并发正常成功且值相同时应照常续期 TTL")
			} else {
				RecordChannelAffinity(c2, primary)
			}
			id, found = GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", modelName, sConc), modelName, "default")
			require.True(t, found)
			assert.Equal(t, primary, id)

			// 3b. 长回复期间普通绑定到期 -> 成功后仍能重新绑上，不丢粘性。
			cLong := newTworkSessionAffinityContext("/v1/responses", modelName, sConc)
			_, found = GetPreferredChannelByAffinity(cLong, modelName, "default")
			require.True(t, found)
			_, err := getChannelAffinityCache().DeleteMany([]string{getChannelAffinityMetaKeyForTest(cLong)})
			require.NoError(t, err)
			RecordChannelAffinity(cLong, primary)
			id, found = GetPreferredChannelByAffinity(newTworkSessionAffinityContext("/v1/responses", modelName, sConc), modelName, "default")
			require.True(t, found, "普通绑定在回复期间到期，成功后应重新绑上")
			assert.Equal(t, primary, id)

			// 4. 避让放开后原渠道成功 -> 把避让标记换成原渠道绑定。
			sRelease := fmt.Sprintf("s-rel-%s-%d", backend, time.Now().UnixNano())
			cRelW := newTworkSessionAffinityContext("/v1/responses", modelName, sRelease)
			_, _ = GetPreferredChannelByAffinity(cRelW, modelName, "default")
			require.True(t, AvoidChannelForCurrentConversation(cRelW, primary))
			t.Cleanup(func() { ClearCurrentChannelAffinityCache(cRelW) })

			cRel := newTworkSessionAffinityContext("/v1/responses", modelName, sRelease)
			_, found = GetPreferredChannelByAffinity(cRel, modelName, "default")
			require.False(t, found)
			require.Equal(t, primary, getAffinityAvoidedChannelID(cRel))
			RecordChannelAffinity(cRel, primary)

			cRelAfter := newTworkSessionAffinityContext("/v1/responses", modelName, sRelease)
			id, found = GetPreferredChannelByAffinity(cRelAfter, modelName, "default")
			require.True(t, found)
			assert.Equal(t, primary, id, "避让放开后原渠道成功应能把避让标记换成原渠道绑定")
			assert.Zero(t, getAffinityAvoidedChannelID(cRelAfter))

			// 5. 恢复试探成功写回主渠道：已过期的降级绑定与避让标记仍留在缓存里时，读取会记录原始快照，
			//    不误判为降级续绑，且比较写入能把过期值替换为主渠道绑定。
			for _, expiredKind := range []string{"expired_fallback", "expired_avoid"} {
				sExp := fmt.Sprintf("s-%s-%s-%d", expiredKind, backend, time.Now().UnixNano())
				cExpSeed := newTworkSessionAffinityContext("/v1/responses", modelName, sExp)
				_, _ = GetPreferredChannelByAffinity(cExpSeed, modelName, "default")
				expKey := getChannelAffinityMetaKeyForTest(cExpSeed)
				expiredDeadline := now.Add(-1 * time.Second)
				rawExpired := encodeAffinityValue(backup, expiredDeadline)
				if expiredKind == "expired_avoid" {
					var valid bool
					rawExpired, valid = encodeAffinityAvoidValue(primary, expiredDeadline)
					require.True(t, valid)
				}
				_, err := writeAffinityBinding(expKey, affinityBindingWrite{Value: rawExpired, TTL: time.Hour})
				require.NoError(t, err)
				t.Cleanup(func() { ClearCurrentChannelAffinityCache(cExpSeed) })

				cProbe := newTworkSessionAffinityContext("/v1/responses", modelName, sExp)
				id, found = GetPreferredChannelByAffinity(cProbe, modelName, "default")
				assert.False(t, found, "过期标记应返回无绑定")
				assert.Zero(t, id)
				assert.Zero(t, getAffinityAvoidedChannelID(cProbe))

				// 确认不会把过期快照误判成降级续绑：对 backup 或 primary 都应生成普通绑定而非降级绑定。
				wCheck, okWrite := affinityBindingValue(cProbe, expKey, backup, time.Hour)
				require.True(t, okWrite)
				assert.Equal(t, backup, wCheck.Value, "过期快照 ChannelID=0/Deadline=zero 不得误触发降级续绑")
				assert.True(t, wCheck.KeepUnseenTemporary && !wCheck.ExpectAbsent && wCheck.Expect == rawExpired)

				RecordChannelAffinity(cProbe, primary)
				cAfter := newTworkSessionAffinityContext("/v1/responses", modelName, sExp)
				id, found = GetPreferredChannelByAffinity(cAfter, modelName, "default")
				require.True(t, found, "%s 键仍在缓存时恢复试探成功必须写回主渠道", expiredKind)
				assert.Equal(t, primary, id)
			}

			// 6. 大渠道 ID 与软冷却关闭时保持无条件写。
			cBig := newTworkSessionAffinityContext("/v1/responses", modelName, "big")
			wBig, okBig := affinityBindingValue(cBig, "k", affinityDeadlineFactor, time.Hour)
			require.True(t, okBig)
			assert.False(t, wBig.Conditional || wBig.KeepUnseenTemporary, "渠道 ID >= affinityDeadlineFactor 保持无条件写")

			setupChannelSoftCooldownTest(t, false, 60)
			wOff, okOff := affinityBindingValue(cBig, "k", primary, time.Hour)
			require.True(t, okOff)
			assert.False(t, wOff.Conditional || wOff.KeepUnseenTemporary, "软冷却关闭时保持无条件写")
		})
	}
}

// useMiniRedisForAffinity 让亲和与冷却缓存改走一个内存 Redis（缓存在首次使用时绑定客户端，所以要重建）。
func useMiniRedisForAffinity(t *testing.T) {
	t.Helper()
	server, err := miniredis.Run()
	require.NoError(t, err)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	originalRDB, originalEnabled := common.RDB, common.RedisEnabled
	reset := func() {
		channelAffinityCache = nil
		channelAffinityCacheOnce = sync.Once{}
		channelSoftCooldownCache = nil
		channelSoftCooldownCacheOnce = sync.Once{}
	}
	common.RDB, common.RedisEnabled = client, true
	reset()
	t.Cleanup(func() {
		common.RDB, common.RedisEnabled = originalRDB, originalEnabled
		reset()
		_ = client.Close()
		server.Close()
	})
}
