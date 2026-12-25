package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newStreamBreakTestCtx(cacheKey string) *gin.Context {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	if cacheKey != "" {
		setChannelAffinityContext(c, channelAffinityMeta{CacheKey: cacheKey, TTLSeconds: 3600})
	}
	return c
}

func useMiniRedisForStreamBreakTest(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	origRDB, origEnabled := common.RDB, common.RedisEnabled
	common.RDB, common.RedisEnabled = rdb, true
	ResetSoftCooldownAndAffinityCachesForTest()
	t.Cleanup(func() {
		common.RDB, common.RedisEnabled = origRDB, origEnabled
		ResetSoftCooldownAndAffinityCachesForTest()
		_ = rdb.Close()
	})
	return mr, rdb
}

func TestObserveConversationStreamBreakRedisAndMemory(t *testing.T) {
	for _, useRedis := range []bool{true, false} {
		name := "memory"
		if useRedis {
			name = "redis"
		}
		t.Run(name, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			var mr *miniredis.Miniredis
			if useRedis {
				mr, _ = useMiniRedisForStreamBreakTest(t)
			} else {
				origRDB, origEnabled := common.RDB, common.RedisEnabled
				common.RDB, common.RedisEnabled = nil, false
				ResetSoftCooldownAndAffinityCachesForTest()
				t.Cleanup(func() {
					common.RDB, common.RedisEnabled = origRDB, origEnabled
					ResetSoftCooldownAndAffinityCachesForTest()
				})
			}

			var clockMu sync.Mutex
			now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
			restoreClock := SetCooldownClockForTest(func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			})
			t.Cleanup(restoreClock)
			advance := func(d time.Duration) {
				clockMu.Lock()
				now = now.Add(d)
				clockMu.Unlock()
			}
			currentNow := func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			}

			convKey := "rule:model:conv-1"
			otherConvKey := "rule:model:conv-2"
			const ch1, ch2 = 301, 302

			// 1. 首断返回 repeat=false；不同对话、不同渠道彼此隔离。
			c1 := newStreamBreakTestCtx(convKey)
			repeat, since := ObserveConversationStreamBreak(c1, ch1, currentNow().Add(-500*time.Millisecond))
			assert.False(t, repeat)
			assert.Zero(t, since)
			tFirst := currentNow()

			repeatOtherConv, _ := ObserveConversationStreamBreak(newStreamBreakTestCtx(otherConvKey), ch1, currentNow().Add(-100*time.Millisecond))
			assert.False(t, repeatOtherConv, "别的对话首断不受影响")
			repeatOtherCh, _ := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), ch2, currentNow().Add(-100*time.Millisecond))
			assert.False(t, repeatOtherCh, "同对话不同渠道首断不受影响")

			var fullKey string
			var ttlBefore time.Duration
			if mr != nil {
				fullKey = getChannelStreamBreakCache().FullKey(fmt.Sprintf("%s:%d", convKey, ch1))
				val, err := mr.Get(fullKey)
				require.NoError(t, err)
				assert.True(t, strings.HasPrefix(val, fmt.Sprintf("%d:", tFirst.UnixMilli())), val)
				mr.FastForward(2 * time.Second)
				ttlBefore = mr.TTL(fullKey)
			}

			// 2. 并行请求（attemptStart < last 与 attemptStart == last）不改记录、不续 TTL，仍算首断。
			advance(5 * time.Second)
			repeatParBefore, sinceParBefore := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), ch1, tFirst.Add(-1*time.Millisecond))
			assert.False(t, repeatParBefore)
			assert.Zero(t, sinceParBefore)

			repeatParEq, sinceParEq := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), ch1, tFirst)
			assert.False(t, repeatParEq)
			assert.Zero(t, sinceParEq)

			if mr != nil {
				val, err := mr.Get(fullKey)
				require.NoError(t, err)
				assert.True(t, strings.HasPrefix(val, fmt.Sprintf("%d:", tFirst.UnixMilli())), "并行断流不得改写记录时刻")
				assert.Equal(t, ttlBefore, mr.TTL(fullKey), "并行断流不得续期 TTL")
			}

			// 3. 10 分钟内、attemptStart 严格大于上次断流时刻 -> 返回 repeat=true 与间隔，并更新记录时刻。
			advance(115 * time.Second) // 共经过 120s
			repeat2, since2 := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), ch1, tFirst.Add(1*time.Millisecond))
			assert.True(t, repeat2)
			assert.Equal(t, 120*time.Second, since2)
			tSecond := currentNow()

			if mr != nil {
				val, err := mr.Get(fullKey)
				require.NoError(t, err)
				assert.True(t, strings.HasPrefix(val, fmt.Sprintf("%d:", tSecond.UnixMilli())), val)
			}

			// 4. 差 1 秒满 10 分钟 -> 仍算窗口内又断。
			advance(599 * time.Second)
			repeatBoundary, sinceBoundary := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), ch1, tSecond.Add(time.Second))
			assert.True(t, repeatBoundary)
			assert.Equal(t, 599*time.Second, sinceBoundary)
			tThird := currentNow()

			// 5. 满 10 分钟（与 Redis 过期时刻一致）-> 重新按首断处理并写入新时刻。
			advance(600 * time.Second)
			repeatExpired, sinceExpired := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), ch1, tThird.Add(time.Second))
			assert.False(t, repeatExpired)
			assert.Zero(t, sinceExpired)
			tFourth := currentNow()

			// 6. Redis 中存在坏值（解析不了）时按首断覆写。
			if mr != nil {
				require.NoError(t, mr.Set(fullKey, "corrupted-value"))
				advance(time.Second)
				repeatCorrupt, sinceCorrupt := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), ch1, tFourth.Add(500*time.Millisecond))
				assert.False(t, repeatCorrupt)
				assert.Zero(t, sinceCorrupt)
				val, err := mr.Get(fullKey)
				require.NoError(t, err)
				assert.True(t, strings.HasPrefix(val, fmt.Sprintf("%d:", currentNow().UnixMilli())), val)
			}

			// 7. 即使请求 context 已取消，也使用独立 context 正常读写。
			canceledCtx := newStreamBreakTestCtx("rule:model:conv-canceled")
			reqCtx, cancel := context.WithCancel(canceledCtx.Request.Context())
			canceledCtx.Request = canceledCtx.Request.WithContext(reqCtx)
			cancel()
			repeatCanceled, _ := ObserveConversationStreamBreak(canceledCtx, ch1, currentNow())
			assert.False(t, repeatCanceled, "独立 context 不受已取消请求 context 影响")

			// 8. 无亲和键、非法渠道、熔断状态退回 repeat=true。
			rNoKey, sNoKey := ObserveConversationStreamBreak(newStreamBreakTestCtx(""), ch1, currentNow())
			assert.True(t, rNoKey)
			assert.Zero(t, sNoKey)

			rBadCh, sBadCh := ObserveConversationStreamBreak(newStreamBreakTestCtx(convKey), 0, currentNow())
			assert.True(t, rBadCh)
			assert.Zero(t, sBadCh)

			circuitCtx := newStreamBreakTestCtx("rule:model:conv-circuit")
			recordSoftCooldownCacheAccessForLog(circuitCtx, true)
			rCircuit, sCircuit := ObserveConversationStreamBreak(circuitCtx, ch1, currentNow())
			assert.True(t, rCircuit)
			assert.Zero(t, sCircuit)
		})
	}
}

type failStreamBreakEvalHook struct {
	failed atomic.Int32
}

func (h *failStreamBreakEvalHook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	if strings.EqualFold(cmd.Name(), "eval") {
		for _, arg := range cmd.Args() {
			if s, ok := arg.(string); ok && strings.Contains(s, channelStreamBreakCacheNamespace) {
				h.failed.Add(1)
				return ctx, errors.New("injected stream break eval failure")
			}
		}
	}
	return ctx, nil
}
func (h *failStreamBreakEvalHook) AfterProcess(context.Context, redis.Cmder) error { return nil }
func (h *failStreamBreakEvalHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (h *failStreamBreakEvalHook) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	return nil
}

func TestObserveConversationStreamBreakRedisErrorFallsBackWithoutTrippingCircuit(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 60)
	_, rdb := useMiniRedisForStreamBreakTest(t)
	hook := &failStreamBreakEvalHook{}
	rdb.AddHook(hook)

	var errBuf bytes.Buffer
	common.LogWriterMu.Lock()
	origErrWriter := gin.DefaultErrorWriter
	gin.DefaultErrorWriter = &errBuf
	common.LogWriterMu.Unlock()
	t.Cleanup(func() {
		common.LogWriterMu.Lock()
		gin.DefaultErrorWriter = origErrWriter
		common.LogWriterMu.Unlock()
	})

	beforeMetric := readCounterValue(t, channelSoftCooldownCacheErrors.WithLabelValues("stream_break"))
	ctx := newStreamBreakTestCtx("rule:model:conv-redis-err")

	repeat, since := ObserveConversationStreamBreak(ctx, 301, CooldownNow())
	assert.True(t, repeat, "缓存出错应退回 repeat=true")
	assert.Zero(t, since)
	assert.Equal(t, int32(1), hook.failed.Load())
	assert.Equal(t, beforeMetric+1, readCounterValue(t, channelSoftCooldownCacheErrors.WithLabelValues("stream_break")))
	assert.Contains(t, errBuf.String(), "channel stream break observation failed")
	assert.False(t, softCooldownCacheCircuitOpen(ctx), "stream_break 缓存出错不得设置熔断标记")

	// 熔断未打开：后面的避让写入照常成功。
	assert.True(t, AvoidChannelForCurrentConversation(ctx, 301))
}

func TestObserveConversationStreamBreakMultiInstanceSharedRedis(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 60)
	mr := miniredis.RunT(t)

	now := time.Date(2026, 12, 25, 11, 0, 0, 0, time.UTC)
	restoreClock := SetCooldownClockForTest(func() time.Time { return now })
	t.Cleanup(restoreClock)

	rdb1 := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	rdb2 := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	origRDB, origEnabled := common.RDB, common.RedisEnabled
	t.Cleanup(func() {
		common.RDB, common.RedisEnabled = origRDB, origEnabled
		ResetSoftCooldownAndAffinityCachesForTest()
		_ = rdb1.Close()
		_ = rdb2.Close()
	})

	// 实例 1 发生首断。
	common.RDB, common.RedisEnabled = rdb1, true
	ResetSoftCooldownAndAffinityCachesForTest()
	repeat1, since1 := ObserveConversationStreamBreak(newStreamBreakTestCtx("rule:model:conv-multi"), 301, now)
	assert.False(t, repeat1)
	assert.Zero(t, since1)

	// 切换到实例 2（独立的 Redis 客户端与缓存对象），应看到实例 1 的首断。
	common.RDB, common.RedisEnabled = rdb2, true
	ResetSoftCooldownAndAffinityCachesForTest()
	now = now.Add(45 * time.Second)
	repeat2, since2 := ObserveConversationStreamBreak(newStreamBreakTestCtx("rule:model:conv-multi"), 301, now.Add(-1*time.Second))
	assert.True(t, repeat2, "多实例共享 Redis 时第二个进程应看到第一次断流")
	assert.Equal(t, 45*time.Second, since2)
}

func TestObserveConversationStreamBreakConcurrentRace(t *testing.T) {
	for _, useRedis := range []bool{true, false} {
		name := "memory"
		if useRedis {
			name = "redis"
		}
		t.Run(name, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			if useRedis {
				_, _ = useMiniRedisForStreamBreakTest(t)
			} else {
				origRDB, origEnabled := common.RDB, common.RedisEnabled
				common.RDB, common.RedisEnabled = nil, false
				ResetSoftCooldownAndAffinityCachesForTest()
				t.Cleanup(func() {
					common.RDB, common.RedisEnabled = origRDB, origEnabled
					ResetSoftCooldownAndAffinityCachesForTest()
				})
			}

			var clockMu sync.Mutex
			now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
			restoreClock := SetCooldownClockForTest(func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			})
			t.Cleanup(restoreClock)

			const workers = 16
			startGate := make(chan struct{})
			var wg sync.WaitGroup
			var repeatCount atomic.Int32
			attemptStart := now

			// 16 个并行请求同时断流（均在同一时刻开始）：只有一个首次写入，全部返回 repeat=false，无数据竞争。
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startGate
					rep, _ := ObserveConversationStreamBreak(newStreamBreakTestCtx("rule:model:conv-race"), 301, attemptStart)
					if rep {
						repeatCount.Add(1)
					}
				}()
			}
			close(startGate)
			wg.Wait()
			assert.Zero(t, repeatCount.Load(), "同时开始的并发断流必须全部视为同一次首断")

			// 推进时间后再发起一批并发重试（attemptStart > 首断时刻）：每个都晚于首断，至少首个写入，无竞争。
			clockMu.Lock()
			now = now.Add(5 * time.Second)
			retryStart := now.Add(-1 * time.Second)
			clockMu.Unlock()

			startGate2 := make(chan struct{})
			var repeatAfter atomic.Int32
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startGate2
					rep, _ := ObserveConversationStreamBreak(newStreamBreakTestCtx("rule:model:conv-race"), 301, retryStart)
					if rep {
						repeatAfter.Add(1)
					}
				}()
			}
			close(startGate2)
			wg.Wait()
			assert.Equal(t, int32(1), repeatAfter.Load(), "同一批并发重试只有第一个判为又断，其余在它断流前就已开始，算同一次")
		})
	}
}

func TestAppendChannelSoftCooldownAdminInfoStreamBreakFields(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 60)

	t.Run("stay_omits_since_last", func(t *testing.T) {
		ctx := newStreamBreakTestCtx("rule:model:log-stay")
		RecordSoftCooldownObservedForLog(ctx, "transient")
		RecordStreamBreakActionForLog(ctx, "stay", 0)
		adminInfo := map[string]interface{}{}
		AppendChannelSoftCooldownAdminInfo(ctx, adminInfo)
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, "stay", sc["stream_break_action"])
		assert.NotContains(t, sc, "stream_break_since_last_seconds")
	})

	t.Run("switch_with_known_interval", func(t *testing.T) {
		ctx := newStreamBreakTestCtx("rule:model:log-switch")
		RecordSoftCooldownObservedForLog(ctx, "transient")
		RecordAffinityClearedForLog(ctx)
		RecordStreamBreakActionForLog(ctx, "switch", 95*time.Second+700*time.Millisecond)
		adminInfo := map[string]interface{}{}
		AppendChannelSoftCooldownAdminInfo(ctx, adminInfo)
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, "switch", sc["stream_break_action"])
		assert.Equal(t, 95, sc["stream_break_since_last_seconds"])
	})

	t.Run("switch_with_unknown_interval_omits_seconds", func(t *testing.T) {
		ctx := newStreamBreakTestCtx("rule:model:log-switch-fallback")
		RecordSoftCooldownObservedForLog(ctx, "transient")
		RecordAffinityClearedForLog(ctx)
		RecordStreamBreakActionForLog(ctx, "switch", 0)
		adminInfo := map[string]interface{}{}
		AppendChannelSoftCooldownAdminInfo(ctx, adminInfo)
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, "switch", sc["stream_break_action"])
		assert.NotContains(t, sc, "stream_break_since_last_seconds")
	})

	t.Run("non_stream_break_omits_both_fields", func(t *testing.T) {
		ctx := newStreamBreakTestCtx("rule:model:log-normal")
		RecordSoftCooldownObservedForLog(ctx, "congestion")
		RecordAffinityClearedForLog(ctx)
		adminInfo := map[string]interface{}{}
		AppendChannelSoftCooldownAdminInfo(ctx, adminInfo)
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.NotContains(t, sc, "stream_break_action")
		assert.NotContains(t, sc, "stream_break_since_last_seconds")
	})
}

// 回包丢失时 go-redis 会用同样的参数重发脚本：又断必须仍是又断，首断仍是首断。
func TestObserveConversationStreamBreakScriptReplayKeepsResult(t *testing.T) {
	mr, rdb := useMiniRedisForStreamBreakTest(t)
	const key = "stream-break-replay"
	eval := func(op string, now, attempt int64) int64 {
		res, err := rdb.Eval(context.Background(), observeConversationStreamBreakScript, []string{key}, now, attempt, 600_000, op).Int64()
		require.NoError(t, err)
		return res
	}
	const first = int64(1_798_185_623_000)
	assert.Equal(t, int64(-1), eval("a", first, first-1000))
	assert.Equal(t, int64(-1), eval("a", first, first-1000), "首断重发")
	assert.Equal(t, int64(30_000), eval("b", first+30_000, first+1000))
	assert.Equal(t, int64(30_000), eval("b", first+30_000, first+1000), "又断重发")
	assert.Equal(t, int64(-1), eval("c", first+31_000, first+2000), "又断之前就在跑的另一条请求算同一次")

	// Redis 里的记录 10 分钟后过期。
	mr.FastForward(599 * time.Second)
	assert.True(t, mr.Exists(key))
	mr.FastForward(time.Second)
	assert.False(t, mr.Exists(key))
}
