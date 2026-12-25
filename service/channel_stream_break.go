package service

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/cachex"
	"github.com/gin-gonic/gin"
	"github.com/samber/hot"
)

const (
	// StreamBreakRepeatWindow 同一对话在同一渠道上再次断流的判定窗口（不做成配置）。
	StreamBreakRepeatWindow = 10 * time.Minute

	channelStreamBreakCacheNamespace = "new-api:channel_stream_break:v1"
	channelStreamBreakCacheCapacity  = 50_000
)

var (
	channelStreamBreakCacheOnce sync.Once
	channelStreamBreakCache     *cachex.HybridCache[int64]
	channelStreamBreakMu        sync.Mutex
)

type int64Codec struct{}

func (int64Codec) Encode(v int64) (string, error) {
	return strconv.FormatInt(v, 10), nil
}

func (int64Codec) Decode(s string) (int64, error) {
	return strconv.ParseInt(strings.TrimSpace(s), 10, 64)
}

func getChannelStreamBreakCache() *cachex.HybridCache[int64] {
	channelStreamBreakCacheOnce.Do(func() {
		channelStreamBreakCache = cachex.NewHybridCache[int64](cachex.HybridCacheConfig[int64]{
			Namespace:  cachex.Namespace(channelStreamBreakCacheNamespace),
			Redis:      common.RDB,
			RedisCodec: int64Codec{},
			RedisEnabled: func() bool {
				return common.RedisEnabled && common.RDB != nil
			},
			Memory: func() *hot.HotCache[string, int64] {
				return hot.NewHotCache[string, int64](hot.LRU, channelStreamBreakCacheCapacity).
					WithTTL(StreamBreakRepeatWindow).
					WithJanitor().
					Build()
			},
		})
	})
	return channelStreamBreakCache
}

// 一步原子读写同对话×渠道的上次断流时刻（Unix 毫秒）：
// - 无记录、解析失败或距上次已超窗口：写 now，返回 {0, 0}（首断）；
// - attemptStart <= last（上次断流前已在并行跑的请求）：不改记录、不续 TTL，返回 {0, 0}（算同一次）；
// - 其余（窗口内且本次尝试严格晚于上次断流开始）：更新为 now，返回 {1, now-last}（又断）。
const observeConversationStreamBreakScript = `local current = redis.call('GET', KEYS[1])
local now_ms = tonumber(ARGV[1])
local attempt_ms = tonumber(ARGV[2])
local window_ms = tonumber(ARGV[3])
if current then
  local parsed = string.match(current, '^%-?%d+$')
  local last_ms = parsed and tonumber(parsed) or nil
  if last_ms and (now_ms - last_ms) <= window_ms then
    if attempt_ms <= last_ms then
      return {0, 0}
    end
    redis.call('SET', KEYS[1], ARGV[1], 'PX', window_ms)
    local diff_ms = now_ms - last_ms
    if diff_ms < 0 then diff_ms = 0 end
    return {1, diff_ms}
  end
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', window_ms)
return {0, 0}`

// ObserveConversationStreamBreak 记录并判断同一对话在同一渠道上已写出内容后的偶发断流是否为窗口内再次断流。
// 首断返回 repeat=false（保留原渠道粘性，避免单次抖动丢缓存）；窗口内再断返回 repeat=true 与距上次断流的间隔。
// 无亲和键、缓存已熔断或缓存出错时返回 repeat=true 退回现有避让逻辑；缓存出错时不设置熔断标记，让后续避让写入照常尝试。
func ObserveConversationStreamBreak(c *gin.Context, channelID int, attemptStart time.Time) (repeat bool, sinceLast time.Duration) {
	if c == nil || channelID <= 0 || softCooldownCacheCircuitOpen(c) {
		return true, 0
	}
	cacheKey, _, ok := getChannelAffinityContext(c)
	if !ok || cacheKey == "" {
		return true, 0
	}

	key := cacheKey + ":" + strconv.Itoa(channelID)
	now := CooldownNow()
	if attemptStart.IsZero() {
		attemptStart = now
	}
	nowMs := now.UnixMilli()
	attemptMs := attemptStart.UnixMilli()
	windowMs := StreamBreakRepeatWindow.Milliseconds()

	// 收尾或断流时请求 context 可能刚被取消，必须用独立超时 context，不能用请求 context。
	ctx, cancel := context.WithTimeout(context.Background(), affinityFallbackReadTimeout)
	defer cancel()

	cache := getChannelStreamBreakCache()
	if common.RedisEnabled && common.RDB != nil {
		res, err := common.RDB.Eval(ctx, observeConversationStreamBreakScript,
			[]string{cache.FullKey(key)}, nowMs, attemptMs, windowMs).Int64Slice()
		if err != nil || len(res) < 2 {
			if err == nil {
				err = fmt.Errorf("unexpected stream break script result len=%d", len(res))
			}
			common.SysError(fmt.Sprintf("channel stream break observation failed: key=%s, err=%v", key, err))
			channelSoftCooldownCacheErrors.WithLabelValues("stream_break").Inc()
			return true, 0
		}
		if res[0] == 1 {
			return true, time.Duration(res[1]) * time.Millisecond
		}
		return false, 0
	}

	channelStreamBreakMu.Lock()
	defer channelStreamBreakMu.Unlock()
	lastMs, found, err := cache.GetWithContext(ctx, key)
	if err != nil {
		common.SysError(fmt.Sprintf("channel stream break observation failed: key=%s, err=%v", key, err))
		channelSoftCooldownCacheErrors.WithLabelValues("stream_break").Inc()
		return true, 0
	}
	if found && nowMs-lastMs <= windowMs {
		if attemptMs <= lastMs {
			return false, 0
		}
		if err := cache.SetWithTTLContext(ctx, key, nowMs, StreamBreakRepeatWindow); err != nil {
			common.SysError(fmt.Sprintf("channel stream break observation failed: key=%s, err=%v", key, err))
			channelSoftCooldownCacheErrors.WithLabelValues("stream_break").Inc()
			return true, 0
		}
		diffMs := nowMs - lastMs
		if diffMs < 0 {
			diffMs = 0
		}
		return true, time.Duration(diffMs) * time.Millisecond
	}
	if err := cache.SetWithTTLContext(ctx, key, nowMs, StreamBreakRepeatWindow); err != nil {
		common.SysError(fmt.Sprintf("channel stream break observation failed: key=%s, err=%v", key, err))
		channelSoftCooldownCacheErrors.WithLabelValues("stream_break").Inc()
		return true, 0
	}
	return false, 0
}
