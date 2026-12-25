package service

import (
	"context"
	"fmt"
	"strconv"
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

// 只有没开 Redis 时才读写这份内存缓存；Redis 下只借它拼键，读写都在脚本里。
func getChannelStreamBreakCache() *cachex.HybridCache[int64] {
	channelStreamBreakCacheOnce.Do(func() {
		channelStreamBreakCache = cachex.NewHybridCache[int64](cachex.HybridCacheConfig[int64]{
			Namespace: cachex.Namespace(channelStreamBreakCacheNamespace),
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

// 一步读写同对话×渠道的断流记录，值为「上次断流毫秒:那次调用的唯一编号:判定结果」（结果 -1 首断，否则为距更早一次的毫秒数）：
//   - 同一次调用重发（回包丢失时 go-redis 会自动重发脚本）：原样返回上次的结果，不会把又断误判为首断；
//   - 无记录、解析失败或距上次已满窗口：写入，返回 -1（首断）；
//   - 请求在上次断流之前就已开始（并行请求）：不改记录、不续 TTL，返回 -1（算同一次）；
//   - 其余：写入，返回间隔（又断）。
const observeConversationStreamBreakScript = `local now_ms, attempt_ms, window_ms = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local l, op, r = string.match(redis.call('GET', KEYS[1]) or '', '^(%d+):(%w+):(%-?%d+)$')
local result = -1
if l then
  if op == ARGV[4] then return tonumber(r) end
  local since = now_ms - tonumber(l)
  if since < window_ms then
    if attempt_ms <= tonumber(l) then return -1 end
    result = math.max(0, since)
  end
end
redis.call('SET', KEYS[1], ARGV[1] .. ':' .. ARGV[4] .. ':' .. string.format('%d', result), 'PX', window_ms)
return result`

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
	failed := func(err error) {
		// 亲和键可能含用户会话标识，日志只留指纹。
		common.SysError(fmt.Sprintf("channel stream break observation failed: channel=%d, key_fp=%s, err=%v", channelID, affinityFingerprint(cacheKey), err))
		channelSoftCooldownCacheErrors.WithLabelValues("stream_break").Inc()
	}
	if common.RedisEnabled && common.RDB != nil {
		sinceMs, err := common.RDB.Eval(ctx, observeConversationStreamBreakScript,
			[]string{cache.FullKey(key)}, nowMs, attemptMs, windowMs, common.GetUUID()).Int64()
		if err != nil {
			failed(err)
			return true, 0
		}
		if sinceMs < 0 {
			return false, 0
		}
		return true, time.Duration(sinceMs) * time.Millisecond
	}

	channelStreamBreakMu.Lock()
	defer channelStreamBreakMu.Unlock()
	lastMs, found, err := cache.GetWithContext(ctx, key)
	if err != nil {
		failed(err)
		return true, 0
	}
	if found && nowMs-lastMs < windowMs {
		if attemptMs <= lastMs {
			return false, 0
		}
		repeat, sinceLast = true, time.Duration(max(0, nowMs-lastMs))*time.Millisecond
	}
	if err := cache.SetWithTTLContext(ctx, key, nowMs, StreamBreakRepeatWindow); err != nil {
		failed(err)
		return true, 0
	}
	return repeat, sinceLast
}
