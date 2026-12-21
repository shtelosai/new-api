package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/types"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type redisCmdCounterHook struct {
	mu   sync.Mutex
	cmds []string
}

func (h *redisCmdCounterHook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	h.mu.Lock()
	h.cmds = append(h.cmds, strings.ToLower(cmd.Name()))
	h.mu.Unlock()
	return ctx, nil
}

func (h *redisCmdCounterHook) AfterProcess(ctx context.Context, cmd redis.Cmder) error { return nil }
func (h *redisCmdCounterHook) BeforeProcessPipeline(ctx context.Context, cmds []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (h *redisCmdCounterHook) AfterProcessPipeline(ctx context.Context, cmds []redis.Cmder) error {
	return nil
}

func (h *redisCmdCounterHook) take() []string {
	h.mu.Lock()
	out := append([]string(nil), h.cmds...)
	h.cmds = nil
	h.mu.Unlock()
	return out
}

func TestFailureClassificationCategories(t *testing.T) {
	upstream := func(status int, errType, code, msg string) *types.NewAPIError {
		return types.WithOpenAIError(types.OpenAIError{Type: errType, Code: code, Message: msg}, status)
	}
	tests := []struct {
		name           string
		err            *types.NewAPIError
		wantCongestion bool
		wantTransient  bool
	}{
		{
			name:           "第1类: gateway_concurrency_limit code",
			err:            upstream(http.StatusBadGateway, "server_error", "gateway_concurrency_limit", "Concurrency limit exceeded for user, please retry later"),
			wantCongestion: true,
		},
		{
			name:           "第1类: 429 gateway_queue_full code",
			err:            upstream(http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests"),
			wantCongestion: true,
		},
		{
			name:           "第1类: 仅原文 concurrency limit exceeded for",
			err:            types.WithClaudeError(types.ClaudeError{Type: "rate_limit_error", Message: "Concurrency limit exceeded for account"}, http.StatusInternalServerError),
			wantCongestion: true,
		},
		{
			name:           "第1类: 仅原文 too many pending requests",
			err:            upstream(http.StatusTooManyRequests, "rate_limit_error", "", "Too many pending requests, try later"),
			wantCongestion: true,
		},
		{
			name:          "第2类: 500 server_error",
			err:           upstream(http.StatusInternalServerError, "server_error", "", "internal error"),
			wantTransient: true,
		},
		{
			name:          "第2类: 502 bad_gateway",
			err:           upstream(http.StatusBadGateway, "upstream_error", "", "bad gateway"),
			wantTransient: true,
		},
		{
			name:          "第2类: 529 overloaded_error",
			err:           upstream(529, "overloaded_error", "", "overloaded"),
			wantTransient: true,
		},
		{
			name:          "第2类: do_request_failed 连接失败",
			err:           types.NewError(errors.New("dial tcp timeout"), types.ErrorCodeDoRequestFailed),
			wantTransient: true,
		},
		{
			name:          "第2类: 流中断 bad_response",
			err:           types.NewOpenAIError(errors.New("upstream stream broke"), types.ErrorCodeBadResponse, http.StatusBadGateway),
			wantTransient: true,
		},
		{
			name: "第3类: 真 429 rate_limit",
			err:  upstream(http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "Rate limit reached"),
		},
		{
			name: "第3类: Claude 流内 rate_limit_error",
			err:  types.WithClaudeError(types.ClaudeError{Type: "rate_limit_error", Message: "rate limited"}, http.StatusInternalServerError),
		},
		{
			name: "第3类: 401 鉴权失败",
			err:  upstream(http.StatusUnauthorized, "authentication_error", "invalid_api_key", "invalid key"),
		},
		{
			name: "第3类: 402 欠费",
			err:  upstream(http.StatusPaymentRequired, "billing_error", "billing_not_active", "payment required"),
		},
		{
			name: "第3类: 渠道配置错误",
			err:  types.NewError(errors.New("no keys"), types.ErrorCodeChannelNoAvailableKey),
		},
		{
			name: "单请求拒绝不归入第1/2类",
			err:  upstream(http.StatusBadRequest, "data_inspection_failed", "data_inspection_failed", "Input data may contain inappropriate content."),
		},
		{
			name: "用户请求不合法不归入第1/2类",
			err:  upstream(http.StatusBadRequest, "invalid_request_error", "", "messages: field required"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wantCongestion, IsUpstreamCongestionError(tc.err))
			assert.Equal(t, tc.wantTransient, IsTransientChannelFailure(tc.err))
		})
	}
}

func TestFailureObservationWindowLocalAndRedis(t *testing.T) {
	for _, useRedis := range []bool{false, true} {
		name := "memory"
		if useRedis {
			name = "redis"
		}
		t.Run(name, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			now := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)
			restoreClock := SetCooldownClockForTest(func() time.Time { return now })
			t.Cleanup(restoreClock)

			var hook *redisCmdCounterHook
			if useRedis {
				mr := miniredis.RunT(t)
				rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
				hook = &redisCmdCounterHook{}
				rdb.AddHook(hook)
				origRDB := common.RDB
				common.RDB = rdb
				common.RedisEnabled = true
				t.Cleanup(func() {
					common.RDB = origRDB
					common.RedisEnabled = false
					_ = rdb.Close()
				})
			}

			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			key := "test-obs-" + name

			// 成功路径记录不存在时：最多 1 次读、0 次写。
			require.NoError(t, clearFailureWindowOnSuccess(c, key, now))
			if hook != nil {
				assert.Equal(t, []string{"get"}, hook.take(), "记录不存在时成功路径只能有一次 GET，不能写操作")
			}

			// 首次失败只记时间，不触发。
			sustained, err := observeFailureWindow(c, key, now)
			require.NoError(t, err)
			assert.False(t, sustained)

			// 同一秒内多次失败不重置首次失败时间，也不触发。
			for _, offset := range []time.Duration{200 * time.Millisecond, 900 * time.Millisecond, 2900 * time.Millisecond} {
				sustained, err = observeFailureWindow(c, key, now.Add(offset))
				require.NoError(t, err)
				assert.False(t, sustained)
			}

			// 早先开始的旧请求成功不能清掉首次失败记录，且不发起写操作。
			if hook != nil {
				hook.take()
			}
			require.NoError(t, clearFailureWindowOnSuccess(c, key, now.Add(-time.Second)))
			if hook != nil {
				assert.Equal(t, []string{"get"}, hook.take(), "旧请求成功只读不写")
			}

			// 距首次失败满 3 秒（未重置首次时间）即确认并删键。
			sustained, err = observeFailureWindow(c, key, now.Add(ChannelFailureConfirmWindow))
			require.NoError(t, err)
			assert.True(t, sustained)

			// 删键后下一次失败重新开始计数。
			now = now.Add(10 * time.Second)
			sustained, err = observeFailureWindow(c, key, now)
			require.NoError(t, err)
			assert.False(t, sustained)

			// 首次失败之后才开始的请求成功会清除记录。
			require.NoError(t, clearFailureWindowOnSuccess(c, key, now.Add(500*time.Millisecond)))
			sustained, err = observeFailureWindow(c, key, now.Add(5*time.Second))
			require.NoError(t, err)
			assert.False(t, sustained, "记录被后续成功清除后，再次失败视为新的首次失败")

			// 记录超过 10 分钟视为过期，重新开始计数。
			ttlKey := "test-obs-ttl-" + name
			now = now.Add(10 * time.Second)
			sustained, err = observeFailureWindow(c, ttlKey, now)
			require.NoError(t, err)
			assert.False(t, sustained)
			sustained, err = observeFailureWindow(c, ttlKey, now.Add(ChannelFailureObservationTTL+time.Second))
			require.NoError(t, err)
			assert.False(t, sustained, "超过 10 分钟保留期的旧记录不能触发冷却")
		})
	}
}

func TestFailureObservationRedisErrorFallsBackToLegacyCooldown(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 60)
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	origRDB := common.RDB
	common.RDB = rdb
	common.RedisEnabled = true
	t.Cleanup(func() {
		common.RDB = origRDB
		common.RedisEnabled = false
		_ = rdb.Close()
	})

	// 关闭 miniredis 模拟 Redis 故障。
	mr.Close()

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	setChannelAffinityContext(c, channelAffinityMeta{CacheKey: "new-api:channel_affinity:v1:rule:sess"})

	shouldCool, canceled := ObserveTransientChannelFailure(c, 9801, "redis-err-model")
	assert.False(t, canceled)
	assert.True(t, shouldCool, "Redis 出错时必须按旧行为立即冷却，不能静默放过")

	shouldClear, hasAffinity := ObserveAffinityChannelFailure(c, 9801)
	assert.True(t, hasAffinity)
	assert.True(t, shouldClear, "Redis 出错时必须按旧行为清理粘性")

	active, canceled := IsChannelCoolingOrRecoveryProbe(c, 9801, "redis-err-model")
	assert.False(t, canceled)
	assert.True(t, active, "Redis 出错时探测冷却状态按旧行为走立即冷却路径")
}
