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
	"github.com/QuantumNous/new-api/dto"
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
	parseClaudeErr := func(raw string, status int) *types.NewAPIError {
		var resp dto.ClaudeResponse
		require.NoError(t, common.UnmarshalJsonStr(raw, &resp))
		ce := resp.GetClaudeError()
		require.NotNil(t, ce)
		return types.WithClaudeError(*ce, status)
	}

	tests := []struct {
		name           string
		err            *types.NewAPIError
		wantCongestion bool
		wantTransient  bool
	}{
		{
			name:           "第1类: gateway_concurrency_limit code",
			err:            upstream(http.StatusBadGateway, "server_error", "gateway_concurrency_limit", "Concurrency limit exceeded for account, please retry later"),
			wantCongestion: true,
		},
		{
			name:           "第1类: 429 gateway_queue_full code",
			err:            upstream(http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests"),
			wantCongestion: true,
		},
		{
			name:           "第1类: Claude 真实报文 type=rate_limit_error 且 code=gateway_concurrency_limit",
			err:            parseClaudeErr(`{"type":"error","error":{"type":"rate_limit_error","code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}`, http.StatusInternalServerError),
			wantCongestion: true,
		},
		{
			name:           "第1类: Claude 真实报文 type=rate_limit_error 且 code=gateway_queue_full",
			err:            parseClaudeErr(`{"type":"error","error":{"type":"rate_limit_error","code":"gateway_queue_full","message":"Too many pending requests"}}`, http.StatusInternalServerError),
			wantCongestion: true,
		},
		{
			name: "无错误码的纯文本 too many pending requests（429）按第3类走旧规则",
			err:  upstream(http.StatusTooManyRequests, "rate_limit_error", "", "Too many pending requests, try later"),
		},
		{
			name:          "无错误码的纯文本 concurrency limit exceeded for user（500）不按第1类、按第2类偶发处理",
			err:           upstream(http.StatusInternalServerError, "server_error", "", "Concurrency limit exceeded for user"),
			wantTransient: true,
		},
		{
			name: "第3类: 429 rate_limit_exceeded 带 organization 并发文案不算排队",
			err:  upstream(http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "Concurrency limit exceeded for organization"),
		},
		{
			name: "第3类: Responses SSE 502 code=requests_limit_exceeded 排除出偶发",
			err:  upstream(http.StatusBadGateway, "server_error", "requests_limit_exceeded", "Too many requests"),
		},
		{
			name: "第3类: 500 code=tokens_limit_exceeded 排除出偶发",
			err:  upstream(http.StatusInternalServerError, "server_error", "tokens_limit_exceeded", "Token limit exceeded"),
		},
		{
			name: "第3类: 502 code=resource_exhausted 排除出偶发",
			err:  upstream(http.StatusBadGateway, "server_error", "resource_exhausted", "Resource exhausted"),
		},
		{
			name: "第3类: 502 code=insufficient_quota 排除出偶发",
			err:  upstream(http.StatusBadGateway, "server_error", "insufficient_quota", "Quota exceeded"),
		},
		{
			name: "第3类: 402 billing_error 带 too many pending requests 属于硬故障",
			err:  upstream(http.StatusPaymentRequired, "billing_error", "", "Too many pending requests"),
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
			name: "第3类: 流内 502 带字符串错误码 401 排除出偶发",
			err:  upstream(http.StatusBadGateway, "upstream_error", "401", "unauthorized in stream"),
		},
		{
			name: "第3类: 流内 502 带字符串错误码 402 排除出偶发",
			err:  upstream(http.StatusBadGateway, "upstream_error", "402", "payment required in stream"),
		},
		{
			name: "第3类: 流内 502 带字符串错误码 403 排除出偶发",
			err:  upstream(http.StatusBadGateway, "upstream_error", "403", "forbidden in stream"),
		},
		{
			name: "第3类: 流内 502 带字符串错误码 404 排除出偶发",
			err:  upstream(http.StatusBadGateway, "upstream_error", "404", "not found in stream"),
		},
		{
			name: "第3类: 流内 502 带字符串错误码 429 排除出偶发",
			err:  upstream(http.StatusBadGateway, "upstream_error", "429", "too many requests in stream"),
		},
		{
			name: "第3类: 流内 502 带数字错误码 429 排除出偶发",
			err:  types.WithOpenAIError(types.OpenAIError{Type: "upstream_error", Code: float64(429), Message: "rate limit 429"}, http.StatusBadGateway),
		},
		{
			name: "第3类: 流内 502 GetErrorCode 为 429 排除出偶发",
			err:  types.WithClaudeError(types.ClaudeError{Type: "api_error", Code: "429", Message: "rate limit 429"}, http.StatusBadGateway),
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

	t.Run("分类交叉校验_渠道故障_排队超限_立即冷却", func(t *testing.T) {
		crossCases := []struct {
			name            string
			err             *types.NewAPIError
			wantChannelSide bool
			wantCongestion  bool
			wantTransient   bool
		}{
			{
				name:            "invalid_request_error + 字符串 429 算渠道故障且立即冷却",
				err:             upstream(http.StatusBadGateway, "invalid_request_error", "429", "rate limited"),
				wantChannelSide: true,
			},
			{
				name:            "invalid_request_error + 数字 429 算渠道故障且立即冷却",
				err:             types.WithOpenAIError(types.OpenAIError{Type: "invalid_request_error", Code: float64(429), Message: "rate limited"}, http.StatusBadGateway),
				wantChannelSide: true,
			},
			{
				name:            "invalid_request_error + rate_limit_exceeded 算渠道故障且立即冷却",
				err:             upstream(http.StatusBadGateway, "invalid_request_error", "rate_limit_exceeded", "rate limit exceeded"),
				wantChannelSide: true,
			},
			{
				name:            "upstream_error + rate_limit_error 算渠道故障且立即冷却",
				err:             upstream(http.StatusBadGateway, "upstream_error", "rate_limit_error", "rate limit error"),
				wantChannelSide: true,
			},
			{
				name:            "upstream_error + rate_limit 算渠道故障且立即冷却",
				err:             upstream(http.StatusBadGateway, "upstream_error", "rate_limit", "rate limited"),
				wantChannelSide: true,
			},
			{
				name:            "type=rate_limit_error + code=gateway_concurrency_limit 仍为排队超限",
				err:             upstream(http.StatusBadGateway, "rate_limit_error", "gateway_concurrency_limit", "Concurrency limit exceeded for account"),
				wantChannelSide: true,
				wantCongestion:  true,
			},
			{
				name:            "Claude type=rate_limit_error + code=gateway_concurrency_limit 仍为排队超限",
				err:             parseClaudeErr(`{"type":"error","error":{"type":"rate_limit_error","code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}`, http.StatusInternalServerError),
				wantChannelSide: true,
				wantCongestion:  true,
			},
			{
				name:            "HTTP 400 invalid_request_error + code=404 保持基线不算渠道故障",
				err:             upstream(http.StatusBadRequest, "invalid_request_error", "404", "resource not found"),
				wantChannelSide: false,
			},
			{
				name:            "HTTP 400 invalid_request_error + code=429 保持基线不算渠道故障",
				err:             upstream(http.StatusBadRequest, "invalid_request_error", "429", "bad request 429"),
				wantChannelSide: false,
			},
			{
				name:            "HTTP 400 invalid_request_error + rate_limit_exceeded 保持基线不算渠道故障",
				err:             upstream(http.StatusBadRequest, "invalid_request_error", "rate_limit_exceeded", "bad request rate limit"),
				wantChannelSide: false,
			},
			{
				name:            "普通 invalid_request_error 400 不算渠道故障",
				err:             upstream(http.StatusBadRequest, "invalid_request_error", "", "messages: field required"),
				wantChannelSide: false,
			},
			{
				name:            "普通 invalid_request_error 500 不算渠道故障",
				err:             upstream(http.StatusInternalServerError, "invalid_request_error", "", "messages: field required"),
				wantChannelSide: false,
			},
			{
				name:            "context_length_exceeded 400 不算渠道故障",
				err:             upstream(http.StatusBadRequest, "invalid_request_error", "context_length_exceeded", "This model's maximum context length is 128000 tokens."),
				wantChannelSide: false,
			},
			{
				name:            "context_length_exceeded 502 不算渠道故障",
				err:             upstream(http.StatusBadGateway, "invalid_request_error", "context_length_exceeded", "This model's maximum context length is 128000 tokens."),
				wantChannelSide: false,
			},
		}
		for _, cc := range crossCases {
			t.Run(cc.name, func(t *testing.T) {
				assert.Equal(t, cc.wantChannelSide, IsChannelSideFailure(cc.err))
				assert.Equal(t, cc.wantCongestion, IsUpstreamCongestionError(cc.err))
				assert.Equal(t, cc.wantTransient, IsTransientChannelFailure(cc.err))
			})
		}
	})

	t.Run("Claude 错误序列化仅在上游自带 code 时包含 code 字段", func(t *testing.T) {
		withoutCode := parseClaudeErr(`{"type":"error","error":{"type":"rate_limit_error","message":"rate limited"}}`, http.StatusTooManyRequests)
		rawWithout, err := common.Marshal(withoutCode.ToClaudeError())
		require.NoError(t, err)
		assert.NotContains(t, string(rawWithout), `"code"`)

		withCode := parseClaudeErr(`{"type":"error","error":{"type":"rate_limit_error","code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}`, http.StatusInternalServerError)
		rawWith, err := common.Marshal(withCode.ToClaudeError())
		require.NoError(t, err)
		assert.Contains(t, string(rawWith), `"code":"gateway_concurrency_limit"`)
		assert.Contains(t, string(rawWith), `"type":"rate_limit_error"`)
	})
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
				ResetSoftCooldownAndAffinityCachesForTest()
				t.Cleanup(func() {
					common.RDB = origRDB
					common.RedisEnabled = false
					ResetSoftCooldownAndAffinityCachesForTest()
					_ = rdb.Close()
				})
			}

			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			key := "test-obs-counter-" + name

			// 成功路径记录不存在时：最多 1 次读、0 次写。
			require.NoError(t, clearFailureWindowOnSuccess(c, key, now))
			if hook != nil {
				assert.Equal(t, []string{"get"}, hook.take(), "记录不存在时成功路径只能有一次 GET，不能写操作")
			}

			// 失败 +1，成功 -1：连续 2 次失败（count=2）后 1 次成功减到 1（不删记录），满 3 秒再失败即触发冷却。
			sustained, err := observeFailureWindow(c, key, now)
			require.NoError(t, err)
			assert.False(t, sustained)
			sustained, err = observeFailureWindow(c, key, now.Add(200*time.Millisecond))
			require.NoError(t, err)
			assert.False(t, sustained)

			// 早先开始的旧请求成功不能减计数，且不写 Redis。
			if hook != nil {
				hook.take()
			}
			require.NoError(t, clearFailureWindowOnSuccess(c, key, now.Add(-time.Second)))
			if hook != nil {
				assert.Equal(t, []string{"get"}, hook.take(), "旧请求成功只读不写")
			}

			// 1 次新成功将 count 从 2 减到 1（不删记录）；满 3 秒后再失败确认冷却并删键。
			require.NoError(t, clearFailureWindowOnSuccess(c, key, now.Add(400*time.Millisecond)))
			sustained, err = observeFailureWindow(c, key, now.Add(ChannelFailureConfirmWindow))
			require.NoError(t, err)
			assert.True(t, sustained, "count 未归零，满 3 秒再失败应确认冷却")

			// 同一秒 5 次失败后 5 次新成功将计数减到 0 并删键，之后再失败视为新的首次失败。
			burstKey := "test-obs-burst-" + name
			now = now.Add(10 * time.Second)
			for i := 0; i < 5; i++ {
				sustained, err = observeFailureWindow(c, burstKey, now.Add(time.Duration(i)*100*time.Millisecond))
				require.NoError(t, err)
				assert.False(t, sustained)
			}
			for i := 0; i < 5; i++ {
				require.NoError(t, clearFailureWindowOnSuccess(c, burstKey, now.Add(time.Duration(600+i*100)*time.Millisecond)))
			}
			sustained, err = observeFailureWindow(c, burstKey, now.Add(4*time.Second))
			require.NoError(t, err)
			assert.False(t, sustained, "5 次失败被 5 次成功抵消归零后，再次失败视为新的首次失败")

			// 保留期 24 小时：相隔 1 小时无成功仍确认冷却；超过 24 小时视为过期。
			assert.Equal(t, 24*time.Hour, ChannelFailureObservationTTL)
			ttlKey := "test-obs-ttl-" + name
			now = now.Add(10 * time.Second)
			sustained, err = observeFailureWindow(c, ttlKey, now)
			require.NoError(t, err)
			assert.False(t, sustained)
			sustained, err = observeFailureWindow(c, ttlKey, now.Add(time.Hour))
			require.NoError(t, err)
			assert.True(t, sustained, "相隔 1 小时且无成功应确认持续故障")

			expiredKey := "test-obs-expired-" + name
			sustained, err = observeFailureWindow(c, expiredKey, now)
			require.NoError(t, err)
			assert.False(t, sustained)
			sustained, err = observeFailureWindow(c, expiredKey, now.Add(ChannelFailureObservationTTL+time.Second))
			require.NoError(t, err)
			assert.False(t, sustained, "超过 24 小时保留期的旧记录不能触发冷却")

			// 写入渠道冷却时同时删除失败观察记录，恢复后单条偶发失败不能借旧记录立即再冷却。
			now = now.Add(10 * time.Second)
			cooldownModel := "obs-cleared-by-cooldown-" + name
			shouldCool, canceled := ObserveTransientChannelFailure(c, 9810, cooldownModel)
			require.False(t, canceled)
			assert.False(t, shouldCool)

			now = now.Add(time.Second)
			strikes := RecordChannelFailureCooldown(c, 9810, cooldownModel, http.StatusTooManyRequests, "rate_limit_error")
			assert.Equal(t, 1, strikes)

			now = now.Add(65 * time.Second)
			shouldCool, canceled = ObserveTransientChannelFailure(c, 9810, cooldownModel)
			require.False(t, canceled)
			assert.False(t, shouldCool, "写入冷却应同时清掉旧观察记录，恢复后单条偶发失败不得立即再冷却")
		})
	}
}

func TestFailureObservationRedisErrorCircuitBreaksObserveClearAndFallback(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 60)
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	hook := &redisCmdCounterHook{}
	rdb.AddHook(hook)
	origRDB := common.RDB
	common.RDB = rdb
	common.RedisEnabled = true
	ResetSoftCooldownAndAffinityCachesForTest()
	t.Cleanup(func() {
		common.RDB = origRDB
		common.RedisEnabled = false
		ResetSoftCooldownAndAffinityCachesForTest()
		_ = rdb.Close()
	})
	withAffinityPriorities(t, map[int]int64{9801: 10, 9802: 5})

	// 关闭 miniredis 模拟 Redis 故障。
	mr.Close()

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	// 第一次出错打开请求级熔断并兜底走旧行为；同一请求后续观察、清除、冷却及收尾 newFallbackDeadline 均不再访问 Redis。
	shouldCool, canceled := ObserveTransientChannelFailure(c, 9801, "redis-err-model")
	assert.False(t, canceled)
	assert.True(t, shouldCool, "Redis 出错时必须按旧行为立即冷却，不能静默放过")
	assert.Len(t, hook.take(), 1, "首次 Redis 出错后应立即熔断")

	active, canceled := IsChannelCoolingOrRecoveryProbe(c, 9801, "redis-err-model")
	assert.False(t, canceled)
	assert.True(t, active)

	RecordChannelSoftCooldown(c, 9801, "redis-err-model", http.StatusInternalServerError, "server_error")
	ClearChannelFailureObservationsOnSuccess(c, 9801, "redis-err-model", time.Now())

	// 收尾 newFallbackDeadline：记入常规冷却候选后调用，已熔断时应直接走兜底时长且不访问 Redis。
	RecordAffinityCoolingCandidate(c, 9801, "redis-err-model")
	now := CooldownNow()
	deadline, ok := newFallbackDeadline(c, 9802, now)
	assert.True(t, ok, "熔断后收尾应走兜底时长返回降级期限")
	assert.Equal(t, now.Add(60*time.Second), deadline)
	assert.Empty(t, hook.take(), "同一请求 Redis 出错一次后，观察、清除与收尾均不得再访问 Redis")
}

func TestFailureObservationConcurrentFailAndSuccessRace(t *testing.T) {
	for _, useRedis := range []bool{false, true} {
		name := "memory"
		if useRedis {
			name = "redis"
		}
		t.Run(name, func(t *testing.T) {
			setupChannelSoftCooldownTest(t, true, 60)
			var clockMu sync.Mutex
			now := time.Date(2026, 12, 21, 16, 0, 0, 0, time.UTC)
			restoreClock := SetCooldownClockForTest(func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return now
			})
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
				ResetSoftCooldownAndAffinityCachesForTest()
				t.Cleanup(func() {
					common.RDB = origRDB
					common.RedisEnabled = false
					ResetSoftCooldownAndAffinityCachesForTest()
					_ = rdb.Close()
				})
			}

			modelName := "race-model-" + name
			var wg sync.WaitGroup
			for g := 0; g < 16; g++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for step := 0; step < 20; step++ {
						c, _ := gin.CreateTestContext(httptest.NewRecorder())
						c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

						clockMu.Lock()
						attemptStart := now
						if step%5 == 0 {
							now = now.Add(100 * time.Millisecond)
						}
						clockMu.Unlock()

						if (id+step)%2 == 0 {
							shouldCool, canceled := ObserveTransientChannelFailure(c, 9901, modelName)
							assert.False(t, canceled)
							if shouldCool {
								RecordChannelFailureCooldown(c, 9901, modelName, http.StatusInternalServerError, "server_error")
							}
						} else {
							_, _ = GetChannelSoftCooldown(c, 9901, modelName)
							ClearChannelFailureObservationsOnSuccess(c, 9901, modelName, attemptStart)
						}
					}
				}(g)
			}
			wg.Wait()
			if hook != nil {
				assert.NotEmpty(t, hook.take(), "Redis 模式并发用例应实际访问 miniredis")
			}
		})
	}
}
