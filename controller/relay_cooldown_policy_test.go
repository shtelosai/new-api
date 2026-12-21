package controller

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeCooldownClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeCooldownClock(t *testing.T) *fakeCooldownClock {
	t.Helper()
	clock := &fakeCooldownClock{now: time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)}
	restore := service.SetCooldownClockForTest(clock.Now)
	t.Cleanup(restore)
	return clock
}

func (c *fakeCooldownClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeCooldownClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type cooldownPolicyEnv struct {
	t         *testing.T
	modelName string
	channels  []*model.Channel
	router    *gin.Engine
	clock     *fakeCooldownClock

	mu             sync.Mutex
	hits           []string
	waitDurs       []time.Duration
	lastGinCtx     *gin.Context
	lastAdminInfo  map[string]interface{}
	lastUseChannel []string
	channelFns     []func(w http.ResponseWriter, r *http.Request)
}

func newCooldownPolicyEnv(t *testing.T, modelPrefix string, retryTimes int, maxAttempts int, autoBan bool) *cooldownPolicyEnv {
	t.Helper()
	return newCooldownPolicyEnvWithCount(t, modelPrefix, 2, retryTimes, maxAttempts, autoBan)
}

func newCooldownPolicyEnvWithCount(t *testing.T, modelPrefix string, channelCount int, retryTimes int, maxAttempts int, autoBan bool) *cooldownPolicyEnv {
	t.Helper()
	require.NoError(t, i18n.Init())
	service.InitTokenEncoders()
	prevTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = prevTimeout })

	modelName := uniqueRelaySoftCooldownModelName(modelPrefix)
	channels := setupRelaySoftCooldownChannels(t, modelName, channelCount, retryTimes, maxAttempts)
	require.NoError(t, model.DB.AutoMigrate(&model.User{}))
	useOpenAIChannels(t, channels, autoBan)
	operation_setting.GetChannelHealthSetting().SoftFailureCooldownSeconds = 60

	env := &cooldownPolicyEnv{
		t:          t,
		modelName:  modelName,
		channels:   channels,
		clock:      newFakeCooldownClock(t),
		channelFns: make([]func(w http.ResponseWriter, r *http.Request), channelCount),
	}

	origWait := sameChannelRetryWait
	sameChannelRetryWait = func(ctx context.Context, d time.Duration) bool {
		env.mu.Lock()
		env.waitDurs = append(env.waitDurs, d)
		env.mu.Unlock()
		if ctx.Err() != nil {
			return false
		}
		env.clock.Advance(d)
		return ctx.Err() == nil
	}
	t.Cleanup(func() { sameChannelRetryWait = origWait })

	channelLabel := func(idx int) string {
		switch idx {
		case 0:
			return "primary"
		case 1:
			return "backup"
		default:
			return fmt.Sprintf("backup%d", idx)
		}
	}
	defaultReply := func(idx int) string {
		switch idx {
		case 0:
			return "主渠道成功"
		case 1:
			return "备用渠道成功"
		default:
			return fmt.Sprintf("备用渠道%d成功", idx)
		}
	}

	for i := 0; i < channelCount; i++ {
		idx := i
		label := channelLabel(idx)
		replyText := defaultReply(idx)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			env.recordHit(label)
			env.mu.Lock()
			fn := env.channelFns[idx]
			env.mu.Unlock()
			if fn != nil {
				fn(w, r)
				return
			}
			writeOpenAIChatOK(w, replyText)
		}))
		t.Cleanup(srv.Close)
		channels[idx].BaseURL = &srv.URL
		require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", channels[idx].Id).Update("base_url", srv.URL).Error)
	}
	model.InitChannelCache()

	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	origTransport := httpClient.Transport
	localTransport := &http.Transport{}
	httpClient.Transport = localTransport
	t.Cleanup(func() {
		httpClient.Transport = origTransport
		localTransport.CloseIdleConnections()
	})

	affinitySetting := operation_setting.GetChannelAffinitySetting()
	origAffinity := *affinitySetting
	affinitySetting.Enabled = true
	affinitySetting.SwitchOnSuccess = true
	affinitySetting.KeepOnChannelDisabled = false
	affinitySetting.DefaultTTLSeconds = 3600
	affinitySetting.Rules = []operation_setting.ChannelAffinityRule{
		{
			Name:              "policy-chat",
			ModelRegex:        []string{"^" + modelName + "$"},
			PathRegex:         []string{"^/v1/chat/completions$"},
			KeySources:        []operation_setting.ChannelAffinityKeySource{{Type: "gjson", Path: "user"}},
			IncludeUsingGroup: true,
			IncludeRuleName:   true,
		},
		{
			Name:               "policy-responses",
			ModelRegex:         []string{"^" + modelName + "$"},
			PathRegex:          []string{"^/v1/responses$"},
			KeySources:         []operation_setting.ChannelAffinityKeySource{{Type: "gjson", Path: "prompt_cache_key"}},
			IncludeModelName:   true,
			IncludeRuleName:    true,
			SkipRetryOnFailure: true,
		},
		{
			Name:              "policy-claude",
			ModelRegex:        []string{"^" + modelName + "$"},
			PathRegex:         []string{"^/v1/messages$"},
			KeySources:        []operation_setting.ChannelAffinityKeySource{{Type: "gjson", Path: "metadata.user_id"}},
			IncludeUsingGroup: true,
			IncludeRuleName:   true,
		},
	}
	t.Cleanup(func() {
		*affinitySetting = origAffinity
		service.ClearChannelAffinityCacheAll()
	})

	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(func(c *gin.Context) {
		env.mu.Lock()
		env.lastGinCtx = c
		env.mu.Unlock()
		common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
		common.SetContextKey(c, constant.ContextKeyTokenId, 8801)
		common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
	})
	router.Use(middleware.Distribute())
	recordObservability := func(c *gin.Context) {
		adminInfo := map[string]interface{}{}
		service.AppendChannelSoftCooldownAdminInfo(c, adminInfo)
		useCh := append([]string(nil), c.GetStringSlice("use_channel")...)
		env.mu.Lock()
		env.lastAdminInfo = adminInfo
		env.lastUseChannel = useCh
		env.mu.Unlock()
	}
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		Relay(c, types.RelayFormatOpenAI)
		recordObservability(c)
	})
	router.POST("/v1/responses", func(c *gin.Context) {
		Relay(c, types.RelayFormatOpenAIResponses)
		recordObservability(c)
	})
	router.POST("/v1/messages", func(c *gin.Context) {
		Relay(c, types.RelayFormatClaude)
		recordObservability(c)
	})
	env.router = router
	return env
}

func (e *cooldownPolicyEnv) enableTworkResponses() {
	e.t.Helper()
	require.NoError(e.t, model.DB.AutoMigrate(&model.TokenModelChannel{}))
	for _, ch := range e.channels {
		require.NoError(e.t, model.DB.Model(ch).Updates(map[string]any{
			"type":    constant.ChannelTypeOpenAI,
			"setting": `{"twork_runtime":"pi","twork_wire_api":"responses","pass_through_body_enabled":true}`,
		}).Error)
		require.NoError(e.t, model.DB.Create(&model.TokenModelChannel{
			TokenId:   8801,
			ModelId:   e.modelName,
			ChannelId: ch.Id,
		}).Error)
	}
	model.InitChannelCache()
}

func (e *cooldownPolicyEnv) enableAnthropicChannels() {
	e.t.Helper()
	for _, ch := range e.channels {
		ch.Type = constant.ChannelTypeAnthropic
		require.NoError(e.t, model.DB.Model(ch).Update("type", constant.ChannelTypeAnthropic).Error)
	}
	model.InitChannelCache()
}

func (e *cooldownPolicyEnv) setChannel(idx int, fn func(w http.ResponseWriter, r *http.Request)) {
	e.mu.Lock()
	e.channelFns[idx] = fn
	e.mu.Unlock()
}

func (e *cooldownPolicyEnv) setPrimary(fn func(w http.ResponseWriter, r *http.Request)) {
	e.setChannel(0, fn)
}

func (e *cooldownPolicyEnv) setBackup(fn func(w http.ResponseWriter, r *http.Request)) {
	e.setChannel(1, fn)
}

func (e *cooldownPolicyEnv) lastLogSnapshot() (map[string]interface{}, []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lastAdminInfo, append([]string(nil), e.lastUseChannel...)
}

func (e *cooldownPolicyEnv) recordHit(name string) {
	e.mu.Lock()
	e.hits = append(e.hits, name)
	e.mu.Unlock()
}

func (e *cooldownPolicyEnv) takeHits() []string {
	e.mu.Lock()
	out := append([]string(nil), e.hits...)
	e.hits = nil
	e.mu.Unlock()
	return out
}

func (e *cooldownPolicyEnv) takeWaits() []time.Duration {
	e.mu.Lock()
	out := append([]time.Duration(nil), e.waitDurs...)
	e.waitDurs = nil
	e.mu.Unlock()
	return out
}

func (e *cooldownPolicyEnv) sendChat(session string, stream bool) *httptest.ResponseRecorder {
	return e.sendChatWithContext(context.Background(), session, stream)
}

func (e *cooldownPolicyEnv) sendChatWithContext(ctx context.Context, session string, stream bool) *httptest.ResponseRecorder {
	body := fmt.Sprintf(`{"model":%q,"user":%q,"stream":%t,"messages":[{"role":"user","content":"hello"}]}`, e.modelName, session, stream)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	e.router.ServeHTTP(w, req)
	return w
}

func (e *cooldownPolicyEnv) sendResponses(session string, stream bool) *httptest.ResponseRecorder {
	body := fmt.Sprintf(`{"model":%q,"input":"hello","store":false,"prompt_cache_key":%q,"stream":%t}`, e.modelName, session, stream)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range map[string]string{
		"X-Twork-Client-Version":      "4.0.0",
		"X-Twork-Client-Capabilities": "model-routes-v3",
		"X-Twork-Route-Mode":          "model",
		"X-Twork-Agent-Runtime":       "pi",
		"X-Twork-Wire-Api":            "responses",
	} {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	e.router.ServeHTTP(w, req)
	return w
}

func (e *cooldownPolicyEnv) sendClaude(session string, stream bool) *httptest.ResponseRecorder {
	body := fmt.Sprintf(`{"model":%q,"max_tokens":64,"stream":%t,"metadata":{"user_id":%q},"messages":[{"role":"user","content":"hello"}]}`, e.modelName, stream, session)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	e.router.ServeHTTP(w, req)
	return w
}

func writeResponsesStreamOK(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, fmt.Sprintf("data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", text)+
		"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n")
}

func writeClaudeStreamOK(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "event: message_start\n"+
		`data: {"type":"message_start","message":{"id":"msg_ok","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
		"event: content_block_start\n"+
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`+"\n\n"+
		"event: content_block_delta\n"+
		fmt.Sprintf(`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":%q}}`, text)+"\n\n"+
		"event: content_block_stop\n"+
		`data: {"type":"content_block_stop","index":0}`+"\n\n"+
		"event: message_delta\n"+
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`+"\n\n"+
		"event: message_stop\n"+
		`data: {"type":"message_stop"}`+"\n\n")
}

func writeOpenAIChatOK(w http.ResponseWriter, content string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, fmt.Sprintf(`{"id":"chatcmpl-ok","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, content))
}

func writeOpenAIError(w http.ResponseWriter, status int, errType, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, fmt.Sprintf(`{"error":{"type":%q,"code":%q,"message":%q}}`, errType, code, msg))
}

// a. 主渠道单条 500/连接失败后，别的粘性对话仍走主渠道
func TestCooldownPolicySingleTransientFailureKeepsPrimaryForOtherStickySessions(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(w http.ResponseWriter, r *http.Request)
	}{
		{
			name: "http_500",
			fail: func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "transient 500")
			},
		},
		{
			name: "connection_failed",
			fail: func(w http.ResponseWriter, _ *http.Request) {
				hj, ok := w.(http.Hijacker)
				if !ok {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-single-transient-"+tc.name, 2, 5, false)

			// 两条对话先正常粘在主渠道
			require.Equal(t, http.StatusOK, env.sendChat("conv-a", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, env.sendChat("conv-b", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// conv-a 在主渠道遇到单条慢故障（>=5s 不原渠道重试），换备用渠道成功
			env.setPrimary(func(w http.ResponseWriter, r *http.Request) {
				env.clock.Advance(6 * time.Second)
				tc.fail(w, r)
			})
			w := env.sendChat("conv-a", false)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "备用渠道成功")
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

			// 主渠道恢复后：别的粘性对话 conv-b 立即走主渠道；conv-a 因慢失败 (>=5s) 60s 内降级走备用，60s 后回主渠道
			env.setPrimary(nil)
			wB := env.sendChat("conv-b", false)
			require.Equal(t, http.StatusOK, wB.Code)
			assert.Contains(t, wB.Body.String(), "主渠道成功")
			assert.Equal(t, []string{"primary"}, env.takeHits())

			wAFallback := env.sendChat("conv-a", false)
			require.Equal(t, http.StatusOK, wAFallback.Code)
			assert.Contains(t, wAFallback.Body.String(), "备用渠道成功")
			assert.Equal(t, []string{"backup"}, env.takeHits())

			env.clock.Advance(61 * time.Second)
			wA2 := env.sendChat("conv-a", false)
			require.Equal(t, http.StatusOK, wA2.Code)
			assert.Contains(t, wA2.Body.String(), "主渠道成功")
			assert.Equal(t, []string{"primary"}, env.takeHits())
		})
	}
}

// b. 主渠道回 200 后流内 gateway_concurrency_limit（带心跳），该请求换备用渠道成功，别的对话和它自己的下一次请求仍回主渠道，连续次数不增加
func TestCooldownPolicyStreamConcurrencyLimitWithHeartbeatKeepsPrimaryAndNoStrikes(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-concurrency-limit", 2, 5, true)
	env.enableTworkResponses()
	withAutoDisable(t)

	writeResponsesOK := func(w http.ResponseWriter, text string) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, fmt.Sprintf("data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", text)+
			"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n")
	}
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesOK(w, "主渠道回复") })
	env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesOK(w, "备用渠道回复") })

	// 两条对话都先粘在主渠道
	require.Equal(t, http.StatusOK, env.sendResponses("sess-self", true).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendResponses("sess-other", true).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	// 主渠道模拟 30 秒排队后回 200 流内 gateway_concurrency_limit（先发心跳）
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		env.mu.Lock()
		reqCtx := env.lastGinCtx
		env.mu.Unlock()
		require.NoError(t, helper.PingData(reqCtx))
		env.clock.Advance(30 * time.Second)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for user, please retry later"}}}`+"\n\n")
	})

	w := env.sendResponses("sess-self", true)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), ": PING\n\n")
	assert.Contains(t, w.Body.String(), "备用渠道回复")
	assert.NotContains(t, w.Body.String(), "gateway_concurrency_limit")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	// 60s 降级期内：sess-self 直接走备用、不再撞主渠道，同时别的对话 sess-other 仍走主渠道
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesOK(w, "主渠道回复") })
	wOther := env.sendResponses("sess-other", true)
	require.Equal(t, http.StatusOK, wOther.Code)
	assert.Contains(t, wOther.Body.String(), "主渠道回复")
	assert.Equal(t, []string{"primary"}, env.takeHits())

	wSelfFallback := env.sendResponses("sess-self", true)
	require.Equal(t, http.StatusOK, wSelfFallback.Code)
	assert.Contains(t, wSelfFallback.Body.String(), "备用渠道回复")
	assert.Equal(t, []string{"backup"}, env.takeHits())

	// 再连续触发 3 次跨 >3 秒的拥挤错误（累计推进 >100s，超出 60s 降级期），验证始终不冷却、连续次数不增加、不禁用
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		env.mu.Lock()
		reqCtx := env.lastGinCtx
		env.mu.Unlock()
		require.NoError(t, helper.PingData(reqCtx))
		env.clock.Advance(30 * time.Second)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for user, please retry later"}}}`+"\n\n")
	})
	for i := 0; i < 3; i++ {
		env.clock.Advance(5 * time.Second)
		wMore := env.sendResponses(fmt.Sprintf("sess-burst-%d", i), true)
		require.Equal(t, http.StatusOK, wMore.Code)
		assert.Contains(t, wMore.Body.String(), "备用渠道回复")
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
	}
	require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling, "拥挤错误不能冷却主渠道")
	disabled, err := model.IsChannelModelDisabled(env.channels[0].Id, env.modelName)
	require.NoError(t, err)
	assert.False(t, disabled, "拥挤错误不能累计连续次数升级禁用")

	// 主渠道不拥挤且 60s 降级期已过：sess-self 与 sess-other 都回到主渠道
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesOK(w, "主渠道回复") })
	wSelfNext := env.sendResponses("sess-self", true)
	require.Equal(t, http.StatusOK, wSelfNext.Code)
	assert.Contains(t, wSelfNext.Body.String(), "主渠道回复")
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// c. 429 gateway_queue_full 属于第 1 类排队超限，不再原渠道重试，直接走备用；主渠道只请求一次、快速失败保留原粘性下一次回主渠道；
// 第 2 类快速失败仍保留原渠道等 1 秒重试，等待期客户端断开立即停。
func TestCooldownPolicyQueueFull429FailsOverImmediatelyAndTransientFastFailureRetries(t *testing.T) {
	t.Run("queue_full_429_fails_over_immediately_and_keeps_sticky_primary", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-queue-full", 2, 5, false)

		require.Equal(t, http.StatusOK, env.sendChat("conv-q", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		env.takeWaits()

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			env.clock.Advance(100 * time.Millisecond)
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests, please retry later")
		})

		w := env.sendChat("conv-q", false)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "备用渠道成功")
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits(), "gateway_queue_full 不在原渠道重试，主渠道只请求一次并直接换备用")
		assert.Empty(t, env.takeWaits())
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling)

		// 命中主渠道粘性且快速失败 (<5s)：保留原粘性，下一次仍回主渠道
		env.setPrimary(nil)
		wNext := env.sendChat("conv-q", false)
		require.Equal(t, http.StatusOK, wNext.Code)
		assert.Contains(t, wNext.Body.String(), "主渠道成功")
		assert.Equal(t, []string{"primary"}, env.takeHits())
	})

	t.Run("transient_500_fast_failure_retries_on_primary", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-transient-fast-retry", 2, 5, false)

		require.Equal(t, http.StatusOK, env.sendChat("conv-500", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		env.takeWaits()

		attempt := 0
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			attempt++
			if attempt == 1 {
				env.clock.Advance(100 * time.Millisecond)
				writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "transient 500")
				return
			}
			writeOpenAIChatOK(w, "主渠道重试成功")
		})

		w := env.sendChat("conv-500", false)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "主渠道重试成功")
		assert.Equal(t, []string{"primary", "primary"}, env.takeHits())
		assert.Equal(t, []time.Duration{time.Second}, env.takeWaits())
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling)
	})

	t.Run("client_disconnect_during_wait_stops_immediately", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-transient-cancel", 2, 5, false)

		require.Equal(t, http.StatusOK, env.sendChat("conv-cancel", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		ctx, cancel := context.WithCancel(context.Background())
		sameChannelRetryWait = func(waitCtx context.Context, d time.Duration) bool {
			assert.Equal(t, time.Second, d)
			cancel()
			<-waitCtx.Done()
			return false
		}

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			env.clock.Advance(100 * time.Millisecond)
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "transient 500")
		})

		_ = env.sendChatWithContext(ctx, "conv-cancel", false)
		assert.Equal(t, []string{"primary"}, env.takeHits(), "等待期间客户端断开后不得再发上游请求也不得换渠道")
	})
}

// d. 同一秒内 5 条失败不冷却
func TestCooldownPolicyFiveFailuresWithinOneSecondDoNotCoolChannel(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-five-in-1s", 2, 5, false)

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "burst 500")
	})

	for i := 0; i < 5; i++ {
		if i > 0 {
			env.clock.Advance(200 * time.Millisecond)
		}
		w := env.sendChat(fmt.Sprintf("conv-burst-%d", i), false)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Contains(t, w.Body.String(), "备用渠道成功")
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
	}

	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling, "同一秒内 5 条失败不能冷却主渠道")

	// 主渠道恢复后下一次请求直接走主渠道
	env.setPrimary(nil)
	w := env.sendChat("conv-after-burst", false)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "主渠道成功")
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// e. 持续故障：首次失败 3 秒后又失败即冷却，之后的请求不再打主渠道；期间早先开始的旧请求成功不能清掉记录
func TestCooldownPolicySustainedFailureCoolsAfterThreeSecondsAndOldSuccessDoesNotClear(t *testing.T) {
	t.Run("old_inflight_success_does_not_clear_failure_observation", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-sustained", 2, 5, false)

		// 准备一条粘在主渠道的会话
		require.Equal(t, http.StatusOK, env.sendChat("conv-sticky", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		oldEntered := make(chan struct{})
		releaseOld := make(chan struct{})
		var modeMu sync.Mutex
		mode := "hold-old"

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			modeMu.Lock()
			m := mode
			modeMu.Unlock()
			if m == "hold-old" {
				close(oldEntered)
				<-releaseOld
				writeOpenAIChatOK(w, "旧请求成功")
				return
			}
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "sustained 500")
		})

		// t=0s：旧请求在主渠道开始执行并阻塞
		oldDone := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			oldDone <- env.sendChat("conv-old", false)
		}()
		<-oldEntered

		// t=1s：第一条新请求在主渠道失败，只记录首次失败时间，不冷却
		modeMu.Lock()
		mode = "fail"
		modeMu.Unlock()
		env.clock.Advance(1 * time.Second)
		w1 := env.sendChat("conv-fail-1", false)
		require.Equal(t, http.StatusOK, w1.Code)
		assert.Contains(t, w1.Body.String(), "备用渠道成功")
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling)

		// t=2s：早先（t=0s）开始的旧请求完成成功，不能清掉 t=1s 的首次失败记录
		env.clock.Advance(1 * time.Second)
		close(releaseOld)
		wOld := <-oldDone
		require.Equal(t, http.StatusOK, wOld.Code)
		assert.Contains(t, wOld.Body.String(), "旧请求成功")
		env.takeHits()

		// t=4s（距 t=1s 已满 3 秒）：第二条请求失败，立即触发冷却
		env.clock.Advance(2 * time.Second)
		w2 := env.sendChat("conv-fail-2", false)
		require.Equal(t, http.StatusOK, w2.Code)
		assert.Contains(t, w2.Body.String(), "备用渠道成功")
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
		_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling, "距首次失败 >=3 秒再次失败必须冷却主渠道")

		// 冷却后，新对话与原有粘性对话都不再打主渠道
		wNew := env.sendChat("conv-new-after-cool", false)
		require.Equal(t, http.StatusOK, wNew.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())

		wSticky := env.sendChat("conv-sticky", false)
		require.Equal(t, http.StatusOK, wSticky.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
	})

	t.Run("newer_success_after_first_failure_clears_observation", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-sustained-clear", 2, 5, false)

		// t=0s：首次失败
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "hiccup 1")
		})
		require.Equal(t, http.StatusOK, env.sendChat("conv-1", false).Code)
		env.takeHits()

		// t=1s：在首次失败之后开始并成功，清掉记录
		env.clock.Advance(1 * time.Second)
		env.setPrimary(nil)
		require.Equal(t, http.StatusOK, env.sendChat("conv-ok", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		// t=4s：再次失败时当作新的首次失败，仍不冷却
		env.clock.Advance(3 * time.Second)
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "hiccup 2")
		})
		require.Equal(t, http.StatusOK, env.sendChat("conv-2", false).Code)
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling, "期间有在首次失败之后开始并成功的请求，不能冷却")
	})
}

// f. 真 429 rate_limit、401/402、配置错误照旧
func TestCooldownPolicyTrue429AuthBillingAndConfigErrorsKeepLegacyBehavior(t *testing.T) {
	t.Run("true_429_rate_limit", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-true-429", 2, 5, false)
		require.Equal(t, http.StatusOK, env.sendChat("conv-429", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "Rate limit reached for requests")
		})
		w := env.sendChat("conv-429", false)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits(), "真 429 不做原渠道等待重试，直接切换")
		assert.Empty(t, env.takeWaits())
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling, "真 429 首次即冷却")

		// 下一次请求直接绕开主渠道
		wNext := env.sendChat("conv-other", false)
		require.Equal(t, http.StatusOK, wNext.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
	})

	for _, tc := range []struct {
		name    string
		status  int
		errType string
		code    string
	}{
		{name: "401_unauthorized", status: http.StatusUnauthorized, errType: "authentication_error", code: "invalid_api_key"},
		{name: "402_payment_required", status: http.StatusPaymentRequired, errType: "billing_error", code: "billing_not_active"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-"+tc.name, 2, 5, true)
			withAutoDisable(t)
			require.Equal(t, http.StatusOK, env.sendChat("conv-hard", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, tc.status, tc.errType, tc.code, "hard failure")
			})
			w := env.sendChat("conv-hard", false)
			require.Equal(t, http.StatusOK, w.Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			assert.Empty(t, env.takeWaits())
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling)
			require.Eventually(t, func() bool {
				disabled, err := model.IsChannelModelDisabled(env.channels[0].Id, env.modelName)
				return err == nil && disabled
			}, 2*time.Second, 10*time.Millisecond)
		})
	}

	t.Run("channel_config_error", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-config-err", 2, 5, false)
		var broken model.Channel
		require.NoError(t, model.DB.First(&broken, env.channels[0].Id).Error)
		broken.Key = ""
		broken.ChannelInfo.IsMultiKey = true
		require.NoError(t, model.DB.Save(&broken).Error)
		model.InitChannelCache()

		w := env.sendChat("conv-cfg", false)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling, "渠道配置错误首次即冷却")
	})
}

// g. 同一对话连续失败会改粘备用渠道
func TestCooldownPolicyRepeatedFailuresForSameConversationRebindAffinity(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-conv-rebind", 2, 5, false)

	// conv-a 与 conv-b 都粘在主渠道
	require.Equal(t, http.StatusOK, env.sendChat("conv-a", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendChat("conv-b", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	// t=0s：conv-a 在主渠道遇到快速失败 (<5s)，原渠道重试后换备用成功，主渠道不冷却、conv-a 保留原粘性
	env.setPrimary(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"conv-a"`) {
			env.clock.Advance(100 * time.Millisecond)
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "conv-a failed")
			return
		}
		writeOpenAIChatOK(w, "主渠道成功")
	})
	w1 := env.sendChat("conv-a", false)
	require.Equal(t, http.StatusOK, w1.Code)
	assert.Contains(t, w1.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "primary", "backup"}, env.takeHits())

	// t+1s：conv-b 在主渠道成功，清掉渠道×模型失败记录（证明渠道本身是好的）
	env.clock.Advance(1 * time.Second)
	wB := env.sendChat("conv-b", false)
	require.Equal(t, http.StatusOK, wB.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())

	// 距 conv-a 首次失败 >=3s 后，conv-a 再次回主渠道又失败 -> 确认该会话持续失败，立即改粘备用渠道（不原渠道重试），但主渠道仍不冷却
	env.clock.Advance(3 * time.Second)
	w2 := env.sendChat("conv-a", false)
	require.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling, "其他对话正常成功，主渠道不应被冷却")

	// conv-a 下一次直接走备用渠道；conv-b 仍走主渠道
	wA3 := env.sendChat("conv-a", false)
	require.Equal(t, http.StatusOK, wA3.Code)
	assert.Contains(t, wA3.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"backup"}, env.takeHits())

	wB2 := env.sendChat("conv-b", false)
	require.Equal(t, http.StatusOK, wB2.Code)
	assert.Contains(t, wB2.Body.String(), "主渠道成功")
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// h. 单个请求加它自己的重试不能触发冷却（且原渠道重试不占换渠道预算）
func TestCooldownPolicySingleRequestWithOwnRetryCannotTriggerCooldown(t *testing.T) {
	// RetryTimes=1：最多试 2 个不同渠道；原渠道重试不计 realAttempts，所以仍能换到 backup
	env := newCooldownPolicyEnv(t, "policy-single-req-retry", 1, 2, false)

	require.Equal(t, http.StatusOK, env.sendChat("conv-h", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendChat("conv-other", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	env.takeWaits()

	primaryCalls := 0
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		primaryCalls++
		if primaryCalls == 1 {
			// 第 1 次快速失败（<5s），触发等 1 秒原渠道重试
			env.clock.Advance(200 * time.Millisecond)
		} else {
			// 第 2 次自身重试耗时 4 秒（距第 1 次已 >=3s），仍失败
			env.clock.Advance(4 * time.Second)
		}
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "single request retry 500")
	})

	w := env.sendChat("conv-h", false)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "primary", "backup"}, env.takeHits())
	assert.Equal(t, []time.Duration{time.Second}, env.takeWaits())

	// 单个请求加它自己的重试不能触发冷却，也不能删掉原粘性
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling)

	env.setPrimary(nil)
	wOther := env.sendChat("conv-other", false)
	require.Equal(t, http.StatusOK, wOther.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())

	wHNext := env.sendChat("conv-h", false)
	require.Equal(t, http.StatusOK, wHNext.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// i. 已写出正文后断流不重发（且同样按第 2 类判断冷却）
func TestCooldownPolicyStreamFailureAfterOutputNeverResends(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-after-output", 2, 5, false)

	// 先粘在主渠道
	require.Equal(t, http.StatusOK, env.sendChat("conv-stream", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendChat("conv-other", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	env.takeWaits()

	// 主渠道快速写出一段正文后报错断流（<5s）
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		env.clock.Advance(100 * time.Millisecond)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
			"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
	})

	w := env.sendChat("conv-stream", true)
	assert.Equal(t, []string{"primary"}, env.takeHits(), "已写出正文后不得原渠道重发，也不得换渠道")
	assert.Empty(t, env.takeWaits())
	assert.Contains(t, w.Body.String(), "写了一半")
	assert.Contains(t, w.Body.String(), "upstream dropped")
	assert.NotContains(t, w.Body.String(), "[DONE]")

	// 单次写出后断流按第 2 类只记时间，不立即冷却主渠道
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling)

	// >=3 秒后再出现一次写出后断流 -> 触发冷却
	env.clock.Advance(4 * time.Second)
	w2 := env.sendChat("conv-stream-2", true)
	assert.Equal(t, []string{"primary"}, env.takeHits())
	assert.Contains(t, w2.Body.String(), "写了一半")
	_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.True(t, cooling, "持续出现写出后断流（>=3 秒）必须冷却主渠道")

	// 冷却后别的对话直接绕开主渠道
	wOther := env.sendChat("conv-other", false)
	require.Equal(t, http.StatusOK, wOther.Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())
}

// 主渠道先发 30 秒心跳（假时钟推进）再在流内报 gateway_concurrency_limit：
// 不在原渠道重试，换备用渠道成功；客户端收到一条完整且不重复的流；粘性仍是主渠道。覆盖 Responses 与 Claude 入口。
func TestCooldownPolicyHeartbeat30sConcurrencyLimitFailsOverCleanly(t *testing.T) {
	t.Run("responses", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-hb30-responses", 2, 5, false)
		env.enableTworkResponses()
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
		env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "备用渠道完整回复") })

		// 建立粘性
		require.Equal(t, http.StatusOK, env.sendResponses("sess-hb30-resp", true).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		env.takeWaits()

		// 主渠道发送 30 秒心跳（假时钟推进，不真实 sleep）后流内报 gateway_concurrency_limit
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			env.mu.Lock()
			reqCtx := env.lastGinCtx
			env.mu.Unlock()
			helper.SetEventStreamHeaders(reqCtx)
			for i := 0; i < 3; i++ {
				require.NoError(t, helper.PingData(reqCtx))
				env.clock.Advance(10 * time.Second)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for user, please retry later"}}}`+"\n\n")
		})

		w := env.sendResponses("sess-hb30-resp", true)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits(), ">=5s 慢失败不在原渠道重试，直接换备用")
		assert.Empty(t, env.takeWaits())

		raw := w.Body.String()
		assert.Contains(t, raw, ": PING\n\n")
		assert.NotContains(t, raw, "gateway_concurrency_limit")
		frames := assertValidSSEFrames(t, raw)
		require.NotEmpty(t, frames)
		for _, f := range frames {
			assert.NotEqual(t, "error", f.event)
		}
		assert.Equal(t, 1, strings.Count(raw, "备用渠道完整回复"), "客户端正文不能重复")
		assert.Equal(t, 1, strings.Count(raw, `"response.completed"`), "客户端只能收到一次完整结束事件")

		// 30s 慢失败后 60s 内本对话降级粘在备用、不再撞主渠道，60s 到期后回主渠道
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
		wInWindow := env.sendResponses("sess-hb30-resp", true)
		require.Equal(t, http.StatusOK, wInWindow.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
		assert.Contains(t, wInWindow.Body.String(), "备用渠道完整回复")

		env.clock.Advance(61 * time.Second)
		wNext := env.sendResponses("sess-hb30-resp", true)
		require.Equal(t, http.StatusOK, wNext.Code)
		assert.Equal(t, []string{"primary"}, env.takeHits())
		assert.Contains(t, wNext.Body.String(), "主渠道回复")
	})

	t.Run("claude", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-hb30-claude", 2, 5, false)
		env.enableAnthropicChannels()
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeClaudeStreamOK(w, "主渠道回复") })
		env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeClaudeStreamOK(w, "备用渠道完整回复") })

		// 建立粘性
		require.Equal(t, http.StatusOK, env.sendClaude("sess-hb30-claude", true).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		env.takeWaits()

		// 主渠道发送 30 秒心跳（假时钟推进）后流内报 gateway_concurrency_limit
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			env.mu.Lock()
			reqCtx := env.lastGinCtx
			env.mu.Unlock()
			helper.SetEventStreamHeaders(reqCtx)
			for i := 0; i < 3; i++ {
				require.NoError(t, helper.PingData(reqCtx))
				env.clock.Advance(10 * time.Second)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "event: error\n"+`data: {"type":"error","error":{"type":"gateway_concurrency_limit","message":"Concurrency limit exceeded for user, please retry later"}}`+"\n\n")
		})

		w := env.sendClaude("sess-hb30-claude", true)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits(), ">=5s 慢失败不在原渠道重试，直接换备用")
		assert.Empty(t, env.takeWaits())

		raw := w.Body.String()
		assert.Contains(t, raw, ": PING\n\n")
		assert.NotContains(t, raw, "gateway_concurrency_limit")
		frames := assertValidSSEFrames(t, raw)
		require.NotEmpty(t, frames)
		for _, f := range frames {
			assert.NotEqual(t, "error", f.event)
		}
		assert.Equal(t, 1, strings.Count(raw, "event: message_start"), "只能有一次 message_start")
		assert.Equal(t, 1, strings.Count(raw, "备用渠道完整回复"), "客户端正文不能重复")
		assert.Equal(t, 1, strings.Count(raw, "event: message_stop"), "只能有一次 message_stop")

		// 30s 慢失败后 60s 内本对话降级粘在备用、不再撞主渠道，60s 到期后回主渠道
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeClaudeStreamOK(w, "主渠道回复") })
		wInWindow := env.sendClaude("sess-hb30-claude", true)
		require.Equal(t, http.StatusOK, wInWindow.Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
		assert.Contains(t, wInWindow.Body.String(), "备用渠道完整回复")

		env.clock.Advance(61 * time.Second)
		wNext := env.sendClaude("sess-hb30-claude", true)
		require.Equal(t, http.StatusOK, wNext.Code)
		assert.Equal(t, []string{"primary"}, env.takeHits())
		assert.Contains(t, wNext.Body.String(), "主渠道回复")
	})
}

// 主渠道心跳后很快遇到第 2 类偶发失败（<5 秒、只写过心跳）：在原渠道重试一次成功，客户端内容不重复。
func TestCooldownPolicyHeartbeatFastFailureRetriesSameChannelWithoutDuplication(t *testing.T) {
	t.Run("responses", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-hbfast-responses", 2, 5, false)
		env.enableTworkResponses()
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道初始回复") })

		require.Equal(t, http.StatusOK, env.sendResponses("sess-hbfast-resp", true).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		env.takeWaits()

		attempt := 0
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			attempt++
			if attempt == 1 {
				env.mu.Lock()
				reqCtx := env.lastGinCtx
				env.mu.Unlock()
				helper.SetEventStreamHeaders(reqCtx)
				require.NoError(t, helper.PingData(reqCtx))
				env.clock.Advance(500 * time.Millisecond)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"transient upstream stream error"}}}`+"\n\n")
				return
			}
			writeResponsesStreamOK(w, "主渠道原渠道重试成功")
		})

		w := env.sendResponses("sess-hbfast-resp", true)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "primary"}, env.takeHits(), "只写过心跳且 <5s 第 2 类快速失败应在原渠道重试一次成功")
		assert.Equal(t, []time.Duration{time.Second}, env.takeWaits())

		raw := w.Body.String()
		assert.Contains(t, raw, ": PING\n\n")
		assert.NotContains(t, raw, "transient upstream stream error")
		frames := assertValidSSEFrames(t, raw)
		require.NotEmpty(t, frames)
		for _, f := range frames {
			assert.NotEqual(t, "error", f.event)
		}
		assert.Equal(t, 1, strings.Count(raw, "主渠道原渠道重试成功"), "原渠道重试成功后内容不能重复")
		assert.Equal(t, 1, strings.Count(raw, `"response.completed"`))
	})

	t.Run("claude", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-hbfast-claude", 2, 5, false)
		env.enableAnthropicChannels()
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeClaudeStreamOK(w, "主渠道初始回复") })

		require.Equal(t, http.StatusOK, env.sendClaude("sess-hbfast-claude", true).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		env.takeWaits()

		attempt := 0
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			attempt++
			if attempt == 1 {
				env.mu.Lock()
				reqCtx := env.lastGinCtx
				env.mu.Unlock()
				helper.SetEventStreamHeaders(reqCtx)
				require.NoError(t, helper.PingData(reqCtx))
				env.clock.Advance(500 * time.Millisecond)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: error\n"+`data: {"type":"error","error":{"type":"api_error","message":"transient claude stream error"}}`+"\n\n")
				return
			}
			writeClaudeStreamOK(w, "主渠道原渠道重试成功")
		})

		w := env.sendClaude("sess-hbfast-claude", true)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "primary"}, env.takeHits(), "只写过心跳且 <5s 第 2 类快速失败应在原渠道重试一次成功")
		assert.Equal(t, []time.Duration{time.Second}, env.takeWaits())

		raw := w.Body.String()
		assert.Contains(t, raw, ": PING\n\n")
		assert.NotContains(t, raw, "transient claude stream error")
		frames := assertValidSSEFrames(t, raw)
		require.NotEmpty(t, frames)
		for _, f := range frames {
			assert.NotEqual(t, "error", f.event)
		}
		assert.Equal(t, 1, strings.Count(raw, "event: message_start"))
		assert.Equal(t, 1, strings.Count(raw, "主渠道原渠道重试成功"), "原渠道重试成功后内容不能重复")
		assert.Equal(t, 1, strings.Count(raw, "event: message_stop"))
	})
}

// 所有渠道都报拥挤：用户收到现有的 upstream_unavailable 终态，渠道不进入冷却、不被禁用。
func TestCooldownPolicyAllChannelsCongestedReturnsUpstreamUnavailableWithoutCoolingOrDisable(t *testing.T) {
	t.Run("non_stream_queue_full", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-all-congested-chat", 2, 5, true)
		withAutoDisable(t)
		congested := func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests, please retry later")
		}
		env.setPrimary(congested)
		env.setBackup(congested)

		for i := 0; i < 2; i++ {
			if i > 0 {
				env.clock.Advance(4 * time.Second)
			}
			w := env.sendChat(fmt.Sprintf("conv-all-congested-%d", i), false)
			assert.Equal(t, http.StatusServiceUnavailable, w.Code)
			assert.Equal(t, "false", w.Header().Get("X-Should-Retry"))
			assert.Contains(t, w.Body.String(), string(types.ErrorCodeUpstreamUnavailable))
			assert.Contains(t, w.Body.String(), service.UpstreamUnavailableMessage)
			assert.NotContains(t, w.Body.String(), "Too many pending requests")
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
		}

		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 2*time.Second, 10*time.Millisecond)
		for _, ch := range env.channels {
			_, cooling := service.GetChannelSoftCooldown(nil, ch.Id, env.modelName)
			assert.False(t, cooling, "全渠道拥挤不得冷却渠道 #%d", ch.Id)
			disabled, err := model.IsChannelModelDisabled(ch.Id, env.modelName)
			require.NoError(t, err)
			assert.False(t, disabled, "全渠道拥挤不得禁用渠道 #%d", ch.Id)
		}
	})

	t.Run("stream_concurrency_limit_after_heartbeat", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-all-congested-stream", 2, 5, true)
		env.enableTworkResponses()
		withAutoDisable(t)
		congestedStream := func(w http.ResponseWriter, _ *http.Request) {
			env.mu.Lock()
			reqCtx := env.lastGinCtx
			env.mu.Unlock()
			helper.SetEventStreamHeaders(reqCtx)
			require.NoError(t, helper.PingData(reqCtx))
			env.clock.Advance(30 * time.Second)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for user, please retry later"}}}`+"\n\n")
		}
		env.setPrimary(congestedStream)
		env.setBackup(congestedStream)

		for i := 0; i < 2; i++ {
			if i > 0 {
				env.clock.Advance(4 * time.Second)
			}
			w := env.sendResponses(fmt.Sprintf("sess-all-congested-%d", i), true)
			require.Equal(t, http.StatusOK, w.Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			raw := w.Body.String()
			assert.Contains(t, raw, ": PING\n\n")
			assert.Contains(t, raw, string(types.ErrorCodeUpstreamUnavailable))
			assert.Contains(t, raw, service.UpstreamUnavailableMessage)
			assert.NotContains(t, raw, "Concurrency limit exceeded")
			frames := assertValidSSEFrames(t, raw)
			require.Len(t, frames, 1)
			assert.Equal(t, "error", frames[0].event)
		}

		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 2*time.Second, 10*time.Millisecond)
		for _, ch := range env.channels {
			_, cooling := service.GetChannelSoftCooldown(nil, ch.Id, env.modelName)
			assert.False(t, cooling, "全渠道拥挤不得冷却渠道 #%d", ch.Id)
			disabled, err := model.IsChannelModelDisabled(ch.Id, env.modelName)
			require.NoError(t, err)
			assert.False(t, disabled, "全渠道拥挤不得禁用渠道 #%d", ch.Id)
		}
	})
}

// 粘性对话遇 30 秒/120 秒排队超限后去备用，60 秒内下一次请求仍走备用、不再撞主渠道，60 秒后回主渠道；同时另一条粘性对话始终走主渠道。
func TestCooldownPolicySlowCongestion30sAnd120sUsesFallbackBindingAndReturnsAfter60s(t *testing.T) {
	for _, waitDur := range []time.Duration{30 * time.Second, 120 * time.Second} {
		t.Run(waitDur.String(), func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-slow-congestion-"+waitDur.String(), 2, 5, false)
			env.enableTworkResponses()
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "备用渠道回复") })

			require.Equal(t, http.StatusOK, env.sendResponses("sess-a", true).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, env.sendResponses("sess-b", true).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// sess-a 在主渠道排队 30s / 120s 后报排队超限
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				env.mu.Lock()
				reqCtx := env.lastGinCtx
				env.mu.Unlock()
				helper.SetEventStreamHeaders(reqCtx)
				require.NoError(t, helper.PingData(reqCtx))
				env.clock.Advance(waitDur)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account, please retry later"}}}`+"\n\n")
			})

			w := env.sendResponses("sess-a", true)
			require.Equal(t, http.StatusOK, w.Code)
			assert.Contains(t, w.Body.String(), "备用渠道回复")
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			assert.Empty(t, env.takeWaits())
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "排队超限不得冷却主渠道")

			// 主渠道恢复后：60 秒内 sess-a 继续走备用、不再撞主渠道，sess-b 始终走主渠道
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
			env.clock.Advance(10 * time.Second)

			wAIn := env.sendResponses("sess-a", true)
			require.Equal(t, http.StatusOK, wAIn.Code)
			assert.Contains(t, wAIn.Body.String(), "备用渠道回复")
			assert.Equal(t, []string{"backup"}, env.takeHits(), "60 秒降级期内 sess-a 应直接走备用")

			wB := env.sendResponses("sess-b", true)
			require.Equal(t, http.StatusOK, wB.Code)
			assert.Contains(t, wB.Body.String(), "主渠道回复")
			assert.Equal(t, []string{"primary"}, env.takeHits(), "另一条粘性对话应始终走主渠道")

			// 满 60 秒后降级绑定到期，sess-a 回到主渠道
			env.clock.Advance(51 * time.Second)
			wAAfter := env.sendResponses("sess-a", true)
			require.Equal(t, http.StatusOK, wAAfter.Code)
			assert.Contains(t, wAAfter.Body.String(), "主渠道回复")
			assert.Equal(t, []string{"primary"}, env.takeHits(), "60 秒降级期到期后应回到主渠道")
		})
	}
}

// 等待 1 秒期间主渠道被禁用或进入冷却，不再请求主渠道，直接换备用。
func TestCooldownPolicySameChannelRetryRechecksChannelAvailabilityAfterWait(t *testing.T) {
	for _, tc := range []struct {
		name       string
		duringWait func(env *cooldownPolicyEnv)
	}{
		{
			name: "model_disabled_during_wait",
			duringWait: func(env *cooldownPolicyEnv) {
				require.NoError(t, model.DB.Create(&model.ChannelModelDisabled{
					ChannelId: env.channels[0].Id,
					Model:     env.modelName,
					Source:    model.DisabledSourceRelay,
					Reason:    "disabled during wait",
				}).Error)
			},
		},
		{
			name: "channel_disabled_during_wait",
			duringWait: func(env *cooldownPolicyEnv) {
				require.NoError(t, model.DB.Model(&model.Channel{}).
					Where("id = ?", env.channels[0].Id).
					Update("status", common.ChannelStatusManuallyDisabled).Error)
				model.InitChannelCache()
			},
		},
		{
			name: "channel_cooled_during_wait",
			duringWait: func(env *cooldownPolicyEnv) {
				service.RecordChannelSoftCooldown(nil, env.channels[0].Id, env.modelName, http.StatusTooManyRequests, "rate_limit_error")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-recheck-"+tc.name, 2, 5, false)
			require.Equal(t, http.StatusOK, env.sendChat("conv-recheck", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			env.takeWaits()

			origWait := sameChannelRetryWait
			sameChannelRetryWait = func(ctx context.Context, d time.Duration) bool {
				env.clock.Advance(d)
				tc.duringWait(env)
				return ctx.Err() == nil
			}
			t.Cleanup(func() { sameChannelRetryWait = origWait })

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				env.clock.Advance(100 * time.Millisecond)
				writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "transient 500")
			})

			w := env.sendChat("conv-recheck", false)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "备用渠道成功")
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits(), "等待期间主渠道不可用后不得再次请求主渠道，应直接换备用")
			adminInfo, useChannel := env.lastLogSnapshot()
			assert.Equal(t, []string{fmt.Sprint(env.channels[0].Id), fmt.Sprint(env.channels[1].Id)}, useChannel)
			if sc, ok := adminInfo["soft_cooldown"].(map[string]interface{}); ok {
				assert.Equal(t, false, sc["same_channel_retried"])
			}
		})
	}
}

// 主渠道真 429、备一 503、备三成功，下一次请求不去备一。
func TestCooldownPolicyThreeChannelsPrimary429Backup1_503Backup2SuccessSkipsBackup1NextTime(t *testing.T) {
	env := newCooldownPolicyEnvWithCount(t, "policy-three-ch", 3, 3, 5, false)

	// 先建立在主渠道的粘性
	require.Equal(t, http.StatusOK, env.sendChat("conv-3ch", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	env.setChannel(0, func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "real 429")
	})
	env.setChannel(1, func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusServiceUnavailable, "server_error", "internal_error", "backup1 503")
	})

	w1 := env.sendChat("conv-3ch", false)
	require.Equal(t, http.StatusOK, w1.Code, w1.Body.String())
	assert.Contains(t, w1.Body.String(), "备用渠道2成功")
	assert.Equal(t, []string{"primary", "backup", "backup2"}, env.takeHits())

	// 下一次请求在降级期内应直接走备三（backup2），不去备一（backup）
	env.clock.Advance(10 * time.Second)
	w2 := env.sendChat("conv-3ch", false)
	require.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "备用渠道2成功")
	assert.Equal(t, []string{"backup2"}, env.takeHits(), "下一次请求应直接走成功的备三，不能再打备一")
}

// 没有粘性的新对话主渠道失败后绑到备用，但降级到期后回到主渠道。
func TestCooldownPolicyNewConversationWithoutAffinityUsesFallbackBindingThenReturnsToPrimary(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-new-conv-fallback", 2, 5, false)

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		env.clock.Advance(100 * time.Millisecond)
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "first turn 500")
	})

	// 首轮无粘性：主渠道失败 -> 换备用成功，写入 60s 降级绑定
	w1 := env.sendChat("conv-brand-new", false)
	require.Equal(t, http.StatusOK, w1.Code)
	assert.Contains(t, w1.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
	assert.Empty(t, env.takeWaits(), "未命中粘性的新对话不做原渠道重试")
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling)

	// 主渠道恢复后：60s 内本对话仍走备用，60s 后回到主渠道
	env.setPrimary(nil)
	env.clock.Advance(10 * time.Second)
	w2 := env.sendChat("conv-brand-new", false)
	require.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"backup"}, env.takeHits())

	env.clock.Advance(51 * time.Second)
	w3 := env.sendChat("conv-brand-new", false)
	require.Equal(t, http.StatusOK, w3.Code)
	assert.Contains(t, w3.Body.String(), "主渠道成功")
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// 429 rate_limit_exceeded 带 "Concurrency limit exceeded for organization"、402 billing_error 带 "Too many pending requests" 走旧规则。
func TestCooldownPolicyFalsePositiveCongestionTextsFollowLegacyRules(t *testing.T) {
	t.Run("429_rate_limit_exceeded_org_concurrency", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-fp-429-org", 2, 5, false)
		require.Equal(t, http.StatusOK, env.sendChat("conv-org", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "Concurrency limit exceeded for organization")
		})
		w := env.sendChat("conv-org", false)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling, "明确真限流码 rate_limit_exceeded 必须走旧规则立即冷却")
	})

	t.Run("402_billing_error_too_many_pending", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-fp-402-pending", 2, 5, true)
		withAutoDisable(t)
		require.Equal(t, http.StatusOK, env.sendChat("conv-402", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusPaymentRequired, "billing_error", "", "Too many pending requests")
		})
		w := env.sendChat("conv-402", false)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling, "402 billing_error 属于硬故障，不能误判成排队，必须立即冷却")
		require.Eventually(t, func() bool {
			disabled, err := model.IsChannelModelDisabled(env.channels[0].Id, env.modelName)
			return err == nil && disabled
		}, 2*time.Second, 10*time.Millisecond)
	})
}

// 两次失败相隔 1 小时且中间无成功会冷却（24 小时保留期）。
func TestCooldownPolicyTwoFailuresOneHourApartCoolChannel(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-1h-apart", 2, 5, false)

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "low traffic 500")
	})
	require.Equal(t, http.StatusOK, env.sendChat("conv-low-1", false).Code)
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling)

	env.clock.Advance(1 * time.Hour)
	require.Equal(t, http.StatusOK, env.sendChat("conv-low-2", false).Code)
	_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.True(t, cooling, "相隔 1 小时无成功再次失败应触发冷却")

	env.takeHits()
	require.Equal(t, http.StatusOK, env.sendChat("conv-low-3", false).Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())
}

// 日志字段：原渠道重试追加进 use_channel（形如 9700,9700,9701）；未冷却的第 1/2 类也输出 admin_info.soft_cooldown。
func TestCooldownPolicyLogsUseChannelAndSoftCooldownAdminInfo(t *testing.T) {
	t.Run("transient_same_channel_retry_then_backup", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-log-transient", 2, 5, false)
		require.Equal(t, http.StatusOK, env.sendChat("conv-log-t", false).Code)
		env.takeHits()

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			env.clock.Advance(100 * time.Millisecond)
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "transient 500")
		})
		w := env.sendChat("conv-log-t", false)
		require.Equal(t, http.StatusOK, w.Code)

		adminInfo, useChannel := env.lastLogSnapshot()
		assert.Equal(t, []string{
			fmt.Sprint(env.channels[0].Id),
			fmt.Sprint(env.channels[0].Id),
			fmt.Sprint(env.channels[1].Id),
		}, useChannel, "原渠道重试必须追加进 use_channel")
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok, "未冷却的第 2 类故障也应输出 admin_info.soft_cooldown")
		assert.Equal(t, false, sc["applied"])
		assert.Equal(t, "transient", sc["reason_class"])
		assert.Equal(t, true, sc["same_channel_retried"])
	})

	t.Run("congestion_direct_failover", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-log-congestion", 2, 5, false)
		require.Equal(t, http.StatusOK, env.sendChat("conv-log-c", false).Code)
		env.takeHits()

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			env.clock.Advance(100 * time.Millisecond)
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests")
		})
		w := env.sendChat("conv-log-c", false)
		require.Equal(t, http.StatusOK, w.Code)

		adminInfo, useChannel := env.lastLogSnapshot()
		assert.Equal(t, []string{
			fmt.Sprint(env.channels[0].Id),
			fmt.Sprint(env.channels[1].Id),
		}, useChannel)
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok, "未冷却的第 1 类排队超限也应输出 admin_info.soft_cooldown")
		assert.Equal(t, false, sc["applied"])
		assert.Equal(t, "congestion", sc["reason_class"])
		assert.Equal(t, false, sc["same_channel_retried"])
	})
}

// 恢复试探时遇到排队超限：不续冷却、不计次、不禁用，其他请求继续绕开，每 30 秒放一个试探。
func TestCooldownPolicyRecoveryProbeCongestionKeepsCooldownWithoutEscalation(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-probe-congestion", 2, 5, true)
	withAutoDisable(t)

	// 先用真 429 让主渠道进入冷却（strikes=1，ProbeAfterExpiry=true）
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "real 429")
	})
	require.Equal(t, http.StatusOK, env.sendChat("conv-cool", false).Code)
	entryBefore, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	require.True(t, cooling)
	require.Equal(t, 1, entryBefore.Strikes)
	env.takeHits()

	// 推进 61 秒冷却到期；主渠道试探时返回排队超限
	env.clock.Advance(61 * time.Second)
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests")
	})
	wProbe := env.sendChat("conv-probe-1", false)
	require.Equal(t, http.StatusOK, wProbe.Code)
	assert.Contains(t, wProbe.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits(), "冷却到期放行一次试探，遇拥挤后换备用成功")

	// 30 秒内其他请求继续绕开主渠道；主渠道未续冷却、未增次数、未禁用
	env.clock.Advance(5 * time.Second)
	wOther := env.sendChat("conv-other-during-lease", false)
	require.Equal(t, http.StatusOK, wOther.Code)
	assert.Equal(t, []string{"backup"}, env.takeHits(), "30 秒试探间隔内其他请求应继续绕开主渠道")
	checkCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
	checkCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	entryAfter, coolingAfter := service.GetChannelSoftCooldown(checkCtx, env.channels[0].Id, env.modelName)
	assert.True(t, coolingAfter)
	assert.Equal(t, entryBefore.ExpiresAt, entryAfter.ExpiresAt, "排队超限不得续冷却")
	assert.Equal(t, 1, entryAfter.Strikes, "排队超限不得增加连续次数")
	require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	disabled, err := model.IsChannelModelDisabled(env.channels[0].Id, env.modelName)
	require.NoError(t, err)
	assert.False(t, disabled, "排队超限不得触发禁用")

	// 再过 26 秒（满 30 秒试探间隔）放行下一次试探；主渠道恢复后成功清掉冷却
	env.clock.Advance(26 * time.Second)
	env.setPrimary(nil)
	wRecover := env.sendChat("conv-probe-2", false)
	require.Equal(t, http.StatusOK, wRecover.Code)
	assert.Contains(t, wRecover.Body.String(), "主渠道成功")
	assert.Equal(t, []string{"primary"}, env.takeHits(), "每 30 秒应放行一次新试探")

	wFinal := env.sendChat("conv-after-recover", false)
	require.Equal(t, http.StatusOK, wFinal.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits(), "试探成功后主渠道恢复正常")
}
