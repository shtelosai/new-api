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
	"github.com/QuantumNous/new-api/setting/model_setting"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/alicebob/miniredis/v2"
	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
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

type controllerRedisCmdHook struct {
	mu          sync.Mutex
	cmds        []string
	cooldownCmd []string
}

func (h *controllerRedisCmdHook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	name := strings.ToLower(cmd.Name())
	var touchesCooldownOrObs bool
	for _, arg := range cmd.Args() {
		s, ok := arg.(string)
		if !ok {
			continue
		}
		if strings.Contains(s, "new-api:channel_soft_cooldown:v1") || strings.Contains(s, "new-api:channel_failure_obs:v1") {
			touchesCooldownOrObs = true
			break
		}
	}
	h.mu.Lock()
	h.cmds = append(h.cmds, name)
	if touchesCooldownOrObs {
		h.cooldownCmd = append(h.cooldownCmd, name)
	}
	h.mu.Unlock()
	return ctx, nil
}
func (h *controllerRedisCmdHook) AfterProcess(ctx context.Context, cmd redis.Cmder) error { return nil }
func (h *controllerRedisCmdHook) BeforeProcessPipeline(ctx context.Context, cmds []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (h *controllerRedisCmdHook) AfterProcessPipeline(ctx context.Context, cmds []redis.Cmder) error {
	return nil
}
func (h *controllerRedisCmdHook) take() []string {
	h.mu.Lock()
	out := append([]string(nil), h.cmds...)
	h.cmds = nil
	h.cooldownCmd = nil
	h.mu.Unlock()
	return out
}
func (h *controllerRedisCmdHook) takeCooldownAndObs() []string {
	h.mu.Lock()
	out := append([]string(nil), h.cooldownCmd...)
	h.cmds = nil
	h.cooldownCmd = nil
	h.mu.Unlock()
	return out
}

func useMiniRedisForCooldownPolicyTest(t *testing.T) (*miniredis.Miniredis, *controllerRedisCmdHook) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	hook := &controllerRedisCmdHook{}
	rdb.AddHook(hook)
	origRDB, origEnabled := common.RDB, common.RedisEnabled
	common.RDB, common.RedisEnabled = rdb, true
	service.ResetSoftCooldownAndAffinityCachesForTest()
	t.Cleanup(func() {
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)
		common.RDB, common.RedisEnabled = origRDB, origEnabled
		service.ResetSoftCooldownAndAffinityCachesForTest()
		_ = rdb.Close()
	})
	return mr, hook
}

type cooldownPolicyEnv struct {
	t         *testing.T
	modelName string
	channels  []*model.Channel
	router    *gin.Engine
	clock     *fakeCooldownClock

	mu             sync.Mutex
	hits           []string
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
		service.ResetSoftCooldownAndAffinityCachesForTest()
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

func writeClaudeOK(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, fmt.Sprintf(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":%q}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":3}}`, text))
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

// a. 主渠道单条 500/连接失败后，别的粘性对话仍走主渠道；本对话写入 60s 降级绑定并在到期后回主渠道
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

			require.Equal(t, http.StatusOK, env.sendChat("conv-a", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, env.sendChat("conv-b", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.setPrimary(tc.fail)
			w := env.sendChat("conv-a", false)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "备用渠道成功")
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

			// 别的粘性对话仍走主渠道；conv-a 在 60s 降级期内走备用、60s 到期后回主渠道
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

// b. 主渠道回 200 后流内 gateway_concurrency_limit（带心跳），该请求换备用渠道成功，别的对话始终走主渠道，连续次数不增加
func TestCooldownPolicyStreamConcurrencyLimitWithHeartbeatKeepsPrimaryAndNoStrikes(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-concurrency-limit", 2, 5, true)
	env.enableTworkResponses()
	withAutoDisable(t)

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
	env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "备用渠道回复") })

	require.Equal(t, http.StatusOK, env.sendResponses("sess-self", true).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendResponses("sess-other", true).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	congested := func(w http.ResponseWriter, _ *http.Request) {
		env.mu.Lock()
		reqCtx := env.lastGinCtx
		env.mu.Unlock()
		helper.SetEventStreamHeaders(reqCtx)
		require.NoError(t, helper.PingData(reqCtx))
		env.clock.Advance(30 * time.Second)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account, please retry later"}}}`+"\n\n")
	}
	env.setPrimary(congested)

	w := env.sendResponses("sess-self", true)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), ": PING\n\n")
	assert.Contains(t, w.Body.String(), "备用渠道回复")
	assert.NotContains(t, w.Body.String(), "gateway_concurrency_limit")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	// 60s 降级期内：sess-self 走备用，sess-other 仍走主渠道
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
	wOther := env.sendResponses("sess-other", true)
	require.Equal(t, http.StatusOK, wOther.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())

	wSelfFallback := env.sendResponses("sess-self", true)
	require.Equal(t, http.StatusOK, wSelfFallback.Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())

	// 连续触发 3 次跨 >3s 的拥挤错误（推进 >100s），主渠道仍不冷却、不累计次数、不禁用
	env.setPrimary(congested)
	for i := 0; i < 3; i++ {
		env.clock.Advance(5 * time.Second)
		wMore := env.sendResponses(fmt.Sprintf("sess-burst-%d", i), true)
		require.Equal(t, http.StatusOK, wMore.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
	}
	require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling)
	disabled, err := model.IsChannelModelDisabled(env.channels[0].Id, env.modelName)
	require.NoError(t, err)
	assert.False(t, disabled)

	// 60s 降级期已过：sess-self 回到主渠道
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
	wSelfNext := env.sendResponses("sess-self", true)
	require.Equal(t, http.StatusOK, wSelfNext.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// c. 429 gateway_queue_full 直接换备用、不冷却主渠道；本对话写 60s 降级绑定并在 60s 后回主渠道；另一条对话始终走主渠道
func TestCooldownPolicyQueueFull429FailsOverWithFallbackBinding(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-queue-full", 2, 5, false)

	require.Equal(t, http.StatusOK, env.sendChat("conv-q", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendChat("conv-other", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests, please retry later")
	})

	w := env.sendChat("conv-q", false)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling)

	env.setPrimary(nil)
	// 另一条对话始终走主渠道；conv-q 在 60s 降级期内走备用、61s 后回主渠道
	require.Equal(t, http.StatusOK, env.sendChat("conv-other", false).Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())

	require.Equal(t, http.StatusOK, env.sendChat("conv-q", false).Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())

	env.clock.Advance(61 * time.Second)
	require.Equal(t, http.StatusOK, env.sendChat("conv-q", false).Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// 1. 粘性对话连续两次、相隔 4 秒的排队失败后，备用成功；61 秒后回主渠道（不得永久粘在备用）；另一条粘性对话始终在主渠道。
func runTwoConsecutiveCongestionsScenario(t *testing.T, env *cooldownPolicyEnv) {
	t.Helper()
	require.Equal(t, http.StatusOK, env.sendChat("conv-a", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendChat("conv-b", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	queueFull := func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests")
	}

	// 第 1 次（t=0s）：主备均排队失败，本次未成功写粘性
	env.setPrimary(queueFull)
	env.setBackup(queueFull)
	w1 := env.sendChat("conv-a", false)
	assert.Equal(t, http.StatusServiceUnavailable, w1.Code)
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	// 第 2 次（t=4s，相隔 4 秒）：主仍排队失败，备用成功 -> 写 60s 降级绑定（不得永久粘在备用）
	env.clock.Advance(4 * time.Second)
	env.setBackup(nil)
	w2 := env.sendChat("conv-a", false)
	require.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	// 主渠道恢复后：60s 内 conv-a 走备用，conv-b 始终走主渠道
	env.setPrimary(nil)
	env.clock.Advance(10 * time.Second)
	require.Equal(t, http.StatusOK, env.sendChat("conv-a", false).Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())
	require.Equal(t, http.StatusOK, env.sendChat("conv-b", false).Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())

	// 距备用成功 61 秒后，conv-a 必须回到主渠道（不得永久粘在备用）
	env.clock.Advance(51 * time.Second)
	wReturn := env.sendChat("conv-a", false)
	require.Equal(t, http.StatusOK, wReturn.Code)
	assert.Contains(t, wReturn.Body.String(), "主渠道成功")
	assert.Equal(t, []string{"primary"}, env.takeHits(), "61 秒后应回主渠道，不能永久粘在备用")
}

func TestCooldownPolicyTwoConsecutiveCongestions4sApartReturnToPrimaryAfter61s(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-2x-congestion-4s", 2, 5, false)
	runTwoConsecutiveCongestionsScenario(t, env)
}

// 2. 主排队 120 秒、备用回复耗时 65 秒，降级期限从备用成功时刻起算，下一次请求仍走备用。
func TestCooldownPolicySlowCongestion120sAndBackup65sKeepsBackupOnNextRequest(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-120s-65s", 2, 5, false)
	env.enableTworkResponses()
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
	env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "备用渠道回复") })

	require.Equal(t, http.StatusOK, env.sendResponses("sess-slow", true).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	// 主渠道排队 120s 报排队超限，备用渠道耗时 65s 成功（超过 60s 冷却时长）
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		env.mu.Lock()
		reqCtx := env.lastGinCtx
		env.mu.Unlock()
		helper.SetEventStreamHeaders(reqCtx)
		require.NoError(t, helper.PingData(reqCtx))
		env.clock.Advance(120 * time.Second)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}}`+"\n\n")
	})
	env.setBackup(func(w http.ResponseWriter, _ *http.Request) {
		env.clock.Advance(65 * time.Second)
		writeResponsesStreamOK(w, "备用渠道慢回复成功")
	})

	w := env.sendResponses("sess-slow", true)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "备用渠道慢回复成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	// 下一次请求在备用成功后 10s 内发出：期限应从备用成功时刻起算 (+60s)，因此仍走备用
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
	env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "备用渠道回复") })
	env.clock.Advance(10 * time.Second)
	wNext := env.sendResponses("sess-slow", true)
	require.Equal(t, http.StatusOK, wNext.Code)
	assert.Contains(t, wNext.Body.String(), "备用渠道回复")
	assert.Equal(t, []string{"backup"}, env.takeHits(), "降级期限从备用成功时刻算起，下一次请求必须仍走备用")

	// 距备用成功 61s 后回到主渠道
	env.clock.Advance(51 * time.Second)
	wAfter := env.sendResponses("sess-slow", true)
	require.Equal(t, http.StatusOK, wAfter.Code)
	assert.Contains(t, wAfter.Body.String(), "主渠道回复")
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// 3. Responses SSE code=requests_limit_exceeded（非 429 状态码）按第 3 类立即冷却。
func TestCooldownPolicyResponsesSSERequestsLimitExceededCoolsImmediately(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-sse-req-limit", 2, 5, false)
	env.enableTworkResponses()
	env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "备用渠道回复") })

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"requests_limit_exceeded","message":"Requests limit exceeded"}}}`+"\n\n")
	})

	w := env.sendResponses("sess-rle", true)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "备用渠道回复")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.True(t, cooling, "明确限流码 requests_limit_exceeded 不论 HTTP 状态码必须立即冷却")

	wOther := env.sendResponses("sess-other", true)
	require.Equal(t, http.StatusOK, wOther.Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())
}

// 4. 每 200ms 一条、成败交替且失败过半：几秒内冷却；同一秒 5 条失败后正常成功：不冷却。
func runCounterMajorityFailAndBurstRecoveryScenario(t *testing.T, newEnv func(prefix string) *cooldownPolicyEnv) {
	t.Helper()

	t.Run("alternating_majority_fail_cools_within_seconds", func(t *testing.T) {
		env := newEnv("policy-counter-majority")
		// 每 200ms 一条，按 F, F, S 交替（2/3 失败），计数始终 > 0，满 3 秒即冷却
		cooledAt := -1
		for i := 0; i < 25; i++ {
			if i > 0 {
				env.clock.Advance(200 * time.Millisecond)
			}
			shouldFail := i%3 != 2
			if shouldFail {
				env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
					writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "flaky 500")
				})
			} else {
				env.setPrimary(nil)
			}
			w := env.sendChat(fmt.Sprintf("conv-alt-%d", i), false)
			require.Equal(t, http.StatusOK, w.Code)
			if _, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName); cooling {
				cooledAt = i
				break
			}
		}
		require.Greater(t, cooledAt, 0, "每 200ms 失败过半应在几秒内冷却主渠道")
		assert.LessOrEqual(t, cooledAt, 18, "应在 3~4 秒内完成冷却")

		env.takeHits()
		require.Equal(t, http.StatusOK, env.sendChat("conv-after-cool", false).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
	})

	t.Run("five_failures_in_one_second_then_successes_do_not_cool", func(t *testing.T) {
		env := newEnv("policy-counter-5-then-ok")
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "burst 500")
		})
		for i := 0; i < 5; i++ {
			if i > 0 {
				env.clock.Advance(150 * time.Millisecond)
			}
			require.Equal(t, http.StatusOK, env.sendChat(fmt.Sprintf("conv-burst-%d", i), false).Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
		}
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling, "同一秒内 5 条失败不冷却")

		// 随后 5 条正常成功把计数减回 0 并删掉记录
		env.setPrimary(nil)
		for i := 0; i < 5; i++ {
			env.clock.Advance(200 * time.Millisecond)
			require.Equal(t, http.StatusOK, env.sendChat(fmt.Sprintf("conv-ok-%d", i), false).Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())
		}

		// 满 3 秒后再偶发 1 次失败：记录已清零，不得冷却
		env.clock.Advance(3 * time.Second)
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "new hiccup")
		})
		require.Equal(t, http.StatusOK, env.sendChat("conv-new-hiccup", false).Code)
		_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling, "5 条失败被后续正常成功抵消后不应冷却")
	})
}

func TestCooldownPolicyCounterMajorityFailCoolsAndFiveFailsThenSuccessesDoNotCool(t *testing.T) {
	runCounterMajorityFailAndBurstRecoveryScenario(t, func(prefix string) *cooldownPolicyEnv {
		return newCooldownPolicyEnv(t, prefix, 2, 5, false)
	})
}

// 5. Redis 熔断后收尾不再访问 Redis（含 Relay 端到端链路与降级绑定收尾）。
func TestCooldownPolicyRedisCircuitOpenSkipsRedisDuringFinish(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-redis-circuit", 2, 5, false)
	mr, hook := useMiniRedisForCooldownPolicyTest(t)

	// 关闭 miniredis 模拟 Redis 宕机
	mr.Close()
	hook.take()

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "500 during redis outage")
	})
	w := env.sendChat("conv-redis-down", false)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	// 首次选路查冷却触发 1 次 Redis 错误打开请求级熔断，后续观察、冷却写入、成功清除及 newFallbackDeadline 均不再访问 Redis
	cmds := hook.takeCooldownAndObs()
	assert.Len(t, cmds, 1, "同一请求冷却/观察链路 Redis 出错一次熔断后不得再重复访问 Redis，实际命令: %v", cmds)
}

// 6. Chat 转 Responses（chat_via_responses.go）的排队超限（type 为空仅带 code）：换备用、不冷却主渠道。
func TestCooldownPolicyChatViaResponsesCongestionFailsOverWithoutCooling(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream_%t", stream), func(t *testing.T) {
			env := newCooldownPolicyEnv(t, fmt.Sprintf("policy-chat-via-resp-%t", stream), 2, 5, false)

			// 仅主渠道启用 Chat -> Responses 转换，备用渠道普通 OpenAI Chat
			globalSettings := model_setting.GetGlobalSettings()
			origPolicy := globalSettings.ChatCompletionsToResponsesPolicy
			globalSettings.ChatCompletionsToResponsesPolicy = model_setting.ChatCompletionsToResponsesPolicy{
				Enabled:       true,
				ChannelIDs:    []int{env.channels[0].Id},
				ModelPatterns: []string{"^" + env.modelName + "$"},
			}
			t.Cleanup(func() { globalSettings.ChatCompletionsToResponsesPolicy = origPolicy })

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				// 模拟上游 Responses 流内 response.failed：error.type 为空，仅带 code=gateway_concurrency_limit
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}}`+"\n\n")
			})
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) {
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, chatOKStream)
					return
				}
				writeOpenAIChatOK(w, "备用渠道成功")
			})

			// 相隔 4 秒触发两次：若误丢排队码会被当第 2 类偶发导致第 2 次冷却；保留排队码则始终不冷却
			for i := 0; i < 2; i++ {
				if i > 0 {
					env.clock.Advance(4 * time.Second)
				}
				w := env.sendChat(fmt.Sprintf("conv-cvr-%d", i), stream)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Contains(t, w.Body.String(), "备用渠道")
				assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			}
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "Chat 转 Responses 的排队超限必须保留 gateway_concurrency_limit 错误码，不得冷却主渠道")
		})
	}
}

// 7. Relay + miniredis 端到端跑一遍 1 和 4（多协程并发失败/成功 -race 用例在 service/channel_failure_observation_test.go，避免触发 logger.go:112 既有无锁 logCount++）。
func TestCooldownPolicyRelayWithMiniRedisEndToEnd(t *testing.T) {
	t.Run("scenario_1_over_miniredis", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-mr-s1", 2, 5, false)
		_, hook := useMiniRedisForCooldownPolicyTest(t)
		runTwoConsecutiveCongestionsScenario(t, env)
		assert.NotEmpty(t, hook.take(), "应实际经过 miniredis 执行冷却与粘性操作")
	})

	t.Run("scenario_4_over_miniredis", func(t *testing.T) {
		var hook *controllerRedisCmdHook
		runCounterMajorityFailAndBurstRecoveryScenario(t, func(prefix string) *cooldownPolicyEnv {
			env := newCooldownPolicyEnv(t, prefix+"-mr", 2, 5, false)
			_, hook = useMiniRedisForCooldownPolicyTest(t)
			return env
		})
		require.NotNil(t, hook)
		assert.NotEmpty(t, hook.takeCooldownAndObs(), "应实际经过 miniredis 执行计数脚本与冷却操作")
	})
}

// 8. 指标与日志字段：未冷却第 1/2 类切换也计入 newapi_channel_soft_failover_total，admin_info.soft_cooldown 含 applied=false 与 reason_class。
func TestCooldownPolicyLogsUseChannelAndSoftCooldownAdminInfoAndMetrics(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		errType    string
		code       string
		wantReason string
	}{
		{name: "congestion", status: http.StatusTooManyRequests, errType: "rate_limit_error", code: "gateway_queue_full", wantReason: "congestion"},
		{name: "transient", status: http.StatusInternalServerError, errType: "server_error", code: "internal_error", wantReason: "transient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-obs-"+tc.name, 2, 5, false)
			outcomeBefore := gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{
				"outcome": service.SoftFailoverOutcomeSameRequestSuccess,
			})

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, tc.status, tc.errType, tc.code, "obs failure")
			})
			// 无既有粘性（AffinityCleared=false），验证仅凭未冷却第 1/2 类切换即可计入指标与日志
			w := env.sendChat("conv-obs-fresh", false)
			require.Equal(t, http.StatusOK, w.Code)

			adminInfo, useChannel := env.lastLogSnapshot()
			assert.Equal(t, []string{fmt.Sprint(env.channels[0].Id), fmt.Sprint(env.channels[1].Id)}, useChannel)
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok, "未冷却的第 1/2 类应输出 admin_info.soft_cooldown")
			assert.Equal(t, false, sc["applied"])
			assert.Equal(t, tc.wantReason, sc["reason_class"])
			assert.NotContains(t, sc, "same_channel_retried")
			assert.Equal(t, outcomeBefore+1, gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{
				"outcome": service.SoftFailoverOutcomeSameRequestSuccess,
			}), "未冷却第 1/2 类换备用成功必须计入 newapi_channel_soft_failover_total")
		})
	}
}

// 持续故障：首次失败 3 秒后又失败即冷却，之后的请求不再打主渠道；期间早先开始的旧请求成功不能清掉记录。
func TestCooldownPolicySustainedFailureCoolsAfterThreeSecondsAndOldSuccessDoesNotClear(t *testing.T) {
	t.Run("old_inflight_success_does_not_clear_failure_observation", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-sustained", 2, 5, false)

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

		oldDone := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			oldDone <- env.sendChat("conv-old", false)
		}()
		<-oldEntered

		modeMu.Lock()
		mode = "fail"
		modeMu.Unlock()
		env.clock.Advance(1 * time.Second)
		w1 := env.sendChat("conv-fail-1", false)
		require.Equal(t, http.StatusOK, w1.Code)
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling)

		// 早先（t=0s）开始的旧请求完成成功，不能减掉 t=1s 的首次失败记录
		env.clock.Advance(1 * time.Second)
		close(releaseOld)
		wOld := <-oldDone
		require.Equal(t, http.StatusOK, wOld.Code)
		env.takeHits()

		// 距 t=1s 满 3 秒再次失败 -> 立即冷却
		env.clock.Advance(2 * time.Second)
		w2 := env.sendChat("conv-fail-2", false)
		require.Equal(t, http.StatusOK, w2.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
		_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling)

		require.Equal(t, http.StatusOK, env.sendChat("conv-new-after-cool", false).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
		require.Equal(t, http.StatusOK, env.sendChat("conv-sticky", false).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
	})

	t.Run("newer_success_after_first_failure_clears_observation", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-sustained-clear", 2, 5, false)

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "hiccup 1")
		})
		require.Equal(t, http.StatusOK, env.sendChat("conv-1", false).Code)
		env.takeHits()

		env.clock.Advance(1 * time.Second)
		env.setPrimary(nil)
		require.Equal(t, http.StatusOK, env.sendChat("conv-ok", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		env.clock.Advance(3 * time.Second)
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "hiccup 2")
		})
		require.Equal(t, http.StatusOK, env.sendChat("conv-2", false).Code)
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling)
	})
}

// 真 429 rate_limit、401/402、配置错误照旧；误判文案按旧规则处理。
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
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.True(t, cooling)

		require.Equal(t, http.StatusOK, env.sendChat("conv-other", false).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())
	})

	for _, tc := range []struct {
		name    string
		status  int
		errType string
		code    string
		msg     string
	}{
		{name: "401_unauthorized", status: http.StatusUnauthorized, errType: "authentication_error", code: "invalid_api_key", msg: "hard failure"},
		{name: "402_payment_required", status: http.StatusPaymentRequired, errType: "billing_error", code: "billing_not_active", msg: "Too many pending requests"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-"+tc.name, 2, 5, true)
			withAutoDisable(t)
			require.Equal(t, http.StatusOK, env.sendChat("conv-hard", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, tc.status, tc.errType, tc.code, tc.msg)
			})
			w := env.sendChat("conv-hard", false)
			require.Equal(t, http.StatusOK, w.Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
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
		assert.True(t, cooling)
	})
}

// 已写出正文后断流不重发，覆盖 Chat、Responses、Claude 三种协议：
// 单次偶发断流不冷却全局渠道且本对话先留在原渠道；10 分钟内同一对话在同一渠道再次偶发断流（期间别对话成功避免全局冷却）后，
// 下一轮避让走备用（记 avoided_channel_id 且不进 skipped_channel_ids）、别的对话仍走原渠道，60 秒后本对话回到原渠道。
func TestCooldownPolicyStreamFailureAfterOutputNeverResends(t *testing.T) {
	protocols := []struct {
		name        string
		setup       func(env *cooldownPolicyEnv)
		writeOK     func(w http.ResponseWriter, text string)
		writeBroken func(w http.ResponseWriter)
		send        func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder
		wantErrText string
	}{
		{
			name:    "chat",
			writeOK: writeOpenAIChatOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
			},
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChat(session, stream)
			},
			wantErrText: "upstream dropped",
		},
		{
			name:    "responses",
			setup:   func(env *cooldownPolicyEnv) { env.enableTworkResponses() },
			writeOK: writeResponsesStreamOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"写了一半\"}\n\n"+
					`data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"upstream dropped"}}}`+"\n\n")
			},
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendResponses(session, true)
			},
			wantErrText: `"type":"error"`,
		},
		{
			name:    "claude",
			setup:   func(env *cooldownPolicyEnv) { env.enableAnthropicChannels() },
			writeOK: writeClaudeStreamOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: message_start\n"+
					`data: {"type":"message_start","message":{"id":"msg_half","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
					"event: content_block_start\n"+
					`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`+"\n\n"+
					"event: content_block_delta\n"+
					`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"写了一半"}}`+"\n\n"+
					"event: error\n"+
					`data: {"type":"error","error":{"type":"api_error","message":"upstream dropped"}}`+"\n\n")
			},
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendClaude(session, true)
			},
			wantErrText: `"type":"error"`,
		},
	}

	for _, tc := range protocols {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-after-output-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			require.Equal(t, http.StatusOK, tc.send(env, "conv-stream", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, tc.send(env, "conv-other", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 第一次偶发断流：本次不重发、不冷却全局渠道，且同一对话先留在原渠道。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			w := tc.send(env, "conv-stream", true)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "已写出内容后本次不得重发")
			assert.Contains(t, w.Body.String(), "写了一半")
			assert.Contains(t, w.Body.String(), tc.wantErrText)
			assert.NotContains(t, w.Body.String(), "[DONE]")

			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "单次偶发断流不得冷却全局渠道")

			// 恢复主渠道：别的对话仍走主渠道（同时抵消全局失败计数），首断对话下一轮也留在原渠道。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			env.clock.Advance(10 * time.Second)
			wOther := tc.send(env, "conv-other", false)
			require.Equal(t, http.StatusOK, wOther.Code, wOther.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits(), "别的对话仍应走主渠道")

			wStay := tc.send(env, "conv-stream", false)
			require.Equal(t, http.StatusOK, wStay.Code, wStay.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits(), "首断后同一对话下一轮应留在原渠道")

			// 10 分钟内同一对话在主渠道再次断流：写避让标记，下一轮走备用并输出 avoided_channel_id。
			env.clock.Advance(10 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			w2 := tc.send(env, "conv-stream", true)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "已写出内容后本次不得重发")
			assert.Contains(t, w2.Body.String(), "写了一半")
			assert.Contains(t, w2.Body.String(), tc.wantErrText)

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			wOther2 := tc.send(env, "conv-other", false)
			require.Equal(t, http.StatusOK, wOther2.Code, wOther2.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits(), "别的对话仍应走主渠道")

			wNext := tc.send(env, "conv-stream", false)
			require.Equal(t, http.StatusOK, wNext.Code, wNext.Body.String())
			assert.Equal(t, []string{"backup"}, env.takeHits(), "窗口内再次断流后同一对话下一轮应避让主渠道走备用")
			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok, "发生避让时应输出 admin_info.soft_cooldown")
			assert.Equal(t, env.channels[0].Id, sc["avoided_channel_id"])
			assert.Empty(t, sc["skipped_channel_ids"], "避让渠道不能写进 skipped_channel_ids")

			// 备用成功后写 60 秒降级绑定：降级期内继续走备用，61 秒后回到主渠道。
			env.clock.Advance(10 * time.Second)
			wStayBackup := tc.send(env, "conv-stream", false)
			require.Equal(t, http.StatusOK, wStayBackup.Code, wStayBackup.Body.String())
			assert.Equal(t, []string{"backup"}, env.takeHits(), "60 秒降级期内应留在备用渠道")

			env.clock.Advance(51 * time.Second)
			wReturn := tc.send(env, "conv-stream", false)
			require.Equal(t, http.StatusOK, wReturn.Code, wReturn.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits(), "60 秒降级到期后应回到主渠道")
		})
	}
}

// 主渠道先发 30 秒心跳再报 gateway_concurrency_limit：换备用成功、流完整不重复；60s 内降级走备用，60s 后回主渠道。覆盖 Responses 与 Claude 双入口。
func TestCooldownPolicyHeartbeat30sConcurrencyLimitFailsOverCleanly(t *testing.T) {
	t.Run("responses", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-hb30-responses", 2, 5, false)
		env.enableTworkResponses()
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
		env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "备用渠道完整回复") })

		require.Equal(t, http.StatusOK, env.sendResponses("sess-hb30-resp", true).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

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
			_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}}`+"\n\n")
		})

		w := env.sendResponses("sess-hb30-resp", true)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

		raw := w.Body.String()
		assert.Contains(t, raw, ": PING\n\n")
		assert.NotContains(t, raw, "gateway_concurrency_limit")
		frames := assertValidSSEFrames(t, raw)
		require.NotEmpty(t, frames)
		for _, f := range frames {
			assert.NotEqual(t, "error", f.event)
		}
		assert.Equal(t, 1, strings.Count(raw, "备用渠道完整回复"))
		assert.Equal(t, 1, strings.Count(raw, `"response.completed"`))

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeResponsesStreamOK(w, "主渠道回复") })
		require.Equal(t, http.StatusOK, env.sendResponses("sess-hb30-resp", true).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())

		env.clock.Advance(61 * time.Second)
		require.Equal(t, http.StatusOK, env.sendResponses("sess-hb30-resp", true).Code)
		assert.Equal(t, []string{"primary"}, env.takeHits())
	})

	t.Run("claude", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-hb30-claude", 2, 5, false)
		env.enableAnthropicChannels()
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeClaudeStreamOK(w, "主渠道回复") })
		env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeClaudeStreamOK(w, "备用渠道完整回复") })

		require.Equal(t, http.StatusOK, env.sendClaude("sess-hb30-claude", true).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		require.Equal(t, http.StatusOK, env.sendClaude("sess-hb30-claude-other", true).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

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
			_, _ = io.WriteString(w, "event: error\n"+`data: {"type":"error","error":{"type":"rate_limit_error","code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}`+"\n\n")
		})

		w := env.sendClaude("sess-hb30-claude", true)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

		raw := w.Body.String()
		assert.Contains(t, raw, ": PING\n\n")
		assert.NotContains(t, raw, "gateway_concurrency_limit")
		frames := assertValidSSEFrames(t, raw)
		require.NotEmpty(t, frames)
		for _, f := range frames {
			assert.NotEqual(t, "error", f.event)
		}
		assert.Equal(t, 1, strings.Count(raw, "event: message_start"))
		assert.Equal(t, 1, strings.Count(raw, "备用渠道完整回复"))
		assert.Equal(t, 1, strings.Count(raw, "event: message_stop"))

		_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
		assert.False(t, cooling, "真实 Claude 排队错误码（type=rate_limit_error, code=gateway_concurrency_limit）不得冷却主渠道")

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeClaudeStreamOK(w, "主渠道回复") })
		require.Equal(t, http.StatusOK, env.sendClaude("sess-hb30-claude-other", true).Code)
		assert.Equal(t, []string{"primary"}, env.takeHits(), "另一条粘性会话仍应留在主渠道")

		require.Equal(t, http.StatusOK, env.sendClaude("sess-hb30-claude", true).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())

		env.clock.Advance(61 * time.Second)
		require.Equal(t, http.StatusOK, env.sendClaude("sess-hb30-claude", true).Code)
		assert.Equal(t, []string{"primary"}, env.takeHits())
	})
}

// 所有渠道都报拥挤：返回 upstream_unavailable，渠道不进入冷却、不被禁用。
func TestCooldownPolicyAllChannelsCongestedReturnsUpstreamUnavailableWithoutCoolingOrDisable(t *testing.T) {
	t.Run("non_stream_queue_full", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-all-congested-chat", 2, 5, true)
		withAutoDisable(t)
		congested := func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests")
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
			assert.False(t, cooling)
			disabled, err := model.IsChannelModelDisabled(ch.Id, env.modelName)
			require.NoError(t, err)
			assert.False(t, disabled)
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
			_, _ = io.WriteString(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}}`+"\n\n")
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
			assert.False(t, cooling)
			disabled, err := model.IsChannelModelDisabled(ch.Id, env.modelName)
			require.NoError(t, err)
			assert.False(t, disabled)
		}
	})
}

// 主渠道真 429、备一 503、备三成功，下一次请求不去备一。
func TestCooldownPolicyThreeChannelsPrimary429Backup1_503Backup2SuccessSkipsBackup1NextTime(t *testing.T) {
	env := newCooldownPolicyEnvWithCount(t, "policy-three-ch", 3, 3, 5, false)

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

	env.clock.Advance(10 * time.Second)
	w2 := env.sendChat("conv-3ch", false)
	require.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "备用渠道2成功")
	assert.Equal(t, []string{"backup2"}, env.takeHits())
}

// 没有粘性的新对话主渠道失败后绑到备用，但降级到期后回到主渠道。
func TestCooldownPolicyNewConversationWithoutAffinityUsesFallbackBindingThenReturnsToPrimary(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-new-conv-fallback", 2, 5, false)

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "first turn 500")
	})

	w1 := env.sendChat("conv-brand-new", false)
	require.Equal(t, http.StatusOK, w1.Code)
	assert.Contains(t, w1.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling)

	env.setPrimary(nil)
	env.clock.Advance(10 * time.Second)
	require.Equal(t, http.StatusOK, env.sendChat("conv-brand-new", false).Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())

	env.clock.Advance(51 * time.Second)
	require.Equal(t, http.StatusOK, env.sendChat("conv-brand-new", false).Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())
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
	assert.True(t, cooling)

	env.takeHits()
	require.Equal(t, http.StatusOK, env.sendChat("conv-low-3", false).Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())
}

// 恢复试探时遇到排队超限：不续冷却、不计次、不禁用，其他请求继续绕开，每 30 秒放一个试探。
func TestCooldownPolicyRecoveryProbeCongestionKeepsCooldownWithoutEscalation(t *testing.T) {
	env := newCooldownPolicyEnv(t, "policy-probe-congestion", 2, 5, true)
	withAutoDisable(t)

	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "real 429")
	})
	require.Equal(t, http.StatusOK, env.sendChat("conv-cool", false).Code)
	entryBefore, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	require.True(t, cooling)
	require.Equal(t, 1, entryBefore.Strikes)
	env.takeHits()

	env.clock.Advance(61 * time.Second)
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_queue_full", "Too many pending requests")
	})
	wProbe := env.sendChat("conv-probe-1", false)
	require.Equal(t, http.StatusOK, wProbe.Code)
	assert.Contains(t, wProbe.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

	env.clock.Advance(5 * time.Second)
	require.Equal(t, http.StatusOK, env.sendChat("conv-other-during-lease", false).Code)
	assert.Equal(t, []string{"backup"}, env.takeHits())
	checkCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
	checkCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	entryAfter, coolingAfter := service.GetChannelSoftCooldown(checkCtx, env.channels[0].Id, env.modelName)
	assert.True(t, coolingAfter)
	assert.Equal(t, entryBefore.ExpiresAt, entryAfter.ExpiresAt)
	assert.Equal(t, 1, entryAfter.Strikes)
	require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	disabled, err := model.IsChannelModelDisabled(env.channels[0].Id, env.modelName)
	require.NoError(t, err)
	assert.False(t, disabled)

	env.clock.Advance(26 * time.Second)
	env.setPrimary(nil)
	wRecover := env.sendChat("conv-probe-2", false)
	require.Equal(t, http.StatusOK, wRecover.Code)
	assert.Contains(t, wRecover.Body.String(), "主渠道成功")
	assert.Equal(t, []string{"primary"}, env.takeHits())

	wFinal := env.sendChat("conv-after-recover", false)
	require.Equal(t, http.StatusOK, wFinal.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// 1. 真实 Claude 报文（type=rate_limit_error, code=gateway_concurrency_limit）覆盖非流式 200/429 与 Chat 转 Claude 流式/非流式：
// 换备用成功、主渠道不冷却、另一条粘性会话仍在主渠道。
func TestCooldownPolicyClaudeRealErrorCodeCongestionAllPaths(t *testing.T) {
	const realClaudeCongestionJSON = `{"type":"error","error":{"type":"rate_limit_error","code":"gateway_concurrency_limit","message":"Concurrency limit exceeded for account"}}`

	type testCase struct {
		name         string
		viaChat      bool
		stream       bool
		primaryError func(w http.ResponseWriter)
	}
	cases := []testCase{
		{
			name:   "claude_non_stream_http200",
			stream: false,
			primaryError: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, realClaudeCongestionJSON)
			},
		},
		{
			name:   "claude_non_stream_http429",
			stream: false,
			primaryError: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, realClaudeCongestionJSON)
			},
		},
		{
			name:    "chat_to_claude_stream",
			viaChat: true,
			stream:  true,
			primaryError: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: error\n"+"data: "+realClaudeCongestionJSON+"\n\n")
			},
		},
		{
			name:    "chat_to_claude_non_stream_http200",
			viaChat: true,
			stream:  false,
			primaryError: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, realClaudeCongestionJSON)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-claude-real-"+tc.name, 2, 5, false)
			env.enableAnthropicChannels()
			writeOK := func(w http.ResponseWriter, text string) {
				if tc.stream {
					writeClaudeStreamOK(w, text)
				} else {
					writeClaudeOK(w, text)
				}
			}
			send := func(session string) *httptest.ResponseRecorder {
				if tc.viaChat {
					return env.sendChat(session, tc.stream)
				}
				return env.sendClaude(session, tc.stream)
			}

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { writeOK(w, "备用渠道回复") })

			require.Equal(t, http.StatusOK, send("conv-a").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, send("conv-b").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.primaryError(w) })
			w := send("conv-a")
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "备用渠道回复")
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "真实 Claude 排队错误码不得冷却主渠道")

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, send("conv-b").Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "另一条会话仍应留在主渠道")

			require.Equal(t, http.StatusOK, send("conv-a").Code)
			assert.Equal(t, []string{"backup"}, env.takeHits(), "受影响会话 60s 内降级走备用")

			env.clock.Advance(61 * time.Second)
			require.Equal(t, http.StatusOK, send("conv-a").Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "降级到期后应回到主渠道")
		})
	}
}

// 3. 主排队 + 备一真 429（60s 冷却）+ 备二 65 秒成功后：备一冷却已过期，但主渠道为 UncooledFallback，
// 降级期限须按备二成功时刻 + 60s 计算，不被已过期的备一拉短；下一轮仍走备二，61 秒后回主渠道。
func TestCooldownPolicyPrimaryCongestionBackup1RateLimitBackup2Slow65sKeepsBackup2(t *testing.T) {
	env := newCooldownPolicyEnvWithCount(t, "policy-uncooled-not-shortened", 3, 3, 5, false)

	require.Equal(t, http.StatusOK, env.sendChat("conv-3ch-slow", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	env.setChannel(0, func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_concurrency_limit", "Concurrency limit exceeded for account")
	})
	env.setChannel(1, func(w http.ResponseWriter, _ *http.Request) {
		writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "real 429 on backup1")
	})
	env.setChannel(2, func(w http.ResponseWriter, _ *http.Request) {
		env.clock.Advance(65 * time.Second)
		writeOpenAIChatOK(w, "备用渠道2慢回复成功")
	})

	w := env.sendChat("conv-3ch-slow", false)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), "备用渠道2慢回复成功")
	assert.Equal(t, []string{"primary", "backup", "backup2"}, env.takeHits())

	// 恢复全部渠道：备一 60s 冷却在备二耗时 65s 期间已过期，但主渠道是 UncooledFallback，下一轮仍应走备二
	env.setChannel(0, nil)
	env.setChannel(1, nil)
	env.setChannel(2, nil)
	env.clock.Advance(5 * time.Second)
	require.Equal(t, http.StatusOK, env.sendChat("conv-3ch-slow", false).Code)
	assert.Equal(t, []string{"backup2"}, env.takeHits(), "候选里有 UncooledFallback 高优先级渠道时，期限不得被已过期候选拉短")

	env.clock.Advance(56 * time.Second)
	require.Equal(t, http.StatusOK, env.sendChat("conv-3ch-slow", false).Code)
	assert.Equal(t, []string{"primary"}, env.takeHits(), "61 秒降级到期后应回到主渠道")
}

// 4. Redis 瞬断（写冷却出错或已熔断）后在收尾前恢复：仍记入降级候选并按熔断兜底时长写降级绑定，61 秒后回主，不得永久粘死备用。
func TestCooldownPolicyRedisBlipDuringCooldownWriteStillUsesFallbackAndReturnsAfter61s(t *testing.T) {
	t.Run("blip_during_cooldown_write", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-redis-blip-write", 2, 5, false)
		mr, _ := useMiniRedisForCooldownPolicyTest(t)

		require.Equal(t, http.StatusOK, env.sendChat("conv-redis-blip", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		// 模拟选路拿到原粘性后 Redis 瞬断导致写冷却失败，备用成功前 Redis 恢复。
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			mr.SetError("ERR transient redis outage")
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "real 429 during redis blip")
		})
		env.setBackup(func(w http.ResponseWriter, _ *http.Request) {
			mr.SetError("")
			writeOpenAIChatOK(w, "备用渠道成功")
		})

		w := env.sendChat("conv-redis-blip", false)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

		env.setPrimary(nil)
		env.setBackup(nil)
		env.clock.Advance(10 * time.Second)
		require.Equal(t, http.StatusOK, env.sendChat("conv-redis-blip", false).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())

		env.clock.Advance(51 * time.Second)
		require.Equal(t, http.StatusOK, env.sendChat("conv-redis-blip", false).Code)
		assert.Equal(t, []string{"primary"}, env.takeHits(), "Redis 写冷却瞬断恢复后降级绑定应在 61 秒后到期回主渠道")
	})

	t.Run("circuit_already_open_before_cooldown_write", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "policy-redis-blip-circuit", 2, 5, false)
		mr, _ := useMiniRedisForCooldownPolicyTest(t)

		// 新会话在选路查冷却阶段即触发 Redis 熔断，写冷却时提前返回，备用成功前 Redis 恢复。
		mr.SetError("ERR transient redis outage")
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "real 429 while circuit open")
		})
		env.setBackup(func(w http.ResponseWriter, _ *http.Request) {
			mr.SetError("")
			writeOpenAIChatOK(w, "备用渠道成功")
		})

		w := env.sendChat("conv-redis-circuit-new", false)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Equal(t, []string{"primary", "backup"}, env.takeHits())

		env.setPrimary(nil)
		env.setBackup(nil)
		env.clock.Advance(10 * time.Second)
		require.Equal(t, http.StatusOK, env.sendChat("conv-redis-circuit-new", false).Code)
		assert.Equal(t, []string{"backup"}, env.takeHits())

		env.clock.Advance(51 * time.Second)
		require.Equal(t, http.StatusOK, env.sendChat("conv-redis-circuit-new", false).Code)
		assert.Equal(t, []string{"primary"}, env.takeHits(), "已熔断时漏记候选会导致普通绑定粘死在备用，61 秒后应回到主渠道")
	})
}

// 5. 旧观察记录跨冷却：先偶发 500 留下观察记录，1 秒后真 429 触发 60 秒冷却；冷却到期恢复后再遇单条 500，不得借旧记录立刻再冷却。
func TestCooldownPolicyCooldownClearsStaleFailureObservationAcrossRecovery(t *testing.T) {
	for _, useRedis := range []bool{false, true} {
		name := "memory"
		if useRedis {
			name = "redis"
		}
		t.Run(name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "policy-obs-clear-"+name, 2, 5, false)
			if useRedis {
				_, _ = useMiniRedisForCooldownPolicyTest(t)
			}

			// t=0 与 t=200ms: 两次偶发 500 留下 count=2 的观察记录，不冷却
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "first transient 500")
			})
			require.Equal(t, http.StatusOK, env.sendChat("conv-1a", false).Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			env.clock.Advance(200 * time.Millisecond)
			require.Equal(t, http.StatusOK, env.sendChat("conv-1b", false).Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling)

			// t=1s: 真 429 -> 写入 60 秒冷却（应同步清掉 t=0 的旧观察记录）
			env.clock.Advance(800 * time.Millisecond)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "real 429")
			})
			require.Equal(t, http.StatusOK, env.sendChat("conv-2", false).Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling)

			// t=65s: 冷却到期恢复，试探先成功一次（或恢复后遇到单条偶发 500）——这里直接试恢复后的单条偶发 500：
			// 先用一次成功完成恢复确认，或直接走正常请求（因试探中失败走旧冷却，先放一次试探成功完成恢复）
			env.clock.Advance(64 * time.Second)
			env.setPrimary(nil)
			require.Equal(t, http.StatusOK, env.sendChat("conv-recover", false).Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling)

			// t=66s: 恢复后首条偶发 500：旧观察记录已在写冷却时删除，不得立即再冷却
			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, http.StatusInternalServerError, "server_error", "internal_error", "post-recovery single 500")
			})
			require.Equal(t, http.StatusOK, env.sendChat("conv-post-500", false).Code)
			assert.Equal(t, []string{"primary", "backup"}, env.takeHits())
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "写入冷却时应删掉旧观察记录，恢复后单条 500 不得立刻再冷却")

			env.setPrimary(nil)
			require.Equal(t, http.StatusOK, env.sendChat("conv-fresh", false).Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())
		})
	}
}
