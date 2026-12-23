package controller

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 2026-10-23 负责人确认的换渠道规则：任何渠道故障都换、先冷却再升级禁用、渠道都失败才回统一繁忙提示。

type upstreamReply struct {
	status int
	stream bool
	body   string
	// broken：读完 body 后连接异常中断（不是正常结束）。
	broken bool
}

type brokenReader struct{ data io.Reader }

func (r *brokenReader) Read(p []byte) (int, error) {
	n, err := r.data.Read(p)
	if err == io.EOF {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

const chatOKBody = `{"id":"chatcmpl-ok","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"备用渠道成功"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`

const chatOKStream = "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"备用渠道\"}}]}\n\n" +
	"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"成功\"},\"finish_reason\":\"stop\"}]}\n\n" +
	"data: [DONE]\n\n"

func useOpenAIChannels(t *testing.T, channels []*model.Channel, autoBan bool) {
	t.Helper()
	ban := 0
	if autoBan {
		ban = 1
	}
	for _, channel := range channels {
		channel.Type = constant.ChannelTypeOpenAI
		channel.AutoBan = &ban
		require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", channel.Id).Updates(map[string]any{"type": constant.ChannelTypeOpenAI, "auto_ban": ban}).Error)
	}
	model.InitChannelCache()
}

func withAutoDisable(t *testing.T) {
	t.Helper()
	require.NoError(t, model.DB.AutoMigrate(&model.ChannelModelHealth{}))
	original := common.AutomaticDisableChannelEnabled
	common.AutomaticDisableChannelEnabled = true
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalModelDisable := healthSetting.ModelLevelAutoDisableEnabled
	healthSetting.ModelLevelAutoDisableEnabled = true
	t.Cleanup(func() {
		common.AutomaticDisableChannelEnabled = original
		healthSetting.ModelLevelAutoDisableEnabled = originalModelDisable
	})
}

// runOpenAIRelay 按渠道域名给出上游回复，返回客户端收到的响应与依次访问的渠道域名。
func runOpenAIRelay(t *testing.T, modelName string, firstChannel *model.Channel, stream bool, reply func(host string) upstreamReply) (*httptest.ResponseRecorder, []string) {
	t.Helper()
	return runRelayAgainstOpenAIChannels(t, types.RelayFormatOpenAI, modelName, firstChannel, stream, reply)
}

// runRelayAgainstOpenAIChannels 客户端按给定协议（OpenAI 或 Claude）请求，渠道都是 OpenAI 上游。
func runRelayAgainstOpenAIChannels(t *testing.T, format types.RelayFormat, modelName string, firstChannel *model.Channel, stream bool, reply func(host string) upstreamReply) (*httptest.ResponseRecorder, []string) {
	t.Helper()
	previousTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = previousTimeout })
	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	originalTransport := httpClient.Transport
	var hosts []string
	httpClient.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		hosts = append(hosts, req.URL.Host)
		r := reply(req.URL.Host)
		contentType := "application/json"
		if r.stream {
			contentType = "text/event-stream"
		}
		var body io.Reader = strings.NewReader(r.body)
		if r.broken {
			body = &brokenReader{data: body}
		}
		return &http.Response{StatusCode: r.status, Header: http.Header{"Content-Type": []string{contentType}}, Body: io.NopCloser(body), Request: req}, nil
	})
	t.Cleanup(func() { httpClient.Transport = originalTransport })

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	path, body := "/v1/chat/completions", fmt.Sprintf(`{"model":"%s","stream":%t,"messages":[{"role":"user","content":"hello"}]}`, modelName, stream)
	if format == types.RelayFormatClaude {
		path, body = "/v1/messages", fmt.Sprintf(`{"model":"%s","stream":%t,"max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`, modelName, stream)
	}
	c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
	require.Nil(t, middleware.SetupContextForSelectedChannel(c, firstChannel, modelName))
	Relay(c, format)
	return w, hosts
}

func TestRelayRetriesAnyChannelFailureAndCoolsItForChatCompletions(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("chat-any-failure")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	reply := func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusBadGateway, body: `{"error":{"message":"The upstream service could not complete the request.","type":"upstream_error"}}`}
		}
		return upstreamReply{status: http.StatusOK, body: chatOKBody}
	}

	w, hosts := runOpenAIRelay(t, modelName, channels[0], false, reply)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts)
	// 单条偶发 502 只记首次失败时间，不立即冷却。
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling)

	// 距首次失败 >=3 秒再次失败：确认持续故障并冷却，其他用户绕开它。
	clock.Advance(3 * time.Second)
	w2, hosts2 := runOpenAIRelay(t, modelName, channels[0], false, reply)
	assert.Equal(t, http.StatusOK, w2.Code)
	assert.Contains(t, w2.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts2)
	_, cooling = service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
}

func TestRelayRetriesHTTP200ErrorBody(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-200-error")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	w, hosts := runOpenAIRelay(t, modelName, channels[0], false, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusOK, body: `{"error":{"message":"upstream exploded","type":"server_error"}}`}
		}
		return upstreamReply{status: http.StatusOK, body: chatOKBody}
	})

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "备用渠道成功")
	assert.Len(t, hosts, 2)
}

func TestRelayRetriesChatStreamWhoseFirstChunkIsAnError(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-first-error")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	w, hosts := runOpenAIRelay(t, modelName, channels[0], true, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusOK, stream: true, body: "data: {\"error\":{\"message\":\"upstream overloaded\",\"type\":\"server_error\"}}\n\n"}
		}
		return upstreamReply{status: http.StatusOK, stream: true, body: chatOKStream}
	})

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts)
	assert.Contains(t, w.Body.String(), "备用渠道")
	assert.NotContains(t, w.Body.String(), "upstream overloaded")
}

func TestRelayCoolsChannelWhenChatStreamFailsAfterOutput(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-late-error")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	partial := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n" +
		"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n"

	w, hosts := runOpenAIRelay(t, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: partial}
	})

	// 已写出正文不能重来，只试一个渠道；单次偶发断流只记计数不立即冷却。客户端收到错误帧而不是成功收尾，才会续写。
	assert.Equal(t, []string{"channel-9700.test"}, hosts)
	assert.Contains(t, w.Body.String(), "写了一半")
	assert.Contains(t, w.Body.String(), "upstream dropped")
	assert.NotContains(t, w.Body.String(), "[DONE]")
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling)

	// 距首次失败 >=3 秒再次断流：确认持续故障并冷却渠道。
	clock.Advance(3 * time.Second)
	_, hosts2 := runOpenAIRelay(t, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: partial}
	})
	assert.Equal(t, []string{"channel-9700.test"}, hosts2)
	_, cooling = service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
}

func TestRelayAllChannelsFailReturnsFriendlyBusyWithoutClientRetry(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-all-fail")
	channels := setupRelaySoftCooldownChannels(t, modelName, 3, 3, 5)

	w, attempts, _ := runClaudeRelayWithStatuses(t, modelName, channels[0], []int{http.StatusInternalServerError})

	assert.Equal(t, 3, attempts)
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Equal(t, "false", w.Header().Get("X-Should-Retry"))
	// Claude 回包的 type 也是 upstream_unavailable，旧客户端与下一级网关都能识别。
	assert.Contains(t, w.Body.String(), `"type":"upstream_unavailable"`)
	assert.Contains(t, w.Body.String(), service.UpstreamUnavailableMessage)
	assert.NotContains(t, w.Body.String(), "upstream internal failure")
}

func TestRelaySkipsChannelWithBrokenSetupAndTriesNext(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-setup-broken")
	channels := setupRelaySoftCooldownChannels(t, modelName, 3, 3, 5)
	useOpenAIChannels(t, channels, false)
	// 第二个渠道没有可用密钥：跳过它，健康的第三个渠道照样试。
	var broken model.Channel
	require.NoError(t, model.DB.First(&broken, channels[1].Id).Error)
	broken.Key = ""
	broken.ChannelInfo.IsMultiKey = true
	require.NoError(t, model.DB.Save(&broken).Error)
	model.InitChannelCache()

	w, hosts := runOpenAIRelay(t, modelName, channels[0], false, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusBadGateway, body: `{"error":{"message":"bad gateway","type":"upstream_error"}}`}
		}
		return upstreamReply{status: http.StatusOK, body: chatOKBody}
	})

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []string{"channel-9700.test", "channel-9702.test"}, hosts)
}

func TestRelayHardChannelFailureDisablesModelImmediately(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-hard-failure")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, true)
	withAutoDisable(t)

	w, hosts := runOpenAIRelay(t, modelName, channels[0], false, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusNotFound, body: fmt.Sprintf(`{"error":{"message":"Model \"%s\" is not available for this group","type":"new_api_error","code":"model_not_found"}}`, modelName)}
		}
		return upstreamReply{status: http.StatusOK, body: chatOKBody}
	})

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Len(t, hosts, 2)
	require.Eventually(t, func() bool {
		disabled, err := model.IsChannelModelDisabled(channels[0].Id, modelName)
		return err == nil && disabled
	}, 2*time.Second, 10*time.Millisecond)
}

func TestShouldDisableAfterRelayFailureEscalatesOnlyAfterRepeatedCooldowns(t *testing.T) {
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalSetting := *healthSetting
	original := common.AutomaticDisableChannelEnabled
	t.Cleanup(func() {
		*healthSetting = originalSetting
		common.AutomaticDisableChannelEnabled = original
	})
	healthSetting.SoftFailureCooldownEnabled = true
	common.AutomaticDisableChannelEnabled = true
	serverErr := types.WithOpenAIError(types.OpenAIError{Message: "internal error", Type: "server_error"}, http.StatusInternalServerError)
	authErr := types.WithOpenAIError(types.OpenAIError{Message: "invalid api key", Type: "authentication_error", Code: "invalid_api_key"}, http.StatusUnauthorized)
	requestErr := types.WithOpenAIError(types.OpenAIError{Message: "prompt is too long", Type: "invalid_request_error"}, http.StatusBadRequest)
	c := newRetryTestContext()

	// 一次 500 只冷却，不禁用；连续冷却 3 次才禁用。
	assert.False(t, shouldDisableAfterRelayFailure(c, serverErr, 1))
	assert.False(t, shouldDisableAfterRelayFailure(c, serverErr, 2))
	assert.True(t, shouldDisableAfterRelayFailure(c, serverErr, 3))
	// 明确坏掉的直接禁用；请求本身的问题从不禁用渠道。
	assert.True(t, shouldDisableAfterRelayFailure(c, authErr, 1))
	assert.False(t, shouldDisableAfterRelayFailure(c, requestErr, 5))
}

// 上一次尝试留下的流闸门标记不能影响这次：这次已写出正文就不能再换渠道。
func TestRelayOutputCommittedOnlyLooksAtCurrentAttempt(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	_, _ = c.Writer.Write([]byte(": PING\n\n"))
	common.SetContextKey(c, constant.ContextKeyOpenAIStreamGateActive, true)
	common.SetContextKey(c, constant.ContextKeyOpenAIStreamCommitted, false)
	assert.False(t, relayOutputCommitted(c))

	resetAttemptStreamState(c)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamGateActive, true)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamCommitted, true)
	assert.True(t, relayOutputCommitted(c))
}

func TestRelayRetriesChatStreamWhenErrorFollowsRoleOnlyChunk(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-role-then-error")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	roleThenError := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n" +
		"data: {\"error\":{\"message\":\"upstream overloaded\",\"type\":\"server_error\"}}\n\n"

	w, hosts := runOpenAIRelay(t, modelName, channels[0], true, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusOK, stream: true, body: roleThenError}
		}
		return upstreamReply{status: http.StatusOK, stream: true, body: chatOKStream}
	})

	// 只有角色、没有正文的首段不算已回复，照样换渠道。
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts)
	assert.Contains(t, w.Body.String(), "备用渠道")
	assert.NotContains(t, w.Body.String(), "upstream overloaded")
}

func TestRelaySkippedBrokenChannelDoesNotConsumeAttemptBudget(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-skip-budget")
	// RetryTimes=1：普通故障最多试 2 个渠道；配置出错跳过的那个不算。
	channels := setupRelaySoftCooldownChannels(t, modelName, 3, 1, 5)
	useOpenAIChannels(t, channels, false)
	var broken model.Channel
	require.NoError(t, model.DB.First(&broken, channels[1].Id).Error)
	broken.Key = ""
	broken.ChannelInfo.IsMultiKey = true
	require.NoError(t, model.DB.Save(&broken).Error)
	model.InitChannelCache()

	w, hosts := runOpenAIRelay(t, modelName, channels[0], false, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusBadGateway, body: `{"error":{"message":"bad gateway","type":"upstream_error"}}`}
		}
		return upstreamReply{status: http.StatusOK, body: chatOKBody}
	})

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []string{"channel-9700.test", "channel-9702.test"}, hosts)
}

func TestRelayDoesNotRetryUserCausedErrorWrappedAsServerError(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-user-error-500")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	w, hosts := runOpenAIRelay(t, modelName, channels[0], false, func(string) upstreamReply {
		return upstreamReply{status: http.StatusInternalServerError, body: `{"error":{"message":"messages: tool_use ids must be unique","type":"invalid_request_error"}}`}
	})

	// 请求本身不合法：换渠道也一样，不换，原样告诉用户。
	assert.Equal(t, []string{"channel-9700.test"}, hosts)
	assert.Contains(t, w.Body.String(), "tool_use ids must be unique")
}

func TestRelayRetriesChatStreamBrokenBeforeOutput(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-broken-early")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	roleOnly := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n"

	w, hosts := runOpenAIRelay(t, modelName, channels[0], true, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusOK, stream: true, body: roleOnly, broken: true}
		}
		return upstreamReply{status: http.StatusOK, stream: true, body: chatOKStream}
	})

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts)
	assert.Contains(t, w.Body.String(), "备用渠道")
}

func TestRelayDoesNotFinishChatStreamBrokenAfterOutput(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-broken-late")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	partial := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"又一段\"}}]}\n\n"

	w, hosts := runOpenAIRelay(t, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: partial, broken: true}
	})

	// 出过正文才断：不重来、不补成功收尾，客户端按断流续写；单次断流不立即冷却，>=3 秒再次断流才冷却。
	assert.Equal(t, []string{"channel-9700.test"}, hosts)
	assert.Contains(t, w.Body.String(), "写了一半")
	assert.NotContains(t, w.Body.String(), "[DONE]")
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling)

	clock.Advance(3 * time.Second)
	_, hosts2 := runOpenAIRelay(t, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: partial, broken: true}
	})
	assert.Equal(t, []string{"channel-9700.test"}, hosts2)
	_, cooling = service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
}

func TestRelayTreatsChatStreamWithoutFinishAsBroken(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-no-finish")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	// 上游正常断开，但既没有 finish_reason 也没有 [DONE]。
	noFinish := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"最后一段\"}}]}\n\n"

	w, hosts := runOpenAIRelay(t, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: noFinish}
	})

	assert.Equal(t, []string{"channel-9700.test"}, hosts)
	// 最后一段照样发出去，接着是客户端认得的断流错误帧，没有成功收尾；单次断流不立即冷却，>=3 秒再次断流才冷却。
	assert.Contains(t, w.Body.String(), "最后一段")
	assert.Contains(t, w.Body.String(), "upstream_stream_error")
	assert.NotContains(t, w.Body.String(), "[DONE]")
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling)

	clock.Advance(3 * time.Second)
	_, hosts2 := runOpenAIRelay(t, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: noFinish}
	})
	assert.Equal(t, []string{"channel-9700.test"}, hosts2)
	_, cooling = service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
}

func TestRelaySendsLastChunkBeforeInterruptionWhenStreamBreaksAfterOutput(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-tail")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	twoChunks := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"A段\"}}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"B段\"}}]}\n\n"

	w, _ := runOpenAIRelay(t, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: twoChunks, broken: true}
	})

	body := w.Body.String()
	require.Contains(t, body, "A段")
	require.Contains(t, body, "B段")
	assert.Less(t, strings.Index(body, "B段"), strings.Index(body, "upstream_stream_error"))
}

func TestRelayRetriesChatStreamWhoseFirstChunkIsUnparsable(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("chat-stream-garbage")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	w, hosts := runOpenAIRelay(t, modelName, channels[0], true, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusOK, stream: true, body: "data: <html>502 Bad Gateway</html>\n\n"}
		}
		return upstreamReply{status: http.StatusOK, stream: true, body: chatOKStream}
	})

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts)
	assert.Contains(t, w.Body.String(), "备用渠道")
	assert.NotContains(t, w.Body.String(), "<html>")
}

func TestRelayClaudeClientNeverSeesSuccessEndBeforeInterruption(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-over-chat-usage-tail")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	// 正文 → 只有用量的分段 → 正常断开但没有结束标记。
	tail := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\n"

	w, hosts := runRelayAgainstOpenAIChannels(t, types.RelayFormatClaude, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: tail}
	})

	body := w.Body.String()
	assert.Equal(t, []string{"channel-9700.test"}, hosts)
	assert.Contains(t, body, "写了一半")
	assert.Contains(t, body, "upstream_stream_error")
	assert.NotContains(t, body, "message_stop", "断流前不能先给出正常结束")
}

func TestRelayClaudeClientUsageChunkThenErrorDoesNotEndSuccessfully(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-over-chat-usage-then-error")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	stream := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\n" +
		"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n"

	w, _ := runRelayAgainstOpenAIChannels(t, types.RelayFormatClaude, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: stream}
	})

	assert.Contains(t, w.Body.String(), "写了一半")
	assert.NotContains(t, w.Body.String(), "message_stop", "上游报错前不能先给出正常结束")
}

func TestRelayKeepsTailContentWithFinishReasonWhenStreamBreaks(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-over-chat-tail-finish")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)
	stream := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"A段\"}}]}\n\n" +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"B段\"},\"finish_reason\":\"stop\"}]}\n\n"

	w, _ := runRelayAgainstOpenAIChannels(t, types.RelayFormatClaude, modelName, channels[0], true, func(string) upstreamReply {
		return upstreamReply{status: http.StatusOK, stream: true, body: stream, broken: true}
	})

	body := w.Body.String()
	assert.Contains(t, body, "B段")
	assert.Contains(t, body, "upstream_stream_error")
	assert.NotContains(t, body, "message_stop")
}

func TestRelayClaudeClientMidStreamUsageDoesNotEndEarly(t *testing.T) {
	chunk := func(body string) string { return "data: " + body + "\n\n" }
	usageOnly := chunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	content := func(text string) string {
		return chunk(fmt.Sprintf(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"%s"}}]}`, text))
	}
	for _, tc := range []struct {
		name, stream string
		wantDone     bool
	}{
		// 正文 → 用量 → 空增量 → 上游报错：报错前不能出现正常结束。
		{name: "usage-empty-error", stream: content("A段") + usageOnly + chunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{}}]}`) +
			chunk(`{"error":{"message":"upstream dropped","type":"server_error"}}`)},
		// 正文 → 中途用量 → 正文 → 结束：后一段正文不能因为中途用量被丢，最后要带上用量正常结束。
		{name: "usage-in-middle", stream: content("A段") + usageOnly + content("B段") +
			chunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`) + "data: [DONE]\n\n", wantDone: true},
		// 标准顺序：正文 → 结束 → 用量 → [DONE]，行为不变。
		{name: "standard", stream: content("A段") + content("B段") +
			chunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`) + usageOnly + "data: [DONE]\n\n", wantDone: true},
		// 正文 → 结束 → 用量 → 空增量 → [DONE]：用量不在最后一段也要正常结束。
		{name: "usage-before-empty-tail", stream: content("A段") + content("B段") +
			chunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`) + usageOnly +
			chunk(`{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{}}]}`) + "data: [DONE]\n\n", wantDone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modelName := uniqueRelaySoftCooldownModelName("claude-over-chat-" + tc.name)
			channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
			useOpenAIChannels(t, channels, false)
			w, _ := runRelayAgainstOpenAIChannels(t, types.RelayFormatClaude, modelName, channels[0], true, func(string) upstreamReply {
				return upstreamReply{status: http.StatusOK, stream: true, body: "data: " + strings.TrimPrefix(tc.stream, "data: ")}
			})
			body := w.Body.String()
			assert.Contains(t, body, "A段")
			if tc.wantDone {
				// 全部正文之后正常结束，结束事件带上上游报的用量。
				assert.Contains(t, body, "B段")
				stop := strings.Index(body, "message_stop")
				require.GreaterOrEqual(t, stop, 0, "收到过用量就必须正常结束")
				assert.Less(t, strings.Index(body, "B段"), stop)
				assert.Equal(t, 1, strings.Count(body, "event: message_stop"), "只结束一次")
				assert.Contains(t, body, `"output_tokens":3`)
			} else {
				assert.NotContains(t, body, "message_stop")
			}
		})
	}
}

func TestRelayUpstreamFinishedOnlyWhenUpstreamEndedItself(t *testing.T) {
	newContext := func(clientGone bool) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx, cancel := context.WithCancel(context.Background())
		if clientGone {
			cancel()
		} else {
			t.Cleanup(cancel)
		}
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
		return c
	}
	stream := func(reason relaycommon.StreamEndReason) *relaycommon.RelayInfo {
		status := relaycommon.NewStreamStatus()
		status.SetEndReason(reason, nil)
		return &relaycommon.RelayInfo{IsStream: true, StreamStatus: status}
	}
	assert.True(t, relayUpstreamFinished(newContext(false), stream(relaycommon.StreamEndReasonClientGone)), "客户端还在：沿用原成功判断")
	assert.False(t, relayUpstreamFinished(newContext(true), &relaycommon.RelayInfo{}), "非流式没有统一完成标记，客户端已走时不算")
	assert.True(t, relayUpstreamFinished(newContext(true), stream(relaycommon.StreamEndReasonDone)), "上游发完 [DONE] 后客户端断开")
	assert.True(t, relayUpstreamFinished(newContext(true), stream(relaycommon.StreamEndReasonEOF)), "上游正常关闭连接后客户端断开")
	assert.False(t, relayUpstreamFinished(newContext(true), stream(relaycommon.StreamEndReasonClientGone)), "客户端中途放弃：上游未必正常，不算成功")
	assert.False(t, relayUpstreamFinished(newContext(true), stream(relaycommon.StreamEndReasonTimeout)))
	assert.False(t, relayUpstreamFinished(newContext(true), &relaycommon.RelayInfo{IsStream: true}))
	withError := stream(relaycommon.StreamEndReasonDone)
	withError.StreamStatus.RecordError("终态之前出现协议错误")
	assert.False(t, relayUpstreamFinished(newContext(true), withError), "有历史错误的终态不能恢复冷却或更新粘性")
	withEndError := stream(relaycommon.StreamEndReasonEOF)
	withEndError.StreamStatus.EndError = context.Canceled
	assert.False(t, relayUpstreamFinished(newContext(true), withEndError), "异常结束不能凭 EOF 名称判成功")
}
