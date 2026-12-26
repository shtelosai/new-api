package controller

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type sseFrame struct {
	event string
	data  string
}

// assertValidSSEFrames 校验流式输出每行均为规范 SSE，绝不出现裸 JSON 行，并解析所有事件帧。
func assertValidSSEFrames(t *testing.T, raw string) []sseFrame {
	t.Helper()
	var frames []sseFrame
	var cur sseFrame
	hasData := false

	for _, line := range strings.Split(raw, "\n") {
		if line == "" {
			if hasData {
				frames = append(frames, cur)
				cur = sseFrame{}
				hasData = false
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event: ") {
			cur.event = strings.TrimPrefix(line, "event: ")
			continue
		}
		if strings.HasPrefix(line, "data: ") {
			cur.data = strings.TrimPrefix(line, "data: ")
			hasData = true
			continue
		}
		require.Failf(t, "非法 SSE 行", "发现非 SSE 规范行（可能是裸 JSON）: %q\n完整响应:\n%s", line, raw)
	}
	if hasData {
		frames = append(frames, cur)
	}
	return frames
}

const claudeOKStream = "event: message_start\n" +
	`data: {"type":"message_start","message":{"id":"msg_ok","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":5,"output_tokens":1}}}` + "\n\n" +
	"event: content_block_start\n" +
	`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n" +
	"event: content_block_delta\n" +
	`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"备用渠道成功"}}` + "\n\n" +
	"event: content_block_stop\n" +
	`data: {"type":"content_block_stop","index":0}` + "\n\n" +
	"event: message_delta\n" +
	`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}` + "\n\n" +
	"event: message_stop\n" +
	`data: {"type":"message_stop"}` + "\n\n"

// runStreamRelayWithHeartbeat 走真实 Relay 流程；reply 中可通过 c 触发真实心跳，再返回上游响应。
func runStreamRelayWithHeartbeat(
	t *testing.T,
	format types.RelayFormat,
	modelName string,
	firstChannel *model.Channel,
	prepareCtx func(c *gin.Context),
	reply func(c *gin.Context, host string, attempt int) upstreamReply,
) (*httptest.ResponseRecorder, []string) {
	t.Helper()
	previousTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = previousTimeout })

	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	originalTransport := httpClient.Transport

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)

	var hosts []string
	httpClient.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		attempt := len(hosts)
		hosts = append(hosts, req.URL.Host)
		r := reply(c, req.URL.Host, attempt)
		contentType := "application/json"
		if r.stream {
			contentType = "text/event-stream"
		}
		var body io.Reader = strings.NewReader(r.body)
		if r.broken {
			body = &brokenReader{data: body}
		}
		return &http.Response{
			StatusCode: r.status,
			Header:     http.Header{"Content-Type": []string{contentType}},
			Body:       io.NopCloser(body),
			Request:    req,
		}, nil
	})
	t.Cleanup(func() { httpClient.Transport = originalTransport })

	var path, reqBody string
	switch format {
	case types.RelayFormatClaude:
		path = "/v1/messages"
		reqBody = fmt.Sprintf(`{"model":%q,"stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`, modelName)
	case types.RelayFormatOpenAIResponses:
		path = "/v1/responses"
		reqBody = fmt.Sprintf(`{"model":%q,"stream":true,"input":"hello"}`, modelName)
	default:
		path = "/v1/chat/completions"
		reqBody = fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":"hello"}]}`, modelName)
	}
	c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(reqBody))
	c.Request.Header.Set("Content-Type", "application/json")
	common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
	require.Nil(t, middleware.SetupContextForSelectedChannel(c, firstChannel, modelName))
	if prepareCtx != nil {
		prepareCtx(c)
	}

	Relay(c, format)
	return w, hosts
}

func TestStreamErrorAfterHeartbeatClaude400(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-hb-400")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)

	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], nil, func(c *gin.Context, _ string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		return upstreamReply{
			status: http.StatusBadRequest,
			body:   `{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens > 200000 maximum"}}`,
		}
	})

	assert.Equal(t, []string{"channel-9700.test"}, hosts, "400 不应换渠道")
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling, "400 不应冷却渠道")

	raw := w.Body.String()
	assert.Contains(t, raw, ": PING\n\n")
	assert.NotContains(t, raw, "<nil>")
	frames := assertValidSSEFrames(t, raw)
	require.Len(t, frames, 1)
	assert.Equal(t, "error", frames[0].event)

	var payload struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(frames[0].data), &payload))
	assert.Equal(t, "error", payload.Type)
	assert.Equal(t, "invalid_request_error", payload.Error.Type)
	assert.Contains(t, payload.Error.Message, "prompt is too long")
}

func TestStreamErrorAfterHeartbeatClaude413(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "Anthropic 413 JSON", body: `{"type":"error","error":{"type":"request_too_large","message":"Request exceeds the maximum size"}}`},
		{name: "上游代理 413 非 JSON", body: `<html>413 Request Entity Too Large</html>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modelName := uniqueRelaySoftCooldownModelName("claude-hb-413")
			channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)

			w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], nil, func(c *gin.Context, _ string, _ int) upstreamReply {
				require.NoError(t, helper.PingData(c))
				return upstreamReply{status: http.StatusRequestEntityTooLarge, body: tc.body}
			})

			assert.Equal(t, []string{"channel-9700.test"}, hosts, "413 不应换渠道")
			_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
			assert.False(t, cooling, "413 不应冷却渠道")

			raw := w.Body.String()
			assert.Contains(t, raw, ": PING\n\n")
			frames := assertValidSSEFrames(t, raw)
			require.Len(t, frames, 1)
			assert.Equal(t, "error", frames[0].event)

			var payload struct {
				Type  string `json:"type"`
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			}
			require.NoError(t, json.Unmarshal([]byte(frames[0].data), &payload))
			assert.Equal(t, "error", payload.Type)
			assert.Equal(t, "request_too_large", payload.Error.Type)
		})
	}
}

func TestStreamErrorAfterHeartbeatClaudeSingleChannel503(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("claude-hb-single-503")
	channels := setupRelaySoftCooldownChannels(t, modelName, 1, 3, 5)

	reply := func(c *gin.Context, _ string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		return upstreamReply{
			status: http.StatusServiceUnavailable,
			body:   `{"type":"error","error":{"type":"overloaded_error","message":"secret upstream overloaded"}}`,
		}
	}
	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], nil, reply)

	assert.Equal(t, []string{"channel-9700.test"}, hosts)
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling, "单次 503 属于第 2 类偶发故障，不立即冷却")

	raw := w.Body.String()
	assert.Contains(t, raw, ": PING\n\n")
	assert.NotContains(t, raw, "secret upstream overloaded", "终态应改写为统一友好文案")
	frames := assertValidSSEFrames(t, raw)
	require.Len(t, frames, 1)
	assert.Equal(t, "error", frames[0].event)

	var payload struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(frames[0].data), &payload))
	assert.Equal(t, "error", payload.Type)
	assert.Equal(t, string(types.ErrorCodeUpstreamUnavailable), payload.Error.Type)
	assert.Contains(t, payload.Error.Message, service.UpstreamUnavailableMessage)

	// 距首次失败 >=3 秒再次 503：确认持续故障并进入冷却。
	clock.Advance(3 * time.Second)
	_, hosts2 := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], nil, reply)
	assert.Equal(t, []string{"channel-9700.test"}, hosts2)
	_, cooling = service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
}

func TestStreamErrorAfterHeartbeatClaudeFailover503ToSuccess(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("claude-hb-failover-503")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)

	reply := func(c *gin.Context, host string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		if host == "channel-9700.test" {
			return upstreamReply{
				status: http.StatusServiceUnavailable,
				body:   `{"type":"error","error":{"type":"api_error","message":"upstream 503"}}`,
			}
		}
		return upstreamReply{status: http.StatusOK, stream: true, body: claudeOKStream}
	}
	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], nil, reply)

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts, "只发过心跳的 503 应换渠道")
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling, "单次 503 属于第 2 类偶发故障，不立即冷却")

	raw := w.Body.String()
	assert.Contains(t, raw, ": PING\n\n")
	assert.Contains(t, raw, "备用渠道成功")
	assert.NotContains(t, raw, "upstream 503")
	frames := assertValidSSEFrames(t, raw)
	require.NotEmpty(t, frames)
	for _, f := range frames {
		assert.NotEqual(t, "error", f.event)
	}

	// 距首次失败 >=3 秒再次 503：确认持续故障并冷却主渠道，请求仍换备用渠道成功。
	clock.Advance(3 * time.Second)
	w2, hosts2 := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], nil, reply)
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts2)
	assert.Contains(t, w2.Body.String(), "备用渠道成功")
	_, cooling = service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
}

func TestStreamErrorAfterHeartbeatFixedChannelDoesNotFailover(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-hb-fixed-503")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)

	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], func(c *gin.Context) {
		c.Set("specific_channel_id", channels[0].Id)
	}, func(c *gin.Context, _ string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		return upstreamReply{
			status: http.StatusServiceUnavailable,
			body:   `{"type":"error","error":{"type":"api_error","message":"fixed channel failed"}}`,
		}
	})

	assert.Equal(t, []string{"channel-9700.test"}, hosts, "固定渠道不得换渠道")
	frames := assertValidSSEFrames(t, w.Body.String())
	require.Len(t, frames, 1)
	assert.Equal(t, "error", frames[0].event)
}

func TestStreamErrorAfterHeartbeatOpenAIChat400(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("openai-chat-hb-400")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatOpenAI, modelName, channels[0], nil, func(c *gin.Context, _ string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		return upstreamReply{
			status: http.StatusBadRequest,
			body:   `{"error":{"message":"invalid messages","type":"invalid_request_error","code":"invalid_messages"}}`,
		}
	})

	assert.Equal(t, []string{"channel-9700.test"}, hosts)
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling)

	raw := w.Body.String()
	assert.Contains(t, raw, ": PING\n\n")
	frames := assertValidSSEFrames(t, raw)
	require.Len(t, frames, 1)
	assert.Empty(t, frames[0].event, "OpenAI chat 错误帧不应带 event 名")

	var payload struct {
		Error struct {
			Type    string `json:"type"`
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(frames[0].data), &payload))
	assert.Equal(t, "invalid_request_error", payload.Error.Type)
	assert.Equal(t, "invalid_messages", payload.Error.Code)
	assert.Contains(t, payload.Error.Message, "invalid messages")
}

func TestStreamErrorAfterHeartbeatOpenAIChatFailover503ToSuccess(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("openai-chat-hb-failover-503")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	reply := func(c *gin.Context, host string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		if host == "channel-9700.test" {
			return upstreamReply{
				status: http.StatusServiceUnavailable,
				body:   `{"error":{"message":"upstream chat 503","type":"server_error"}}`,
			}
		}
		return upstreamReply{status: http.StatusOK, stream: true, body: chatOKStream}
	}
	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatOpenAI, modelName, channels[0], nil, reply)

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts, "只发过心跳的 503 应换渠道")
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling, "单次 503 属于第 2 类偶发故障，不立即冷却")

	raw := w.Body.String()
	assert.Contains(t, raw, ": PING\n\n")
	assert.Contains(t, raw, "备用渠道")
	assert.Contains(t, raw, "成功")
	assert.NotContains(t, raw, "upstream chat 503")
	frames := assertValidSSEFrames(t, raw)
	require.NotEmpty(t, frames)

	// 距首次失败 >=3 秒再次 503：确认持续故障并冷却主渠道，请求仍换备用渠道成功。
	clock.Advance(3 * time.Second)
	w2, hosts2 := runStreamRelayWithHeartbeat(t, types.RelayFormatOpenAI, modelName, channels[0], nil, reply)
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts2)
	assert.Contains(t, w2.Body.String(), "备用渠道")
	_, cooling = service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
}

func TestStreamErrorAfterHeartbeatOpenAIChatAll503ReturnsFriendlySSE(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("openai-chat-hb-all-503")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, false)

	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatOpenAI, modelName, channels[0], nil, func(c *gin.Context, _ string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		return upstreamReply{
			status: http.StatusServiceUnavailable,
			body:   `{"error":{"message":"secret upstream chat failure","type":"server_error"}}`,
		}
	})

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, hosts)
	raw := w.Body.String()
	assert.Contains(t, raw, ": PING\n\n")
	assert.NotContains(t, raw, "secret upstream chat failure", "渠道耗尽时不应透传上游原文")
	frames := assertValidSSEFrames(t, raw)
	require.Len(t, frames, 1)
	assert.Empty(t, frames[0].event, "OpenAI chat 错误帧不应带 event 名")

	var payload struct {
		Error struct {
			Type    string `json:"type"`
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(frames[0].data), &payload))
	assert.Equal(t, string(types.ErrorCodeUpstreamUnavailable), payload.Error.Type)
	assert.Contains(t, payload.Error.Message, service.UpstreamUnavailableMessage)
}

// nonUnwrappingGinWriter 模拟没有 Unwrap 方法的外层 gin.ResponseWriter。
type nonUnwrappingGinWriter struct {
	gin.ResponseWriter
}

func TestRelayOutputCommittedWithNonUnwrappingOuterWriter(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	helper.SetEventStreamHeaders(c)
	// 外层包无 Unwrap 的 writer 后，只写过心跳仍视为未提交。
	c.Writer = &nonUnwrappingGinWriter{ResponseWriter: c.Writer}

	require.NoError(t, helper.PingData(c))
	assert.False(t, relayOutputCommitted(c))

	_, err := c.Writer.Write([]byte("data: partial\n\n"))
	require.NoError(t, err)
	assert.True(t, relayOutputCommitted(c))
}

func TestStreamErrorAfterHeartbeatResponses400(t *testing.T) {
	for _, tc := range []struct {
		name     string
		body     string
		wantCode string
	}{
		{
			name:     "无 code 时回退到 type",
			body:     `{"error":{"message":"input is too long","type":"invalid_request_error"}}`,
			wantCode: "invalid_request_error",
		},
		{
			name:     "有 code 时保留 code",
			body:     `{"error":{"message":"context exceeded","type":"invalid_request_error","code":"context_length_exceeded"}}`,
			wantCode: "context_length_exceeded",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modelName := uniqueRelaySoftCooldownModelName("responses-hb-400")
			channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
			useOpenAIChannels(t, channels, false)

			w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatOpenAIResponses, modelName, channels[0], nil, func(c *gin.Context, _ string, _ int) upstreamReply {
				require.NoError(t, helper.PingData(c))
				return upstreamReply{status: http.StatusBadRequest, body: tc.body}
			})

			assert.Equal(t, []string{"channel-9700.test"}, hosts)
			_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
			assert.False(t, cooling)

			raw := w.Body.String()
			assert.Contains(t, raw, ": PING\n\n")
			frames := assertValidSSEFrames(t, raw)
			require.Len(t, frames, 1)
			assert.Equal(t, "error", frames[0].event)

			var payload struct {
				Type    string `json:"type"`
				Code    string `json:"code"`
				Message string `json:"message"`
			}
			require.NoError(t, json.Unmarshal([]byte(frames[0].data), &payload))
			assert.Equal(t, "error", payload.Type)
			assert.Equal(t, tc.wantCode, payload.Code)
			assert.NotEmpty(t, payload.Message)
		})
	}
}

func TestStreamErrorBeforeHeartbeatReturnsRealStatusJSON(t *testing.T) {
	tests := []struct {
		name       string
		format     types.RelayFormat
		useOpenAI  bool
		status     int
		body       string
		wantSubstr string
	}{
		{
			name:       "Claude 400",
			format:     types.RelayFormatClaude,
			status:     http.StatusBadRequest,
			body:       `{"type":"error","error":{"type":"invalid_request_error","message":"bad claude req"}}`,
			wantSubstr: `"type":"invalid_request_error"`,
		},
		{
			name:       "Claude 413",
			format:     types.RelayFormatClaude,
			status:     http.StatusRequestEntityTooLarge,
			body:       `{"type":"error","error":{"type":"request_too_large","message":"too big"}}`,
			wantSubstr: `"type":"request_too_large"`,
		},
		{
			name:       "OpenAI Chat 400",
			format:     types.RelayFormatOpenAI,
			useOpenAI:  true,
			status:     http.StatusBadRequest,
			body:       `{"error":{"message":"bad chat req","type":"invalid_request_error","code":"bad_req"}}`,
			wantSubstr: `"bad chat req"`,
		},
		{
			name:       "Responses 400",
			format:     types.RelayFormatOpenAIResponses,
			useOpenAI:  true,
			status:     http.StatusBadRequest,
			body:       `{"error":{"message":"bad responses req","type":"invalid_request_error"}}`,
			wantSubstr: `"bad responses req"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			modelName := uniqueRelaySoftCooldownModelName("pre-hb-json")
			channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
			if tc.useOpenAI {
				useOpenAIChannels(t, channels, false)
			}

			w, hosts := runStreamRelayWithHeartbeat(t, tc.format, modelName, channels[0], nil, func(_ *gin.Context, _ string, _ int) upstreamReply {
				return upstreamReply{status: tc.status, body: tc.body}
			})

			assert.Equal(t, []string{"channel-9700.test"}, hosts)
			assert.Equal(t, tc.status, w.Code)
			raw := w.Body.String()
			assert.NotContains(t, raw, "event: ")
			assert.NotContains(t, raw, "data: ")
			assert.NotContains(t, raw, "<nil>")
			assert.True(t, json.Valid([]byte(raw)), "应返回合法 JSON，实际: %s", raw)
			assert.Contains(t, raw, tc.wantSubstr)
		})
	}
}

func TestStreamErrorAfterRealContentRemainsCommittedAndDoesNotFailover(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-committed-after-hb")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)

	partialClaude := "event: message_start\n" +
		`data: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":5,"output_tokens":1}}}` + "\n\n" +
		"event: content_block_start\n" +
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n" +
		"event: content_block_delta\n" +
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"已写出正文"}}` + "\n\n" +
		"event: error\n" +
		`data: {"type":"error","error":{"type":"overloaded_error","message":"mid-stream overloaded"}}` + "\n\n"

	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], nil, func(c *gin.Context, _ string, _ int) upstreamReply {
		require.NoError(t, helper.PingData(c))
		return upstreamReply{status: http.StatusOK, stream: true, body: partialClaude}
	})

	assert.Equal(t, []string{"channel-9700.test"}, hosts, "已写出正文后不能换渠道")
	raw := w.Body.String()
	assert.Contains(t, raw, "已写出正文")
	assert.Contains(t, raw, "mid-stream overloaded")
	assert.NotContains(t, raw, service.UpstreamUnavailableMessage)
	assertValidSSEFrames(t, raw)
}

func TestStreamErrorAfterHeartbeatPreConsumeAndRefundOnce(t *testing.T) {
	for _, tc := range []struct {
		name        string
		backupRatio float64
		balance     int
		wantDebits  []int
	}{
		{"同价只扣一次", 1, 100000, []int{564, 564}},
		{"高价只补差额", 2, 100000, []int{564, 1128}},
		{"余额不足不发高价渠道", 2, 800, []int{564}},
		{"首笔免预扣仍需核对高价备用余额", 10_000, 5_100_000, []int{0}},
		{"首笔免预扣切到付费备用只预留一次", 2, 5_100_000, []int{0, 1128}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testStreamRetryBilling(t, tc.backupRatio, tc.balance, tc.wantDebits)
		})
	}
}

func testStreamRetryBilling(t *testing.T, backupRatio float64, initQuota int, wantDebits []int) {
	t.Helper()
	// 模型倍率 1，默认输入预估下限 500 加上请求的 64 个输出 token。
	oldCount, oldMin := constant.CountToken, common.PreConsumedQuota
	constant.CountToken, common.PreConsumedQuota = false, 500
	t.Cleanup(func() { constant.CountToken, common.PreConsumedQuota = oldCount, oldMin })
	modelName := uniqueRelaySoftCooldownModelName("claude-hb-billing-refund")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	// 公共夹具默认是免费渠道，验证预扣与退款必须明确选用付费渠道。
	for i, ratio := range []float64{1, backupRatio} {
		channels[i].Ratio = common.GetPointer(ratio)
		require.NoError(t, model.DB.Model(channels[i]).Update("ratio", ratio).Error)
	}
	model.InitChannelCache()
	t.Setenv("LOG_SQL_DSN", "")
	require.NoError(t, model.InitLogDB())
	require.NoError(t, model.DB.AutoMigrate(&model.User{}, &model.Token{}, &model.UserSubscription{}))
	require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(fmt.Sprintf(`{"%s":1}`, modelName)))

	user := &model.User{Id: 9101, Username: "hb-billing-user", Quota: initQuota, Status: common.UserStatusEnabled, Group: "default"}
	token := &model.Token{Id: 9201, UserId: user.Id, Name: "hb-billing-token", Key: "sk-hb-billing", Status: common.TokenStatusEnabled, RemainQuota: initQuota}
	require.NoError(t, model.DB.Create(user).Error)
	require.NoError(t, model.DB.Create(token).Error)

	var debits []int
	w, hosts := runStreamRelayWithHeartbeat(t, types.RelayFormatClaude, modelName, channels[0], func(c *gin.Context) {
		c.Set("id", user.Id)
		c.Set("token_id", token.Id)
		c.Set("token_key", token.Key)
		c.Set("token_unlimited_quota", false)
		c.Set("token_quota", initQuota)
		c.Set("user_quota", initQuota)
	}, func(c *gin.Context, _ string, _ int) upstreamReply {
		var u model.User
		require.NoError(t, model.DB.First(&u, user.Id).Error)
		debits = append(debits, initQuota-u.Quota)
		require.NoError(t, helper.PingData(c))
		return upstreamReply{
			status: http.StatusServiceUnavailable,
			body:   `{"type":"error","error":{"type":"api_error","message":"upstream failed"}}`,
		}
	})

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}[:len(wantDebits)], hosts)
	assert.Equal(t, wantDebits, debits)
	assertValidSSEFrames(t, w.Body.String())

	var gotUser model.User
	var gotToken model.Token
	// Refund 在 gopool 中异步写库，等待其完成后校验最终余额。
	require.Eventually(t, func() bool {
		if err := model.DB.First(&gotUser, user.Id).Error; err != nil {
			return false
		}
		if err := model.DB.First(&gotToken, token.Id).Error; err != nil {
			return false
		}
		return gotUser.Quota == initQuota && gotToken.RemainQuota == initQuota
	}, 3*time.Second, 10*time.Millisecond, "全部失败后只退一次，用户与令牌额度应还原")
}

func TestStreamErrorAfterRealTimerHeartbeatOverHTTP(t *testing.T) {
	general := operation_setting.GetGeneralSetting()
	previous := *general
	general.PingIntervalEnabled, general.PingIntervalSeconds = true, 1
	t.Cleanup(func() { *general = previous })

	modelName := uniqueRelaySoftCooldownModelName("claude-real-ping-400")
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)

	releaseUpstream := make(chan struct{})
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		upstreamCalls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-releaseUpstream:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"request too big after real ping"}}`)
	}))
	t.Cleanup(upstream.Close)

	require.NoError(t, model.DB.Model(channels[0]).Update("base_url", upstream.URL).Error)
	model.InitChannelCache()
	channels[0].BaseURL = common.GetPointer(upstream.URL)

	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	origTransport := httpClient.Transport
	httpClient.Transport = http.DefaultTransport
	t.Cleanup(func() { httpClient.Transport = origTransport })

	router := gin.New()
	router.POST("/v1/messages", func(c *gin.Context) {
		common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
		require.Nil(t, middleware.SetupContextForSelectedChannel(c, channels[0], modelName))
		Relay(c, types.RelayFormatClaude)
	})
	gateway := httptest.NewServer(router)
	t.Cleanup(gateway.Close)

	req, err := http.NewRequest(http.MethodPost, gateway.URL+"/v1/messages", strings.NewReader(
		fmt.Sprintf(`{"model":%q,"stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hello"}]}`, modelName),
	))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	pingLine, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, ": PING\n", pingLine)
	close(releaseUpstream)

	rest, err := io.ReadAll(reader)
	require.NoError(t, err)
	full := pingLine + string(rest)

	assert.Equal(t, int32(1), upstreamCalls.Load())
	frames := assertValidSSEFrames(t, full)
	require.Len(t, frames, 1)
	assert.Equal(t, "error", frames[0].event)
	assert.Contains(t, frames[0].data, `"type":"invalid_request_error"`)
	assert.NotContains(t, frames[0].data, "<nil>")
}
