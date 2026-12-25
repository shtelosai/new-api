package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/bytedance/gopkg/util/gopool"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type streamBreakProtocol struct {
	name                 string
	setup                func(env *cooldownPolicyEnv)
	writeOK              func(w http.ResponseWriter, text string)
	writeBroken          func(w http.ResponseWriter)
	writePartialThenWait func(w http.ResponseWriter, r *http.Request, onPartialSent func())
	send                 func(env *cooldownPolicyEnv, ctx context.Context, session string, stream bool) *httptest.ResponseRecorder
}

func (e *cooldownPolicyEnv) sendResponsesWithContext(ctx context.Context, session string, stream bool) *httptest.ResponseRecorder {
	body := fmt.Sprintf(`{"model":%q,"input":"hello","store":false,"prompt_cache_key":%q,"stream":%t}`, e.modelName, session, stream)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body)).WithContext(ctx)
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

func (e *cooldownPolicyEnv) sendClaudeWithContext(ctx context.Context, session string, stream bool) *httptest.ResponseRecorder {
	body := fmt.Sprintf(`{"model":%q,"max_tokens":64,"stream":%t,"metadata":{"user_id":%q},"messages":[{"role":"user","content":"hello"}]}`, e.modelName, stream, session)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	e.router.ServeHTTP(w, req)
	return w
}

func streamBreakProtocols() []streamBreakProtocol {
	return []streamBreakProtocol{
		{
			name:    "chat",
			writeOK: writeOpenAIChatOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
			},
			writePartialThenWait: func(w http.ResponseWriter, r *http.Request, onPartialSent func()) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n")
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"继续写\"}}]}\n\n")
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				onPartialSent()
				<-r.Context().Done()
			},
			send: func(env *cooldownPolicyEnv, ctx context.Context, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChatWithContext(ctx, session, stream)
			},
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
			writePartialThenWait: func(w http.ResponseWriter, r *http.Request, onPartialSent func()) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"写了一半\"}\n\n")
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				onPartialSent()
				<-r.Context().Done()
			},
			send: func(env *cooldownPolicyEnv, ctx context.Context, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendResponsesWithContext(ctx, session, true)
			},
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
			writePartialThenWait: func(w http.ResponseWriter, r *http.Request, onPartialSent func()) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: message_start\n"+
					`data: {"type":"message_start","message":{"id":"msg_half","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":5,"output_tokens":1}}}`+"\n\n"+
					"event: content_block_start\n"+
					`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`+"\n\n"+
					"event: content_block_delta\n"+
					`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"写了一半"}}`+"\n\n")
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				onPartialSent()
				<-r.Context().Done()
			},
			send: func(env *cooldownPolicyEnv, ctx context.Context, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendClaudeWithContext(ctx, session, true)
			},
		},
	}
}

// ② ≥3 秒后又断流且期间没成功 → 冷却整个渠道；覆盖 Chat、Responses、Claude。
func TestStreamBreakSustainedAfterThreeSecondsCoolsChannel(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "stream-break-sustained-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			// 第 1 次断流：只记计数，不冷却渠道。
			w1 := tc.send(env, context.Background(), "conv-1", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			assert.Contains(t, w1.Body.String(), "写了一半")
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling)

			// 3 秒后另一条对话在主渠道再次断流且期间无成功：冷却主渠道。
			env.clock.Advance(3 * time.Second)
			w2 := tc.send(env, context.Background(), "conv-2", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			assert.Contains(t, w2.Body.String(), "写了一半")
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling, "距首次断流 >=3 秒再次断流应冷却整个渠道")

			// 冷却后第三条对话直接绕开主渠道走备用，日志记入 skipped_channel_ids 而非 avoided_channel_id。
			w3 := tc.send(env, context.Background(), "conv-3", false)
			require.Equal(t, http.StatusOK, w3.Code, w3.Body.String())
			assert.Equal(t, []string{"backup"}, env.takeHits())
			adminInfo, _ := env.lastLogSnapshot()
			sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
			require.True(t, ok)
			assert.Equal(t, []int{env.channels[0].Id}, sc["skipped_channel_ids"])
			assert.NotContains(t, sc, "avoided_channel_id")
		})
	}
}

// ③ 断流、成功、断流交错 → 成功抵消计数，不冷却；覆盖 Chat、Responses、Claude。
func TestStreamBreakInterleavedWithSuccessDoesNotCoolChannel(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "stream-break-interleaved-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			// t=0s: 断流一次（计数 1）。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			tc.send(env, context.Background(), "conv-a", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling)

			// t=1s: 另一条对话在主渠道成功（计数归零并删除观察记录）。
			env.clock.Advance(1 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			wOK := tc.send(env, context.Background(), "conv-ok", false)
			require.Equal(t, http.StatusOK, wOK.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits())

			// t=5s: 再次断流，距 t=0s 已超过 3 秒但中间已成功抵消，不能冷却。
			env.clock.Advance(4 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			tc.send(env, context.Background(), "conv-b", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "断流-成功-断流交错不能冷却渠道")
		})
	}
}

// ④ 用户主动停止（请求 context 取消）不计数、不写避让标记；覆盖 Chat、Responses、Claude。
func TestStreamBreakClientCancelDoesNotCountOrWriteAvoidMarker(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "stream-break-cancel-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			// 先建立 conv-cancel 对主渠道的粘性。
			require.Equal(t, http.StatusOK, tc.send(env, context.Background(), "conv-cancel", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 用户在收到部分正文后主动取消请求。
			reqCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			env.setPrimary(func(w http.ResponseWriter, r *http.Request) {
				tc.writePartialThenWait(w, r, func() {
					// 略等网关把部分正文刷出后再模拟客户端断开。
					time.Sleep(30 * time.Millisecond)
					cancel()
				})
			})
			_ = tc.send(env, reqCtx, "conv-cancel", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling)

			// 同一对话下一轮仍走主渠道（未写避让标记）。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			wNext := tc.send(env, context.Background(), "conv-cancel", false)
			require.Equal(t, http.StatusOK, wNext.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "用户主动停止不能写避让标记")

			// 推进 4 秒后真正断流一次：前面取消未计数，因此本次只是首次失败，不应立即冷却。
			env.clock.Advance(4 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			tc.send(env, context.Background(), "conv-real-break", true)
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "用户主动取消不能计入偶发失败窗口")
		})
	}
}

// ⑤ 流内真限流（rate_limit_exceeded、数字码 429）、欠费、鉴权 → 立即冷却；覆盖 Chat、Responses、Claude。
func TestStreamErrorAfterOutputNonTransientCoolsImmediately(t *testing.T) {
	type errCase struct {
		name         string
		protocol     string
		setup        func(env *cooldownPolicyEnv)
		writePartial func(w http.ResponseWriter)
		writeOK      func(w http.ResponseWriter, text string)
		send         func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder
	}

	chatPartial := "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"
	respPartial := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"写了一半\"}\n\n"
	claudePartial := "event: message_start\n" +
		`data: {"type":"message_start","message":{"id":"msg_half","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":5,"output_tokens":1}}}` + "\n\n" +
		"event: content_block_start\n" +
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n" +
		"event: content_block_delta\n" +
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"写了一半"}}` + "\n\n"

	writeSSE := func(body string) func(w http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, body)
		}
	}

	cases := []errCase{
		{
			name:         "chat_rate_limit_exceeded",
			protocol:     "chat",
			writePartial: writeSSE(chatPartial + `data: {"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"rate limit reached"}}` + "\n\n"),
			writeOK:      writeOpenAIChatOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChat(session, stream)
			},
		},
		{
			name:         "chat_numeric_code_429",
			protocol:     "chat",
			writePartial: writeSSE(chatPartial + `data: {"error":{"type":"upstream_error","code":429,"message":"upstream 429"}}` + "\n\n"),
			writeOK:      writeOpenAIChatOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChat(session, stream)
			},
		},
		{
			name:         "chat_quota_exhausted",
			protocol:     "chat",
			writePartial: writeSSE(chatPartial + `data: {"error":{"type":"insufficient_quota","code":"insufficient_quota","message":"insufficient balance"}}` + "\n\n"),
			writeOK:      writeOpenAIChatOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChat(session, stream)
			},
		},
		{
			name:         "chat_numeric_code_401_auth",
			protocol:     "chat",
			writePartial: writeSSE(chatPartial + `data: {"error":{"type":"upstream_error","code":"401","message":"unauthorized"}}` + "\n\n"),
			writeOK:      writeOpenAIChatOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChat(session, stream)
			},
		},
		{
			name:         "chat_invalid_request_code_429",
			protocol:     "chat",
			writePartial: writeSSE(chatPartial + `data: {"error":{"type":"invalid_request_error","code":429,"message":"rate limit wrapped as invalid_request"}}` + "\n\n"),
			writeOK:      writeOpenAIChatOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChat(session, stream)
			},
		},
		{
			name:         "chat_invalid_request_rate_limit_exceeded",
			protocol:     "chat",
			writePartial: writeSSE(chatPartial + `data: {"error":{"type":"invalid_request_error","code":"rate_limit_exceeded","message":"rate limit exceeded wrapped as invalid_request"}}` + "\n\n"),
			writeOK:      writeOpenAIChatOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendChat(session, stream)
			},
		},
		{
			name:         "responses_rate_limit_exceeded",
			protocol:     "responses",
			setup:        func(env *cooldownPolicyEnv) { env.enableTworkResponses() },
			writePartial: writeSSE(respPartial + `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"rate_limit_exceeded","message":"rate limit"}}}` + "\n\n"),
			writeOK:      writeResponsesStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendResponses(session, true)
			},
		},
		{
			name:         "responses_numeric_code_429",
			protocol:     "responses",
			setup:        func(env *cooldownPolicyEnv) { env.enableTworkResponses() },
			writePartial: writeSSE(respPartial + `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"429","message":"rate limit 429"}}}` + "\n\n"),
			writeOK:      writeResponsesStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendResponses(session, true)
			},
		},
		{
			name:         "responses_quota_exhausted",
			protocol:     "responses",
			setup:        func(env *cooldownPolicyEnv) { env.enableTworkResponses() },
			writePartial: writeSSE(respPartial + `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"insufficient_quota","message":"insufficient balance"}}}` + "\n\n"),
			writeOK:      writeResponsesStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendResponses(session, true)
			},
		},
		{
			name:         "responses_auth_error",
			protocol:     "responses",
			setup:        func(env *cooldownPolicyEnv) { env.enableTworkResponses() },
			writePartial: writeSSE(respPartial + `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"invalid_api_key","message":"invalid key"}}}` + "\n\n"),
			writeOK:      writeResponsesStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendResponses(session, true)
			},
		},
		{
			name:         "claude_rate_limit",
			protocol:     "claude",
			setup:        func(env *cooldownPolicyEnv) { env.enableAnthropicChannels() },
			writePartial: writeSSE(claudePartial + "event: error\n" + `data: {"type":"error","error":{"type":"rate_limit_error","message":"rate limited"}}` + "\n\n"),
			writeOK:      writeClaudeStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendClaude(session, true)
			},
		},
		{
			name:         "claude_numeric_code_429",
			protocol:     "claude",
			setup:        func(env *cooldownPolicyEnv) { env.enableAnthropicChannels() },
			writePartial: writeSSE(claudePartial + "event: error\n" + `data: {"type":"error","error":{"type":"api_error","code":"429","message":"upstream 429"}}` + "\n\n"),
			writeOK:      writeClaudeStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendClaude(session, true)
			},
		},
		{
			name:         "claude_quota_exhausted",
			protocol:     "claude",
			setup:        func(env *cooldownPolicyEnv) { env.enableAnthropicChannels() },
			writePartial: writeSSE(claudePartial + "event: error\n" + `data: {"type":"error","error":{"type":"billing_error","message":"suspended due to insufficient balance"}}` + "\n\n"),
			writeOK:      writeClaudeStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendClaude(session, true)
			},
		},
		{
			name:         "claude_auth_error",
			protocol:     "claude",
			setup:        func(env *cooldownPolicyEnv) { env.enableAnthropicChannels() },
			writePartial: writeSSE(claudePartial + "event: error\n" + `data: {"type":"error","error":{"type":"authentication_error","message":"invalid api key"}}` + "\n\n"),
			writeOK:      writeClaudeStreamOK,
			send: func(env *cooldownPolicyEnv, session string, stream bool) *httptest.ResponseRecorder {
				return env.sendClaude(session, true)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "stream-non-transient-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writePartial(w) })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			w := tc.send(env, "conv-non-transient", true)
			assert.Equal(t, []string{"primary"}, env.takeHits())
			assert.Contains(t, w.Body.String(), "写了一半")

			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling, "流内真限流/数字429/欠费/鉴权必须立即冷却渠道")

			// 其他对话立即走备用渠道。
			wOther := tc.send(env, "conv-other", false)
			require.Equal(t, http.StatusOK, wOther.Code, wOther.Body.String())
			assert.Equal(t, []string{"backup"}, env.takeHits())
		})
	}
}

// breakTwiceToAvoidPrimary 让同一对话在主渠道 10 分钟内连断两次并写上避让标记；中间由另一对话成功一次抵消整渠道计数，主渠道不冷却。
func breakTwiceToAvoidPrimary(t *testing.T, env *cooldownPolicyEnv, tc streamBreakProtocol, session string) {
	t.Helper()
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
	tc.send(env, context.Background(), session, true)
	require.Equal(t, []string{"primary"}, env.takeHits())

	env.clock.Advance(time.Second)
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
	require.Equal(t, http.StatusOK, tc.send(env, context.Background(), "conv-clear-obs", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	env.clock.Advance(time.Second)
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
	tc.send(env, context.Background(), session, true)
	require.Equal(t, []string{"primary"}, env.takeHits())
	adminInfo, _ := env.lastLogSnapshot()
	sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
	require.True(t, ok)
	require.Equal(t, "switch", sc["stream_break_action"], "第二次断流应已写避让标记")
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	require.False(t, cooling)
}

// ⑥ 只有一个渠道、或备用渠道全在冷却时，第二次断流写了避让后，下一轮仍能用原渠道，绝不因为避让返回 503。
func TestStreamBreakAvoidanceReleasesWhenNoOtherChannelAvailable(t *testing.T) {
	for _, tc := range streamBreakProtocols() {
		t.Run(tc.name+"_single_channel", func(t *testing.T) {
			env := newCooldownPolicyEnvWithCount(t, "stream-avoid-single-"+tc.name, 1, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			breakTwiceToAvoidPrimary(t, env, tc, "conv-solo")

			// 只有主渠道：下一轮放开避让照常用原渠道，不能 503。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "单渠道恢复") })
			wNext := tc.send(env, context.Background(), "conv-solo", false)
			require.Equal(t, http.StatusOK, wNext.Code, wNext.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits())
			assert.Contains(t, wNext.Body.String(), "单渠道恢复")
		})

		t.Run(tc.name+"_backup_cooling", func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "stream-avoid-backup-cool-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })
			breakTwiceToAvoidPrimary(t, env, tc, "conv-cool-backup")

			// 备用渠道进入冷却，主渠道恢复健康。
			service.RecordChannelSoftCooldown(nil, env.channels[1].Id, env.modelName, http.StatusTooManyRequests, "rate_limit_error")
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道兜底") })

			// 下一轮避让主渠道发现备用在冷却：放开避让，直接用原渠道（不走全冷却 503）。
			wNext := tc.send(env, context.Background(), "conv-cool-backup", false)
			require.Equal(t, http.StatusOK, wNext.Code, wNext.Body.String())
			assert.Equal(t, []string{"primary"}, env.takeHits(), "备用都在冷却时必须放开避让照常用原渠道")
			assert.Contains(t, wNext.Body.String(), "主渠道兜底")
		})
	}
}

// ⑦ Redis 出错（miniredis 关闭）时退回立即冷却的旧行为、不报错不卡住。
func TestStreamBreakRedisOutageFallsBackWithoutHanging(t *testing.T) {
	t.Run("redis_closed_before_request", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "stream-break-redis-down", 2, 5, false)
		mr, _ := useMiniRedisForCooldownPolicyTest(t)

		require.Equal(t, http.StatusOK, env.sendChat("conv-redis", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())

		mr.Close()
		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
		})

		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			done <- env.sendChat("conv-redis", true)
		}()
		select {
		case w := <-done:
			assert.Contains(t, w.Body.String(), "写了一半")
			assert.Contains(t, w.Body.String(), "upstream dropped")
		case <-time.After(5 * time.Second):
			require.Fail(t, "Redis 关闭时断流处理卡住")
		}

		adminInfo, _ := env.lastLogSnapshot()
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, true, sc["cache_degraded"])
		assert.NotEqual(t, "transient", sc["reason_class"], "Redis 出错时应退回立即冷却路径，不能记为未冷却 transient")
	})

	t.Run("redis_closed_during_stream", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "stream-break-redis-mid", 2, 5, false)
		mr, hook := useMiniRedisForCooldownPolicyTest(t)

		require.Equal(t, http.StatusOK, env.sendChat("conv-redis-mid", false).Code)
		require.Equal(t, []string{"primary"}, env.takeHits())
		hook.take()

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			mr.Close()
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
		})

		w := env.sendChat("conv-redis-mid", true)
		assert.Contains(t, w.Body.String(), "写了一半")
		adminInfo, _ := env.lastLogSnapshot()
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok)
		assert.Equal(t, true, sc["cache_degraded"])
		assert.NotEqual(t, "transient", sc["reason_class"])
	})
}

// failAvoidMarkerWriteHook 仅拦截写避让标记（亲和键写负值）的 Redis SET 命令并注入错误。
type failAvoidMarkerWriteHook struct {
	enabled atomic.Bool
	failed  atomic.Int32
}

func (h *failAvoidMarkerWriteHook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	if h.enabled.Load() && strings.EqualFold(cmd.Name(), "set") && len(cmd.Args()) >= 3 {
		key, _ := cmd.Args()[1].(string)
		val, _ := cmd.Args()[2].(string)
		if strings.Contains(key, "new-api:channel_affinity:v1:") && strings.HasPrefix(val, "-") {
			h.failed.Add(1)
			return ctx, errors.New("injected avoid marker write error")
		}
	}
	return ctx, nil
}
func (h *failAvoidMarkerWriteHook) AfterProcess(context.Context, redis.Cmder) error { return nil }
func (h *failAvoidMarkerWriteHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (h *failAvoidMarkerWriteHook) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	return nil
}

// 仅在写避让标记这一步 Redis 报错：不报错、不卡住、回退为删除绑定、渠道不冷却。
func TestStreamBreakRedisAvoidWriteFailureFallsBackToDeleteBinding(t *testing.T) {
	env := newCooldownPolicyEnv(t, "stream-avoid-write-err", 2, 5, false)
	mr, _ := useMiniRedisForCooldownPolicyTest(t)
	failHook := &failAvoidMarkerWriteHook{}
	common.RDB.AddHook(failHook)

	// 先建立 conv-avoid-err 在主渠道上的亲和绑定，并定位 Redis 中的亲和键。
	require.Equal(t, http.StatusOK, env.sendChat("conv-avoid-err", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())
	var affinityKey string
	for _, k := range mr.Keys() {
		if strings.HasPrefix(k, "new-api:channel_affinity:v1:") {
			affinityKey = k
			break
		}
	}
	require.NotEmpty(t, affinityKey, "应已写入亲和绑定键")
	valBefore, err := mr.Get(affinityKey)
	require.NoError(t, err)
	assert.Equal(t, fmt.Sprint(env.channels[0].Id), valBefore)

	// 先在主渠道首断一次（首断不动原绑定），再由另一对话成功抵消全局计数，随后开启 hook 触发第二次断流写避让标记失败。
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
			"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
	})
	_ = env.sendChat("conv-avoid-err", true)
	assert.Equal(t, []string{"primary"}, env.takeHits())
	assert.True(t, mr.Exists(affinityKey), "首断不得改动原亲和绑定")

	env.clock.Advance(time.Second)
	env.setPrimary(nil)
	require.Equal(t, http.StatusOK, env.sendChat("conv-clear-obs", false).Code)
	require.Equal(t, []string{"primary"}, env.takeHits())

	// 开启 hook，仅让第二次断流写避让标记的 SET 失败。
	env.clock.Advance(time.Second)
	failHook.enabled.Store(true)
	env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
			"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
	})

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- env.sendChat("conv-avoid-err", true)
	}()
	select {
	case w := <-done:
		assert.Contains(t, w.Body.String(), "写了一半")
		assert.Contains(t, w.Body.String(), "upstream dropped")
	case <-time.After(5 * time.Second):
		require.Fail(t, "写避让标记失败时请求卡住")
	}
	failHook.enabled.Store(false)

	assert.Equal(t, int32(1), failHook.failed.Load(), "应命中一次写避让标记失败")
	assert.False(t, mr.Exists(affinityKey), "写避让标记失败后必须回退为删除原亲和绑定")
	_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
	assert.False(t, cooling, "仅写避让标记失败不得冷却全局渠道")

	adminInfo, _ := env.lastLogSnapshot()
	sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, false, sc["applied"])
	assert.Equal(t, "transient", sc["reason_class"])
	assert.Equal(t, true, sc["affinity_cleared"])

	// 下一轮主渠道恢复健康后正常走主渠道，无卡死无报错。
	env.setPrimary(nil)
	env.takeHits()
	wNext := env.sendChat("conv-avoid-err", false)
	require.Equal(t, http.StatusOK, wNext.Code)
	assert.Equal(t, []string{"primary"}, env.takeHits())
}

// ⑧ 结算：断流一次只记一条消费，用量与改前一致。
func TestStreamBreakBillingRecordsSingleConsumeWithExpectedUsage(t *testing.T) {
	t.Run("chat", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "stream-billing-chat", 2, 5, false)
		require.NoError(t, model.DB.AutoMigrate(&model.Log{}))
		common.LogConsumeEnabled = true

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
				"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":7,\"total_tokens\":19}}\n\n"+
				"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
		})

		deferredBefore := gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{"outcome": service.SoftFailoverOutcomeDeferredAfterCommit})
		w := env.sendChat("conv-bill-chat", true)
		assert.Contains(t, w.Body.String(), "写了一半")
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)

		var logs []model.Log
		require.NoError(t, model.LOG_DB.Where("type = ? AND model_name = ?", model.LogTypeConsume, env.modelName).Find(&logs).Error)
		require.Len(t, logs, 1, "断流一次只应记一条消费日志")
		assert.Equal(t, 12, logs[0].PromptTokens)
		assert.Equal(t, 7, logs[0].CompletionTokens)

		var other map[string]interface{}
		require.NoError(t, common.UnmarshalJsonStr(logs[0].Other, &other))
		adminInfo, ok := other["admin_info"].(map[string]interface{})
		require.True(t, ok, "消费日志应含 admin_info")
		sc, ok := adminInfo["soft_cooldown"].(map[string]interface{})
		require.True(t, ok, "Chat 断流消费日志应含 admin_info.soft_cooldown")
		assert.Equal(t, "transient", sc["reason_class"])
		assert.Equal(t, false, sc["applied"])
		assert.Equal(t, true, sc["stream_semantic_committed"])
		assert.Equal(t, deferredBefore+1, gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{"outcome": service.SoftFailoverOutcomeDeferredAfterCommit}), "断流应记为切换延到下一轮，不能记成本次成功")
	})

	t.Run("responses", func(t *testing.T) {
		env := newCooldownPolicyEnv(t, "stream-billing-resp", 2, 5, false)
		env.enableTworkResponses()
		require.NoError(t, model.DB.AutoMigrate(&model.Log{}))
		common.LogConsumeEnabled = true

		env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"写了一半\"}\n\n"+
				`data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"upstream dropped"},"usage":{"input_tokens":15,"output_tokens":9}}}`+"\n\n")
		})

		w := env.sendResponses("conv-bill-resp", true)
		assert.Contains(t, w.Body.String(), "写了一半")
		require.Eventually(t, func() bool { return gopool.WorkerCount() == 0 }, 3*time.Second, 10*time.Millisecond)

		var logs []model.Log
		require.NoError(t, model.LOG_DB.Where("type = ? AND model_name = ?", model.LogTypeConsume, env.modelName).Find(&logs).Error)
		require.Len(t, logs, 1, "Responses 断流一次只应记一条消费日志")
		assert.Equal(t, 15, logs[0].PromptTokens)
		assert.Equal(t, 9, logs[0].CompletionTokens)
	})
}

// onErrorFrameWriter 在客户端刚收到断流错误帧的那一刻立即触发回调（模拟客户端收到错误立刻续发或断开）。
type onErrorFrameWriter struct {
	*httptest.ResponseRecorder
	needle string
	fired  bool
	onHit  func()
}

func (w *onErrorFrameWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(p)
	if !w.fired && strings.Contains(w.ResponseRecorder.Body.String(), w.needle) {
		w.fired = true
		if w.onHit != nil {
			w.onHit()
		}
	}
	return n, err
}

func (e *cooldownPolicyEnv) newProtocolRequest(ctx context.Context, proto, session string, stream bool) *http.Request {
	switch proto {
	case "responses":
		body := fmt.Sprintf(`{"model":%q,"input":"hello","store":false,"prompt_cache_key":%q,"stream":%t}`, e.modelName, session, stream)
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body)).WithContext(ctx)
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
		return req
	case "claude":
		body := fmt.Sprintf(`{"model":%q,"max_tokens":64,"stream":%t,"metadata":{"user_id":%q},"messages":[{"role":"user","content":"hello"}]}`, e.modelName, stream, session)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		return req
	default:
		body := fmt.Sprintf(`{"model":%q,"user":%q,"stream":%t,"messages":[{"role":"user","content":"hello"}]}`, e.modelName, session, stream)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		return req
	}
}

// 同一对话第二次断流时，错误帧写出给客户端之前，故障计数与避让标记必须已落盘：
// ① 客户端刚看到第二次断流的错误帧立即续发同一对话 → 必须走备用；
// ② 客户端刚看到第二次断流的错误帧立即断开（context 取消）→ 故障仍已计数、避让仍生效，且只计一次。
// 覆盖 Chat 流内报错、Chat 直接断开、Responses、Claude。
func TestStreamBreakAvoidAndCountReadyBeforeErrorFrameReachesClient(t *testing.T) {
	type breakCase struct {
		name        string
		proto       string
		setup       func(env *cooldownPolicyEnv)
		writeOK     func(w http.ResponseWriter, text string)
		writeBroken func(w http.ResponseWriter)
		errNeedle   string
	}
	cases := []breakCase{
		{
			name:    "chat_in_stream_error",
			proto:   "chat",
			writeOK: writeOpenAIChatOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
			},
			errNeedle: "upstream dropped",
		},
		{
			name:    "chat_direct_break",
			proto:   "chat",
			writeOK: writeOpenAIChatOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"又一段\"}}]}\n\n")
			},
			errNeedle: "upstream_stream_error",
		},
		{
			name:    "responses_failed",
			proto:   "responses",
			setup:   func(env *cooldownPolicyEnv) { env.enableTworkResponses() },
			writeOK: writeResponsesStreamOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"写了一半\"}\n\n"+
					`data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"upstream dropped"}}}`+"\n\n")
			},
			errNeedle: `"type":"error"`,
		},
		{
			name:    "claude_in_stream_error",
			proto:   "claude",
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
			errNeedle: `"type":"error"`,
		},
	}

	sendNormal := func(env *cooldownPolicyEnv, proto, session string) *httptest.ResponseRecorder {
		req := env.newProtocolRequest(context.Background(), proto, session, proto != "chat")
		w := httptest.NewRecorder()
		env.router.ServeHTTP(w, req)
		return w
	}

	for _, tc := range cases {
		t.Run(tc.name+"/immediate_retry_on_error_frame", func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "errframe-retry-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			// 先建立主渠道粘性并完成首断（另由别的对话成功抵消全局计数），随后再断触发写避让。
			require.Equal(t, http.StatusOK, sendNormal(env, tc.proto, "conv-imm").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			env.router.ServeHTTP(httptest.NewRecorder(), env.newProtocolRequest(context.Background(), tc.proto, "conv-imm", true))
			require.Equal(t, []string{"primary"}, env.takeHits())
			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, sendNormal(env, tc.proto, "conv-imm-clear").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			var retryHits []string
			var retryCode int
			w := &onErrorFrameWriter{
				ResponseRecorder: httptest.NewRecorder(),
				needle:           tc.errNeedle,
				onHit: func() {
					// 客户端刚看到错误帧的瞬间立即续发同一对话：清空本次的 hit，只看续发命中的渠道。
					_ = env.takeHits()
					w2 := sendNormal(env, tc.proto, "conv-imm")
					retryCode = w2.Code
					retryHits = env.takeHits()
				},
			}
			env.router.ServeHTTP(w, env.newProtocolRequest(context.Background(), tc.proto, "conv-imm", true))

			require.True(t, w.fired, "应观测到断流错误帧写出")
			assert.Equal(t, http.StatusOK, retryCode)
			assert.Equal(t, []string{"backup"}, retryHits, "看到第二次断流错误帧瞬间续发同一对话必须已写好避让并走备用")
		})

		t.Run(tc.name+"/client_disconnect_on_error_frame_counts_once_and_avoids", func(t *testing.T) {
			// 子验证 A：首断后由别对话成功抵消计数，第二次断流读到错误帧立刻取消 context -> 避让生效 + 故障已计数（3 秒后再断流即冷却）。
			env := newCooldownPolicyEnv(t, "errframe-cancel-cool-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })
			require.Equal(t, http.StatusOK, sendNormal(env, tc.proto, "conv-cancel-err").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			env.router.ServeHTTP(httptest.NewRecorder(), env.newProtocolRequest(context.Background(), tc.proto, "conv-cancel-err", true))
			require.Equal(t, []string{"primary"}, env.takeHits())
			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, sendNormal(env, tc.proto, "conv-cancel-clear").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			reqCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w := &onErrorFrameWriter{
				ResponseRecorder: httptest.NewRecorder(),
				needle:           tc.errNeedle,
				onHit:            cancel,
			}
			env.router.ServeHTTP(w, env.newProtocolRequest(reqCtx, tc.proto, "conv-cancel-err", true))
			require.True(t, w.fired, "应观测到断流错误帧写出")
			require.Error(t, reqCtx.Err(), "客户端应在看到错误帧时立即取消")
			assert.Equal(t, []string{"primary"}, env.takeHits())

			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.False(t, cooling, "单次断流不应立即冷却")

			// 同一对话下一轮仍走备用（避让已生效）。
			wNext := sendNormal(env, tc.proto, "conv-cancel-err")
			require.Equal(t, http.StatusOK, wNext.Code)
			assert.Equal(t, []string{"backup"}, env.takeHits(), "客户端收到错误帧立刻断开后，避让仍必须生效")

			// 3 秒后另一对话在主渠道再次断流 -> 证明前面那次断流已经计入观测窗口，现在触发冷却。
			env.clock.Advance(3 * time.Second)
			env.router.ServeHTTP(httptest.NewRecorder(), env.newProtocolRequest(context.Background(), tc.proto, "conv-second-drop", true))
			_, cooling = service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling, "读到错误帧就断开的断流必须已计数，3 秒后再断流应冷却渠道")

			// 子验证 B：证明只计了一次（不是两次）——1 次成功即可抵消归零，3 秒后再断流不冷却。
			env2 := newCooldownPolicyEnv(t, "errframe-cancel-once-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env2)
			}
			env2.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			env2.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })
			reqCtx2, cancel2 := context.WithCancel(context.Background())
			defer cancel2()
			wOnce := &onErrorFrameWriter{
				ResponseRecorder: httptest.NewRecorder(),
				needle:           tc.errNeedle,
				onHit:            cancel2,
			}
			env2.router.ServeHTTP(wOnce, env2.newProtocolRequest(reqCtx2, tc.proto, "conv-once", true))
			require.True(t, wOnce.fired)
			require.Equal(t, []string{"primary"}, env2.takeHits())

			// 1 秒后用另一条对话在主渠道成功 1 次：若前面只计了 1 次则归零；若误计 2 次则剩余 1 次会导致下方冷却。
			env2.clock.Advance(1 * time.Second)
			env2.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, sendNormal(env2, tc.proto, "conv-clear-once").Code)
			require.Equal(t, []string{"primary"}, env2.takeHits())

			env2.clock.Advance(3 * time.Second)
			env2.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			env2.router.ServeHTTP(httptest.NewRecorder(), env2.newProtocolRequest(context.Background(), tc.proto, "conv-after-clear", true))
			_, cooling = service.GetChannelSoftCooldown(nil, env2.channels[0].Id, env2.modelName)
			assert.False(t, cooling, "单次断流只能计数一次，1 次成功后 3 秒再断流不得冷却")
		})
	}
}

// 已知取舍（Chat、Responses、Claude 及 Chat+miniredis）：同一对话更早开始的请求 A 在 B 断流后才在主渠道成功，会盖掉避让标记，
// 这条对话下一轮提前回主渠道（那里刚成功过、通常还有缓存）。其他对话不受影响，A 也不抵消断流计数，反复断流仍停用渠道。
func TestStreamBreakLatePrimarySuccessReturnsConversationAndKeepsFailureCount(t *testing.T) {
	type protoCase struct {
		name        string
		proto       string
		useRedis    bool
		setup       func(env *cooldownPolicyEnv)
		writeOK     func(w http.ResponseWriter, text string)
		writeBroken func(w http.ResponseWriter)
	}
	cases := []protoCase{
		{
			name:    "chat",
			proto:   "chat",
			writeOK: writeOpenAIChatOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
			},
		},
		{
			name:     "chat_redis",
			proto:    "chat",
			useRedis: true,
			writeOK:  writeOpenAIChatOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
			},
		},
		{
			name:    "responses",
			proto:   "responses",
			setup:   func(env *cooldownPolicyEnv) { env.enableTworkResponses() },
			writeOK: writeResponsesStreamOK,
			writeBroken: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"写了一半\"}\n\n"+
					`data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"upstream dropped"}}}`+"\n\n")
			},
		},
		{
			name:    "claude",
			proto:   "claude",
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
		},
	}

	sendReq := func(env *cooldownPolicyEnv, proto, session string, stream bool) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		env.router.ServeHTTP(w, env.newProtocolRequest(context.Background(), proto, session, stream))
		return w
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "late-primary-e2e-"+tc.name, 2, 5, false)
			if tc.setup != nil {
				tc.setup(env)
			}
			if tc.useRedis {
				_, _ = useMiniRedisForCooldownPolicyTest(t)
			}
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			env.setBackup(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "备用渠道回复") })

			// 预热：建立同对话与另一对话对主渠道的粘性。
			require.Equal(t, http.StatusOK, sendReq(env, tc.proto, "conv-race", tc.proto != "chat").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())
			require.Equal(t, http.StatusOK, sendReq(env, tc.proto, "conv-other", tc.proto != "chat").Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 先断过一次，后面 B 再断才会写避让；一次成功抵消整渠道计数。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = sendReq(env, tc.proto, "conv-race", true)
			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			require.Equal(t, http.StatusOK, sendReq(env, tc.proto, "conv-other", tc.proto != "chat").Code)
			env.clock.Advance(time.Second)
			_ = env.takeHits()

			// 请求 A 先在主渠道开始并挂住；请求 B 随后进入主渠道并断流写避让标记。
			aEntered := make(chan struct{})
			releaseA := make(chan struct{})
			var primaryCalls atomic.Int32
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				if primaryCalls.Add(1) == 1 {
					close(aEntered)
					<-releaseA
					tc.writeOK(w, "主渠道回复")
					return
				}
				tc.writeBroken(w)
			})

			aDone := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				aDone <- sendReq(env, tc.proto, "conv-race", tc.proto != "chat")
			}()
			<-aEntered

			env.clock.Advance(time.Second) // A 早于断流开始
			wB := sendReq(env, tc.proto, "conv-race", true)
			assert.Contains(t, wB.Body.String(), "写了一半")
			adminB, _ := env.lastLogSnapshot()
			scB, _ := adminB["soft_cooldown"].(map[string]interface{})
			assert.Equal(t, "switch", scB["stream_break_action"], "B 应已写避让")

			// A 在 B 写完避让标记后才成功返回。
			close(releaseA)
			wA := <-aDone
			require.Equal(t, http.StatusOK, wA.Code)
			_ = env.takeHits()

			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeOK(w, "主渠道回复") })
			wNext := sendReq(env, tc.proto, "conv-race", tc.proto != "chat")
			require.Equal(t, http.StatusOK, wNext.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "A 晚成功后这条对话提前回主渠道")

			wOther := sendReq(env, tc.proto, "conv-other", tc.proto != "chat")
			require.Equal(t, http.StatusOK, wOther.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "其他对话仍应走主渠道")

			// A 早于首次断流开始，不抵消计数：3 秒后再断流一次仍停用整个渠道（上面两条与断流同一时刻开始，也不抵消）。
			env.clock.Advance(3 * time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) { tc.writeBroken(w) })
			_ = sendReq(env, tc.proto, "conv-other", true)
			_, cooling := service.GetChannelSoftCooldown(nil, env.channels[0].Id, env.modelName)
			assert.True(t, cooling, "较早请求晚成功不能抵消断流计数")
		})
	}
}

// ⑩ 避让不占用原渠道的恢复试探名额（经真实 Relay+Distribute 路由，覆盖内存与 miniredis）。
func TestStreamBreakAvoidanceDoesNotConsumePrimaryRecoveryProbeLease(t *testing.T) {
	for _, useRedis := range []bool{false, true} {
		name := "memory"
		if useRedis {
			name = "redis"
		}
		t.Run(name, func(t *testing.T) {
			env := newCooldownPolicyEnv(t, "stream-avoid-probe-"+name, 2, 5, false)
			if useRedis {
				_, _ = useMiniRedisForCooldownPolicyTest(t)
			}

			// t=0s 首断，t=1s 另一对话成功抵消计数，t=2s 再断 -> 写 60s 避让标记，主渠道不冷却。
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
			})
			env.sendChat("conv-avoid", true)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(nil)
			require.Equal(t, http.StatusOK, env.sendChat("conv-clear-obs", false).Code)
			require.Equal(t, []string{"primary"}, env.takeHits())

			env.clock.Advance(time.Second)
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"写了一半\"}}]}\n\n"+
					"data: {\"error\":{\"message\":\"upstream dropped\",\"type\":\"server_error\"}}\n\n")
			})
			env.sendChat("conv-avoid", true)
			require.Equal(t, []string{"primary"}, env.takeHits())

			// 另由其他请求在 t=0s 触发主渠道 10s 真限流冷却（到期 t=10s，等待恢复试探）。
			operation_setting.GetChannelHealthSetting().SoftFailureCooldownSeconds = 10
			env.setPrimary(func(w http.ResponseWriter, _ *http.Request) {
				writeOpenAIError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "429")
			})
			require.Equal(t, http.StatusOK, env.sendChat("conv-429", false).Code)
			require.Equal(t, []string{"primary", "backup"}, env.takeHits())
			operation_setting.GetChannelHealthSetting().SoftFailureCooldownSeconds = 60

			// t=11s: 主渠道冷却刚到期等待 30s 恢复试探名额；conv-avoid 的 60s 避让标记仍有效。
			env.clock.Advance(11 * time.Second)
			env.setPrimary(nil)

			// conv-avoid 避让主渠道直接走备用，不得调用 GetChannelSoftCooldown 占用恢复试探名额。
			wAvoid := env.sendChat("conv-avoid", false)
			require.Equal(t, http.StatusOK, wAvoid.Code)
			assert.Equal(t, []string{"backup"}, env.takeHits())

			// 紧接着另一条对话在同一时刻发请求，仍能领到主渠道的恢复试探名额并打到主渠道。
			wProbe := env.sendChat("conv-probe", false)
			require.Equal(t, http.StatusOK, wProbe.Code)
			assert.Equal(t, []string{"primary"}, env.takeHits(), "避让不能占用原渠道的恢复试探名额")
		})
	}
}
