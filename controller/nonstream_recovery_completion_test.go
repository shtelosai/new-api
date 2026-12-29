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
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/relay/channel/claude"
	"github.com/QuantumNous/new-api/relay/channel/openai"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cancelAfterBodyWrite struct {
	gin.ResponseWriter
	cancel context.CancelFunc
}

func (w cancelAfterBodyWrite) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	w.cancel()
	return n, err
}

func TestNonStreamRecoveryAfterValidatedBodyIsDelivered(t *testing.T) {
	const valid = `{"object":"list","data":[{"object":"embedding","index":0,"embedding":[0.1,0.2]}],"usage":{"prompt_tokens":2,"total_tokens":2}}`
	for _, tc := range []struct {
		name         string
		body         string
		mode         int
		cancelBefore bool
		broken       bool
		wantError    bool
		wantComplete bool
	}{
		{name: "complete embedding delivered before disconnect", body: valid, mode: relayconstant.RelayModeEmbeddings, wantComplete: true},
		{name: "client abandoned before response", body: valid, mode: relayconstant.RelayModeEmbeddings, cancelBefore: true},
		{name: "partial body", body: valid, mode: relayconstant.RelayModeEmbeddings, broken: true, wantError: true},
		{name: "invalid JSON", body: `{"data":`, mode: relayconstant.RelayModeEmbeddings, wantError: true},
		{name: "upstream error in 200", body: `{"error":{"type":"server_error","message":"unavailable"}}`, mode: relayconstant.RelayModeEmbeddings, wantError: true},
		{name: "complete chat delivered before disconnect", body: chatOKBody, mode: relayconstant.RelayModeChatCompletions, wantComplete: true},
		{name: "chat abandoned before response", body: chatOKBody, mode: relayconstant.RelayModeChatCompletions, cancelBefore: true},
		{name: "chat error without type in 200", body: `{"error":{"code":429,"message":"rate limited"}}`, mode: relayconstant.RelayModeChatCompletions},
		{name: "partial chat body", body: chatOKBody, mode: relayconstant.RelayModeChatCompletions, broken: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/embeddings", nil).WithContext(ctx)
			c.Writer = cancelAfterBodyWrite{ResponseWriter: c.Writer, cancel: cancel}
			if tc.cancelBefore {
				cancel()
			}
			info := &relaycommon.RelayInfo{
				RelayMode: tc.mode, RelayFormat: types.RelayFormatOpenAI,
				ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeOpenAI, UpstreamModelName: "nonstream-test"},
			}
			var body io.Reader = strings.NewReader(tc.body)
			if tc.broken {
				body = &brokenReader{data: body}
			}
			_, err := openai.OpenaiHandler(c, info, &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(body)})
			if tc.wantError {
				require.NotNil(t, err)
				cancel()
			} else {
				require.Nil(t, err)
			}
			assert.Equal(t, tc.wantComplete, relayUpstreamFinished(c, info))
			if tc.wantComplete {
				resetAttemptStreamState(c)
				assert.False(t, relayUpstreamFinished(c, info), "完成标记不能跨重试尝试沿用")
			}
		})
	}
}

// P-000907：Nginx 收到完整正文就断开，网关还在结算。冷却到期后试探成功必须立刻恢复原渠道，
// 不能让后续请求继续被挤到备用渠道、每 30 秒才放一条回来。
func TestNonStreamProbeRestoresPriorityChannelWhenProxyClosesAfterBody(t *testing.T) {
	require.NoError(t, i18n.Init())
	service.InitTokenEncoders()
	clock := newFakeCooldownClock(t)
	name := uniqueRelaySoftCooldownModelName("deepseek-nonstream-recovery")
	setupRelaySoftCooldownChannels(t, name, 2, 2, 3)
	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	client := service.GetHttpClient()
	previousTransport := client.Transport
	t.Cleanup(func() { client.Transport = previousTransport })
	var hosts []string
	broken := true
	client.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		hosts = append(hosts, req.URL.Host)
		status, body := 200, `{"id":"msg_1","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`
		if req.URL.Host == "channel-9700.test" && broken {
			status, body = 500, `{"type":"error","error":{"type":"api_error","message":"Internal Server Error"}}`
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
	})

	router := gin.New()
	router.Use(func(c *gin.Context) {
		common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
		ctx, cancel := context.WithCancel(c.Request.Context())
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Writer = cancelAfterBodyWrite{ResponseWriter: c.Writer, cancel: cancel}
		c.Next()
	}, middleware.Distribute())
	router.POST("/v1/chat/completions", func(c *gin.Context) { Relay(c, types.RelayFormatOpenAI) })
	send := func() []string {
		hosts = nil
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hello"}]}`, name)))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		return hosts
	}

	const primary, backup = "channel-9700.test", "channel-9701.test"
	require.Equal(t, []string{primary, backup}, send())
	clock.Advance(3 * time.Second)
	require.Equal(t, []string{primary, backup}, send(), "3 秒后再失败，确认持续故障并冷却")
	broken = false
	require.Equal(t, []string{backup}, send(), "冷却期内走备用")

	clock.Advance(31 * time.Second)
	require.Equal(t, []string{primary}, send(), "冷却到期放一个请求试探")
	for range 3 {
		assert.Equal(t, []string{primary}, send(), "试探成功后全部回到原渠道")
	}
}

// 上游用 200 包着失败时处理函数可能照样返回成功，客户端断开后不能据此恢复渠道。
func TestNonStreamCompletionNeedsTerminalStateFromUpstream(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		claude     bool
		want       bool
	}{
		{name: "Responses 完成", body: `{"id":"r","status":"completed","output":[]}`, want: true},
		{name: "Responses 失败", body: `{"id":"r","status":"failed","error":{"code":"server_error","message":"failed"}}`},
		{name: "Claude 完成", claude: true, body: `{"type":"message","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}`, want: true},
		{name: "Claude 只有无类型错误", claude: true, body: `{"error":{"message":"failed"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx)
			c.Writer = cancelAfterBodyWrite{ResponseWriter: c.Writer, cancel: cancel}
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: "m"}}
			resp := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tc.body))}
			if tc.claude {
				_, _ = claude.ClaudeHandler(c, resp, info)
			} else {
				_, _ = openai.OaiResponsesHandler(c, info, resp)
			}
			cancel()
			assert.Equal(t, tc.want, relayUpstreamFinished(c, info))
		})
	}
}
