package controller

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 外部工具拿令牌直连、模型只挂在 OMP 渠道上：同一段对话连续请求都要成功，并且一直留在第一次成功的渠道，
// 哪怕之后出现了优先级更高的渠道（换渠道会丢掉上游缓存）。反馈 #334：修复前成功与 503 严格交替。
func TestExternalConversationStaysOnOneOMPChannel(t *testing.T) {
	const tokenID = 8701
	for _, tc := range []struct {
		path, modelPrefix, wire, body, reply string
		channelType                          int
		format                               types.RelayFormat
	}{
		{
			path: "/v1/responses", modelPrefix: "gpt-external", wire: "responses",
			body:        `{"model":%q,"input":"hi","store":false,"prompt_cache_key":"dsh-1"}`,
			reply:       `{"id":"r1","object":"response","status":"completed","output":[{"type":"message","id":"m1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":3,"output_tokens":1,"total_tokens":4}}`,
			channelType: constant.ChannelTypeOpenAI, format: types.RelayFormatOpenAIResponses,
		},
		{
			path: "/v1/chat/completions", modelPrefix: "kimi-external", wire: "chat-completions",
			body:        `{"model":%q,"messages":[{"role":"user","content":"hi"}],"prompt_cache_key":"dsh-2"}`,
			reply:       `{"id":"c1","object":"chat.completion","created":1,"model":"x","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`,
			channelType: constant.ChannelTypeOpenAI, format: types.RelayFormatOpenAI,
		},
		{
			path: "/v1/messages", modelPrefix: "claude-external", wire: "anthropic-messages",
			body:        `{"model":%q,"max_tokens":16,"messages":[{"role":"user","content":"hi"}],"metadata":{"user_id":"dsh-3"}}`,
			reply:       `{"id":"m1","type":"message","role":"assistant","model":"x","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}`,
			channelType: constant.ChannelTypeAnthropic, format: types.RelayFormatClaude,
		},
	} {
		t.Run(tc.path, func(t *testing.T) {
			require.NoError(t, i18n.Init())
			service.InitTokenEncoders()
			name := uniqueRelaySoftCooldownModelName(tc.modelPrefix)
			channels := setupRelaySoftCooldownChannels(t, name, 2, 2, 5)
			require.NoError(t, model.DB.AutoMigrate(&model.TokenModelChannel{}))
			for _, channel := range channels {
				require.NoError(t, model.DB.Model(channel).Updates(map[string]any{
					"type": tc.channelType, "setting": `{"twork_runtime":"omp","twork_wire_api":"` + tc.wire + `"}`,
				}).Error)
				require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: tokenID, ModelId: name, ChannelId: channel.Id}).Error)
			}
			model.InitChannelCache()

			if service.GetHttpClient() == nil {
				service.InitHttpClient()
			}
			client := service.GetHttpClient()
			previousTransport := client.Transport
			t.Cleanup(func() { client.Transport = previousTransport })
			var hosts []string
			client.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				hosts = append(hosts, req.URL.Host)
				return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(tc.reply)), Request: req}, nil
			})

			gin.SetMode(gin.TestMode)
			router := gin.New()
			router.Use(func(c *gin.Context) {
				common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
				common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
				common.SetContextKey(c, constant.ContextKeyTokenId, tokenID)
				common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
			}, middleware.Distribute())
			router.POST(tc.path, func(c *gin.Context) { Relay(c, tc.format) })
			send := func() int {
				req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(fmt.Sprintf(tc.body, name)))
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				router.ServeHTTP(w, req)
				return w.Code
			}

			codes := []int{send()}
			// 第一次成功后把另一个渠道提到更高优先级：只有绑定真的生效，后面的请求才会留在原渠道。
			require.NoError(t, model.DB.Model(channels[1]).Update("priority", 99).Error)
			model.InitChannelCache()
			for range 4 {
				codes = append(codes, send())
			}

			assert.Equal(t, []int{200, 200, 200, 200, 200}, codes)
			assert.Equal(t, []string{"channel-9700.test", "channel-9700.test", "channel-9700.test", "channel-9700.test", "channel-9700.test"}, hosts)
		})
	}
}
