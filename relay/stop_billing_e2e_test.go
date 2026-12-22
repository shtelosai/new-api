package relay_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relay/channel/claude"
	"github.com/QuantumNous/new-api/relay/channel/gemini"
	"github.com/QuantumNous/new-api/relay/channel/openai"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/types"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// signalResponseWriter 包装 ResponseRecorder，首次写出非空数据时通知测试触发客户端断开。
type signalResponseWriter struct {
	*httptest.ResponseRecorder
	once sync.Once
	ch   chan struct{}
}

func (w *signalResponseWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(p)
	if n > 0 {
		w.once.Do(func() { close(w.ch) })
	}
	return n, err
}

var initEncodersOnce sync.Once

func setupStopBillingTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	initEncodersOnce.Do(func() {
		common.RedisEnabled = false
		service.InitTokenEncoders()
	})
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)

	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Channel{}, &model.Log{}))

	origDB := model.DB
	origLogDB := model.LOG_DB
	origMainType := common.MainDatabaseType()
	origLogType := common.LogDatabaseType()
	origLogConsume := common.LogConsumeEnabled
	origDataExport := common.DataExportEnabled
	origBatch := common.BatchUpdateEnabled
	origTimeout := constant.StreamingTimeout

	model.DB = db
	model.LOG_DB = db
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	common.LogConsumeEnabled = true
	common.DataExportEnabled = false
	common.BatchUpdateEnabled = false
	constant.StreamingTimeout = 300

	t.Cleanup(func() {
		model.DB = origDB
		model.LOG_DB = origLogDB
		common.SetDatabaseTypes(origMainType, origLogType)
		common.LogConsumeEnabled = origLogConsume
		common.DataExportEnabled = origDataExport
		common.BatchUpdateEnabled = origBatch
		constant.StreamingTimeout = origTimeout
		_ = sqlDB.Close()
	})
	return db
}

// TestStopBillingE2E 端到端复现：用户中途停止回复、上游发出一小段内容后客户端断开且未返回用量时，
// 依据同一会话上一条真实消费记录推算输入总量与缓存命中。
func TestStopBillingE2E(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const session = "0123456789abcdef0123456789abcdef"

	cases := []struct {
		name              string
		id                int
		modelName         string
		requestPath       string
		relayMode         int
		relayFormat       types.RelayFormat
		channelType       int
		priceData         types.PriceData
		prevLog           model.Log
		estPromptTokens   int
		streamChunks      []string
		runStream         func(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError)
		wantQuota         int
		wantPromptTokens  int
		wantCompletion    int
		wantCacheTokens   int
		wantPrevTotal     int
		wantPrevCached    int
		wantPrevEst       int
		wantUnrefQuota    int
		wantPrevRequestID string
	}{
		{
			name:        "Chat流中途断开引用上一条真实缓存命中",
			id:          101,
			modelName:   "gpt-5.2",
			requestPath: "/v1/chat/completions",
			relayMode:   relayconstant.RelayModeChatCompletions,
			relayFormat: types.RelayFormatOpenAI,
			channelType: constant.ChannelTypeOpenAI,
			priceData: types.PriceData{
				ModelRatio:      4,
				CacheRatio:      0.25,
				CompletionRatio: 3.5,
				GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
			},
			prevLog: model.Log{
				RequestId:        "req-prev-chat",
				PromptTokens:     328600,
				CompletionTokens: 120,
				Other: common.MapToJsonStr(map[string]any{
					"twork_session": session,
					"cache_tokens":  328384,
					"admin_info": map[string]any{
						"estimated_prompt_tokens": 303000,
					},
				}),
			},
			estPromptTokens: 304028,
			streamChunks: []string{
				`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"gpt-5.2","choices":[{"index":0,"delta":{"role":"assistant","content":"好"}}]}` + "\n\n",
				`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"gpt-5.2","choices":[{"index":0,"delta":{"content":""}}]}` + "\n\n",
			},
			runStream: func(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError) {
				return openai.OaiStreamHandler(c, info, resp)
			},
			wantQuota:         333374,
			wantPromptTokens:  329628,
			wantCompletion:    1,
			wantCacheTokens:   328384,
			wantPrevTotal:     328600,
			wantPrevCached:    328384,
			wantPrevEst:       303000,
			wantUnrefQuota:    1216126,
			wantPrevRequestID: "req-prev-chat",
		},
		{
			name:        "原生Responses流中途断开引用上一条真实缓存命中",
			id:          102,
			modelName:   "gpt-5.2",
			requestPath: "/v1/responses",
			relayMode:   relayconstant.RelayModeResponses,
			relayFormat: types.RelayFormatOpenAIResponses,
			channelType: constant.ChannelTypeOpenAI,
			priceData: types.PriceData{
				ModelRatio:      2,
				CacheRatio:      0.1,
				CompletionRatio: 4,
				GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
			},
			prevLog: model.Log{
				RequestId:        "req-prev-responses",
				PromptTokens:     100000,
				CompletionTokens: 50,
				Other: common.MapToJsonStr(map[string]any{
					"twork_session": session,
					"cache_tokens":  90000,
					"admin_info": map[string]any{
						"estimated_prompt_tokens": 95000,
					},
				}),
			},
			estPromptTokens: 96000,
			streamChunks: []string{
				`data: {"type":"response.output_text.delta","delta":"hi"}` + "\n\n",
			},
			runStream: func(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError) {
				return openai.OaiResponsesStreamHandler(c, info, resp)
			},
			wantQuota:         40008,
			wantPromptTokens:  101000,
			wantCompletion:    1,
			wantCacheTokens:   90000,
			wantPrevTotal:     100000,
			wantPrevCached:    90000,
			wantPrevEst:       95000,
			wantUnrefQuota:    192008,
			wantPrevRequestID: "req-prev-responses",
		},
		{
			name:        "Claude流message_start无用量且中途断开引用上一条真实缓存命中",
			id:          103,
			modelName:   "claude-sonnet-4-5",
			requestPath: "/v1/messages",
			relayMode:   relayconstant.RelayModeChatCompletions,
			relayFormat: types.RelayFormatClaude,
			channelType: constant.ChannelTypeAnthropic,
			priceData: types.PriceData{
				ModelRatio:         1.5,
				CacheRatio:         0.1,
				CompletionRatio:    5,
				CacheCreationRatio: 1.25,
				GroupRatioInfo:     types.GroupRatioInfo{GroupRatio: 1},
			},
			prevLog: model.Log{
				RequestId:        "req-prev-claude",
				PromptTokens:     200,
				CompletionTokens: 80,
				Other: common.MapToJsonStr(map[string]any{
					"twork_session":         session,
					"usage_semantic":        "anthropic",
					"cache_tokens":          80000,
					"cache_write_tokens":    5000,
					"cache_creation_tokens": 5000,
					"admin_info": map[string]any{
						"estimated_prompt_tokens": 82000,
					},
				}),
			},
			estPromptTokens: 83000,
			streamChunks: []string{
				`data: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-5","content":[]}}` + "\n\n",
				`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}` + "\n\n",
			},
			runStream: func(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError) {
				return claude.ClaudeStreamHandler(c, resp, info)
			},
			// 注：现有 HandleStreamFinalResponse 通过 buildMessageDeltaPatchUsage(nil, claudeInfo) 构造 BillingUsage，
			// 未带入 fallback 的 CompletionTokens，因此此处按实际落库行为断言 CompletionTokens=0。
			wantQuota:         21300,
			wantPromptTokens:  6200,
			wantCompletion:    0,
			wantCacheTokens:   80000,
			wantPrevTotal:     85200,
			wantPrevCached:    80000,
			wantPrevEst:       82000,
			wantUnrefQuota:    124500,
			wantPrevRequestID: "req-prev-claude",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := setupStopBillingTestDB(t)
			now := time.Now()

			require.NoError(t, db.Create(&model.User{
				Id: tc.id, Username: tc.name, AffCode: tc.modelName, Status: common.UserStatusEnabled, Quota: 10000000,
			}).Error)
			require.NoError(t, db.Create(&model.Token{
				Id: tc.id, UserId: tc.id, Key: tc.modelName, Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000,
			}).Error)
			require.NoError(t, db.Create(&model.Channel{
				Id: tc.id, Name: tc.name, Type: tc.channelType, Key: "test-key",
			}).Error)

			prev := tc.prevLog
			prev.UserId = tc.id
			prev.TokenId = tc.id
			prev.ChannelId = tc.id
			prev.ModelName = tc.modelName
			prev.Type = model.LogTypeConsume
			prev.CreatedAt = now.Unix() - 30
			require.NoError(t, db.Create(&prev).Error)

			wroteCh := make(chan struct{})
			writer := &signalResponseWriter{
				ResponseRecorder: httptest.NewRecorder(),
				ch:               wroteCh,
			}
			ctx, _ := gin.CreateTestContext(writer)
			reqCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx.Request = httptest.NewRequest(http.MethodPost, tc.requestPath, nil).WithContext(reqCtx)
			ctx.Set(common.TworkUsageContextKey, common.TworkUsage{Session: session})
			ctx.Set(common.RequestIdKey, "req-curr-"+tc.prevLog.RequestId)

			info := &relaycommon.RelayInfo{
				UserId:                  tc.id,
				TokenId:                 tc.id,
				OriginModelName:         tc.modelName,
				RelayMode:               tc.relayMode,
				RelayFormat:             tc.relayFormat,
				FinalRequestRelayFormat: tc.relayFormat,
				IsStream:                true,
				DisablePing:             true,
				StartTime:               now,
				ChannelMeta: &relaycommon.ChannelMeta{
					ChannelId:         tc.id,
					ChannelType:       tc.channelType,
					UpstreamModelName: tc.modelName,
				},
				PriceData: tc.priceData,
			}
			info.SetEstimatePromptTokens(tc.estPromptTokens)

			pr, pw := io.Pipe()
			t.Cleanup(func() { _ = pw.Close() })
			go func() {
				for _, chunk := range tc.streamChunks {
					_, _ = pw.Write([]byte(chunk))
				}
				<-wroteCh
				cancel()
			}()

			resp := &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       pr,
			}

			usage, apiErr := tc.runStream(ctx, info, resp)
			require.Nil(t, apiErr)
			require.NotNil(t, usage)
			require.ErrorIs(t, ctx.Request.Context().Err(), context.Canceled, "客户端应已断开")

			service.PostTextConsumeQuota(ctx, info, usage, nil)

			var gotLog model.Log
			require.NoError(t, db.Where("request_id = ?", "req-curr-"+tc.prevLog.RequestId).First(&gotLog).Error)

			var other map[string]any
			require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
			adminInfo, ok := other["admin_info"].(map[string]any)
			require.True(t, ok, "日志必须包含 admin_info")

			assert.Equal(t, tc.wantQuota, gotLog.Quota, "应按上一条真实命中推算扣费")
			assert.Equal(t, tc.wantPromptTokens, gotLog.PromptTokens)
			assert.Equal(t, tc.wantCompletion, gotLog.CompletionTokens)
			assert.Equal(t, float64(tc.wantCacheTokens), other["cache_tokens"])
			assert.Equal(t, true, adminInfo["local_count_tokens"])
			assert.Equal(t, true, adminInfo["prompt_tokens_estimated"])
			assert.Equal(t, "local-previous-usage", adminInfo["usage_billing_path"])
			assert.Equal(t, float64(tc.estPromptTokens), adminInfo["estimated_prompt_tokens"])

			ref, ok := adminInfo["local_usage_reference"].(map[string]any)
			require.True(t, ok, "采用上一条参考时应写入 local_usage_reference")
			assert.Equal(t, tc.wantPrevRequestID, ref["request_id"])
			assert.Equal(t, float64(tc.wantPrevTotal), ref["prompt_tokens"])
			assert.Equal(t, float64(tc.wantPrevCached), ref["cache_tokens"])
			assert.Equal(t, float64(tc.wantPrevEst), ref["estimated_prompt_tokens"])
			assert.Equal(t, float64(tc.wantUnrefQuota), ref["unreferenced_quota"])
		})
	}
}

// TestStopBillingE2E_GeminiRealPromptEstimatedCompletion 验证 Gemini 流只有输出是本地估算、
// 输入是上游真实上报时，PromptEstimated 保持 false，不会引用上一条缓存命中改算费用。
func TestStopBillingE2E_GeminiRealPromptEstimatedCompletion(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const session = "abcdef0123456789abcdef0123456789"
	const id = 104
	const modelName = "gemini-2.5-pro"

	db := setupStopBillingTestDB(t)
	now := time.Now()

	require.NoError(t, db.Create(&model.User{
		Id: id, Username: "gemini-user", AffCode: "gemini", Status: common.UserStatusEnabled, Quota: 10000000,
	}).Error)
	require.NoError(t, db.Create(&model.Token{
		Id: id, UserId: id, Key: "gemini-key", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000,
	}).Error)
	require.NoError(t, db.Create(&model.Channel{
		Id: id, Name: "gemini-ch", Type: constant.ChannelTypeGemini, Key: "test-key",
	}).Error)

	// 写入一条带高缓存命中的上一条真实日志，用于证明不会错误引用它。
	require.NoError(t, db.Create(&model.Log{
		UserId:           id,
		TokenId:          id,
		ChannelId:        id,
		ModelName:        modelName,
		Type:             model.LogTypeConsume,
		CreatedAt:        now.Unix() - 20,
		RequestId:        "req-prev-gemini",
		PromptTokens:     50000,
		CompletionTokens: 100,
		Other: common.MapToJsonStr(map[string]any{
			"twork_session": session,
			"cache_tokens":  45000,
			"admin_info": map[string]any{
				"estimated_prompt_tokens": 48000,
			},
		}),
	}).Error)

	wroteCh := make(chan struct{})
	writer := &signalResponseWriter{
		ResponseRecorder: httptest.NewRecorder(),
		ch:               wroteCh,
	}
	ctx, _ := gin.CreateTestContext(writer)
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(reqCtx)
	ctx.Set(common.TworkUsageContextKey, common.TworkUsage{Session: session})
	ctx.Set(common.RequestIdKey, "req-curr-gemini")

	info := &relaycommon.RelayInfo{
		UserId:                  id,
		TokenId:                 id,
		OriginModelName:         modelName,
		RelayMode:               relayconstant.RelayModeChatCompletions,
		RelayFormat:             types.RelayFormatOpenAI,
		FinalRequestRelayFormat: types.RelayFormatGemini,
		IsStream:                true,
		DisablePing:             true,
		StartTime:               now,
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:         id,
			ChannelType:       constant.ChannelTypeGemini,
			UpstreamModelName: modelName,
		},
		PriceData: types.PriceData{
			ModelRatio:      2,
			CacheRatio:      0.1,
			CompletionRatio: 5,
			GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
		},
	}
	info.SetEstimatePromptTokens(49000)

	// 上游已返回真实 promptTokenCount=50000（无缓存命中），candidatesTokenCount=0，发出一字后客户端断开。
	chunk := `data: {"candidates":[{"content":{"role":"model","parts":[{"text":"好"}]}}],"usageMetadata":{"promptTokenCount":50000,"candidatesTokenCount":0,"totalTokenCount":50000}}` + "\n\n"
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	go func() {
		_, _ = pw.Write([]byte(chunk))
		<-wroteCh
		cancel()
	}()

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       pr,
	}

	usage, apiErr := gemini.GeminiChatStreamHandler(ctx, info, resp)
	require.Nil(t, apiErr)
	require.NotNil(t, usage)
	assert.False(t, usage.PromptEstimated, "Gemini 真实输入+估算输出不应标记 PromptEstimated")
	assert.Equal(t, 50000, usage.PromptTokens)
	assert.Equal(t, 1, usage.CompletionTokens)

	service.PostTextConsumeQuota(ctx, info, usage, nil)

	var gotLog model.Log
	require.NoError(t, db.Where("request_id = ?", "req-curr-gemini").First(&gotLog).Error)

	// (50000 + 1*5) * 2 = 100010，不引用上一条的 45000 缓存命中。
	assert.Equal(t, 100010, gotLog.Quota)
	assert.Equal(t, 50000, gotLog.PromptTokens)
	assert.Equal(t, 1, gotLog.CompletionTokens)

	var other map[string]any
	require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
	assert.Equal(t, float64(0), other["cache_tokens"])
	adminInfo, ok := other["admin_info"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "local", adminInfo["usage_billing_path"])
	assert.NotContains(t, adminInfo, "prompt_tokens_estimated")
	assert.NotContains(t, adminInfo, "local_usage_reference")
}

// TestStopBillingE2E_GeminiNoMetadataInfersPreviousUsage 验证 Gemini 流完全未返回 usageMetadata
// （经 attachEstimatedGeminiBillingUsage 构造估算 BillingUsage）时，依然能引用上一条真实缓存命中推算。
func TestStopBillingE2E_GeminiNoMetadataInfersPreviousUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const session = "fedcba9876543210fedcba9876543210"
	const id = 105
	const modelName = "gemini-2.5-pro"

	db := setupStopBillingTestDB(t)
	now := time.Now()

	require.NoError(t, db.Create(&model.User{
		Id: id, Username: "gemini-nometadata", AffCode: "gemini-nm", Status: common.UserStatusEnabled, Quota: 10000000,
	}).Error)
	require.NoError(t, db.Create(&model.Token{
		Id: id, UserId: id, Key: "gemini-nm-key", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000,
	}).Error)
	require.NoError(t, db.Create(&model.Channel{
		Id: id, Name: "gemini-nm-ch", Type: constant.ChannelTypeGemini, Key: "test-key",
	}).Error)

	require.NoError(t, db.Create(&model.Log{
		UserId:           id,
		TokenId:          id,
		ChannelId:        id,
		ModelName:        modelName,
		Type:             model.LogTypeConsume,
		CreatedAt:        now.Unix() - 20,
		RequestId:        "req-prev-gemini-nm",
		PromptTokens:     50000,
		CompletionTokens: 100,
		Other: common.MapToJsonStr(map[string]any{
			"twork_session": session,
			"cache_tokens":  45000,
			"admin_info": map[string]any{
				"estimated_prompt_tokens": 48000,
			},
		}),
	}).Error)

	wroteCh := make(chan struct{})
	writer := &signalResponseWriter{
		ResponseRecorder: httptest.NewRecorder(),
		ch:               wroteCh,
	}
	ctx, _ := gin.CreateTestContext(writer)
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(reqCtx)
	ctx.Set(common.TworkUsageContextKey, common.TworkUsage{Session: session})
	ctx.Set(common.RequestIdKey, "req-curr-gemini-nm")

	info := &relaycommon.RelayInfo{
		UserId:                  id,
		TokenId:                 id,
		OriginModelName:         modelName,
		RelayMode:               relayconstant.RelayModeChatCompletions,
		RelayFormat:             types.RelayFormatOpenAI,
		FinalRequestRelayFormat: types.RelayFormatGemini,
		IsStream:                true,
		DisablePing:             true,
		StartTime:               now,
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:         id,
			ChannelType:       constant.ChannelTypeGemini,
			UpstreamModelName: modelName,
		},
		PriceData: types.PriceData{
			ModelRatio:      2,
			CacheRatio:      0.1,
			CompletionRatio: 5,
			GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
		},
	}
	info.SetEstimatePromptTokens(49000)

	// 上游完全未返回 usageMetadata，发出一字后客户端断开。
	chunk := `data: {"candidates":[{"content":{"role":"model","parts":[{"text":"好"}]}}]}` + "\n\n"
	pr, pw := io.Pipe()
	t.Cleanup(func() { _ = pw.Close() })
	go func() {
		_, _ = pw.Write([]byte(chunk))
		<-wroteCh
		cancel()
	}()

	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       pr,
	}

	usage, apiErr := gemini.GeminiChatStreamHandler(ctx, info, resp)
	require.Nil(t, apiErr)
	require.NotNil(t, usage)
	assert.True(t, usage.PromptEstimated)
	require.NotNil(t, usage.BillingUsage)

	service.PostTextConsumeQuota(ctx, info, usage, nil)

	var gotLog model.Log
	require.NoError(t, db.Where("request_id = ?", "req-curr-gemini-nm").First(&gotLog).Error)

	// total = 50000 + (49000 - 48000) = 51000, cached = 45000, uncached = 6000
	// quota = (6000 + 45000*0.1 + 1*5) * 2 = 10505 * 2 = 21010
	// 原价 = (49000 + 5) * 2 = 98010
	assert.Equal(t, 21010, gotLog.Quota)
	assert.Equal(t, 51000, gotLog.PromptTokens)
	assert.Equal(t, 1, gotLog.CompletionTokens)

	var other map[string]any
	require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
	assert.Equal(t, float64(45000), other["cache_tokens"])
	adminInfo, ok := other["admin_info"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, true, adminInfo["prompt_tokens_estimated"])
	assert.Equal(t, "local-previous-usage", adminInfo["usage_billing_path"])
	ref, ok := adminInfo["local_usage_reference"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "req-prev-gemini-nm", ref["request_id"])
	assert.Equal(t, float64(98010), ref["unreferenced_quota"])
}
