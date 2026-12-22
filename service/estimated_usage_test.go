package service

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/types"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

const testEstSession = "11111111222222223333333344444444"
const testEstOtherSession = "aaaaaaaa222222223333333344444444"

// setupIsolatedLogDB 为当前测试建立独立的内存 SQLite 作为 model.LOG_DB，结束后还原。
func setupIsolatedLogDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(&model.Log{}))

	origLogDB := model.LOG_DB
	origLogType := common.LogDatabaseType()
	origLogConsume := common.LogConsumeEnabled
	origDataExport := common.DataExportEnabled

	model.LOG_DB = db
	common.SetLogDatabaseType(common.DatabaseTypeSQLite)
	common.LogConsumeEnabled = true
	common.DataExportEnabled = false

	t.Cleanup(func() {
		model.LOG_DB = origLogDB
		common.SetLogDatabaseType(origLogType)
		common.LogConsumeEnabled = origLogConsume
		common.DataExportEnabled = origDataExport
		_ = sqlDB.Close()
	})
	return db
}

func makeEstimatedBillingContext(reqID string, twork common.TworkUsage, canceled bool, multiKey bool) *gin.Context {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	reqCtx := context.Background()
	if canceled {
		var cancel context.CancelFunc
		reqCtx, cancel = context.WithCancel(reqCtx)
		cancel()
	}
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(reqCtx)
	ctx.Set(common.RequestIdKey, reqID)
	if twork.Session != "" || twork.Aux != "" {
		ctx.Set(common.TworkUsageContextKey, twork)
	}
	if multiKey {
		common.SetContextKey(ctx, constant.ContextKeyChannelIsMultiKey, true)
	}
	return ctx
}

func makeEstimatedRelayInfo(id int, modelName string, start time.Time, est int, price types.PriceData) *relaycommon.RelayInfo {
	info := &relaycommon.RelayInfo{
		UserId:          id,
		TokenId:         id,
		OriginModelName: modelName,
		RelayFormat:     types.RelayFormatOpenAI,
		IsStream:        true,
		StartTime:       start,
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelId:         id,
			ChannelType:       constant.ChannelTypeOpenAI,
			UpstreamModelName: modelName,
		},
		PriceData: price,
	}
	info.SetEstimatePromptTokens(est)
	return info
}

// TestPostTextConsumeQuota_FallbackKeepsOriginalAlgorithm 覆盖所有必须保持原算法的情形（测试项 B）。
func TestPostTextConsumeQuota_FallbackKeepsOriginalAlgorithm(t *testing.T) {
	now := time.Now()
	basePrice := types.PriceData{
		ModelRatio:      4,
		CacheRatio:      0.25,
		CompletionRatio: 3.5,
		GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
	}

	makePrevLog := func(id int, overrides func(*model.Log, map[string]any, map[string]any)) model.Log {
		admin := map[string]any{
			"estimated_prompt_tokens": 303000,
		}
		other := map[string]any{
			"twork_session": testEstSession,
			"cache_tokens":  328384,
			"admin_info":    admin,
		}
		row := model.Log{
			UserId:           id,
			TokenId:          id,
			ChannelId:        id,
			ModelName:        "gpt-5.2",
			Type:             model.LogTypeConsume,
			CreatedAt:        now.Unix() - 30,
			RequestId:        "req-prev",
			PromptTokens:     328600,
			CompletionTokens: 120,
		}
		if overrides != nil {
			overrides(&row, other, admin)
		}
		row.Other = common.MapToJsonStr(other)
		return row
	}

	// 原算法：(304028 + 1*3.5) * 4 = 1216126
	const origQuota = 1216126

	cases := []struct {
		name          string
		twork         common.TworkUsage
		multiKey      bool
		est           int
		closeLogDB    bool
		seedLogs      func(id int) []model.Log
		price         *types.PriceData
		wantQuota     int
		wantPrompt    int
		wantCache     int
		wantBillingBy string
	}{
		{
			name:          "没有session",
			twork:         common.TworkUsage{},
			est:           304028,
			seedLogs:      func(id int) []model.Log { return []model.Log{makePrevLog(id, nil)} },
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:          "没有上一条",
			twork:         common.TworkUsage{Session: testEstSession},
			est:           304028,
			seedLogs:      func(id int) []model.Log { return nil },
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "上一条超过300秒",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(r *model.Log, _ map[string]any, _ map[string]any) {
					r.CreatedAt = now.Unix() - 301
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "换了渠道",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(r *model.Log, _ map[string]any, _ map[string]any) {
					r.ChannelId = id + 999
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "换了模型",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(r *model.Log, _ map[string]any, _ map[string]any) {
					r.ModelName = "gpt-5.1"
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "别人的token",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(r *model.Log, _ map[string]any, _ map[string]any) {
					r.TokenId = id + 888
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "别的会话",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(_ *model.Log, o map[string]any, _ map[string]any) {
					o["twork_session"] = testEstOtherSession
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "aux不同",
			twork: common.TworkUsage{Session: testEstSession, Aux: ""},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(_ *model.Log, o map[string]any, _ map[string]any) {
					o["twork_aux"] = "title"
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "上一条也是本地估算",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(_ *model.Log, _ map[string]any, a map[string]any) {
					a["local_count_tokens"] = true
					a["prompt_tokens_estimated"] = true
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "上一条命中0且不继续往前找",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				// 较旧一条有高命中，但最新一条真实用量命中为 0，必须直接放弃而不再往前找。
				olderWarm := makePrevLog(id, func(r *model.Log, _ map[string]any, _ map[string]any) {
					r.RequestId = "req-older-warm"
					r.CreatedAt = now.Unix() - 60
				})
				newerCold := makePrevLog(id, func(r *model.Log, o map[string]any, _ map[string]any) {
					r.RequestId = "req-newer-cold"
					r.CreatedAt = now.Unix() - 20
					o["cache_tokens"] = 0
				})
				return []model.Log{olderWarm, newerCold}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "本次估算短于上一条est_lt_prevEst",
			twork: common.TworkUsage{Session: testEstSession},
			est:   302999,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, nil)}
			},
			// (302999 + 3.5) * 4 = 1212010
			wantQuota:     1212010,
			wantPrompt:    302999,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "上一条没有estimated_prompt_tokens旧日志",
			twork: common.TworkUsage{Session: testEstSession},
			est:   304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, func(_ *model.Log, _ map[string]any, a map[string]any) {
					delete(a, "estimated_prompt_tokens")
				})}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:     "多密钥渠道不查库",
			twork:    common.TworkUsage{Session: testEstSession},
			multiKey: true,
			est:      304028,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, nil)}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:       "查库失败关掉的DB",
			twork:      common.TworkUsage{Session: testEstSession},
			est:        304028,
			closeLogDB: true,
			seedLogs: func(id int) []model.Log {
				return []model.Log{makePrevLog(id, nil)}
			},
			wantQuota:     origQuota,
			wantPrompt:    304028,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
		{
			name:  "推算结果更贵保持原价",
			twork: common.TworkUsage{Session: testEstSession},
			est:   100000,
			seedLogs: func(id int) []model.Log {
				// 上一条真实总量 300000、命中仅 10000、prevEst 100000：
				// 推算后 (290000 + 10000*0.25 + 3.5)*4 = 1170014 > 原价 (100000+3.5)*4 = 400014。
				return []model.Log{makePrevLog(id, func(r *model.Log, o map[string]any, a map[string]any) {
					r.PromptTokens = 300000
					o["cache_tokens"] = 10000
					a["estimated_prompt_tokens"] = 100000
				})}
			},
			wantQuota:     400014,
			wantPrompt:    100000,
			wantCache:     0,
			wantBillingBy: usageBillingPathLocal,
		},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logDB := setupIsolatedLogDB(t)
			id := 970100 + idx

			require.NoError(t, model.DB.Create(&model.User{
				Id: id, Username: fmt.Sprintf("est_fb_%d", id), AffCode: fmt.Sprintf("est_fb_%d", id), Status: common.UserStatusEnabled, Quota: 10000000,
			}).Error)
			require.NoError(t, model.DB.Create(&model.Token{
				Id: id, UserId: id, Key: fmt.Sprintf("est_fb_%d", id), Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000,
			}).Error)
			require.NoError(t, model.DB.Create(&model.Channel{
				Id: id, Name: fmt.Sprintf("est_fb_%d", id), Type: constant.ChannelTypeOpenAI, Key: "test-key",
			}).Error)
			t.Cleanup(func() {
				model.DB.Delete(&model.User{}, id)
				model.DB.Delete(&model.Token{}, id)
				model.DB.Delete(&model.Channel{}, id)
			})

			for _, row := range tc.seedLogs(id) {
				require.NoError(t, logDB.Create(&row).Error)
			}

			price := basePrice
			if tc.price != nil {
				price = *tc.price
			}

			reqID := fmt.Sprintf("req-fallback-%d", idx)
			ctx := makeEstimatedBillingContext(reqID, tc.twork, true, tc.multiKey)
			info := makeEstimatedRelayInfo(id, "gpt-5.2", now, tc.est, price)
			usage := &dto.Usage{
				PromptTokens:     tc.est,
				CompletionTokens: 1,
				TotalTokens:      tc.est + 1,
				PromptEstimated:  true,
			}

			if tc.closeLogDB {
				sqlDB, err := logDB.DB()
				require.NoError(t, err)
				require.NoError(t, sqlDB.Close())
			}

			PostTextConsumeQuota(ctx, info, usage, nil)

			// 校验不改动传入的 usage 对象。
			assert.Equal(t, tc.est, usage.PromptTokens, "不能原地修改调用方传入的 usage")
			assert.Equal(t, 0, usage.PromptTokensDetails.CachedTokens, "不能原地修改调用方传入的 usage 缓存字段")

			// 无论 LOG_DB 是否关闭，用户已扣额度必须精准匹配原算法。
			var gotUser model.User
			require.NoError(t, model.DB.First(&gotUser, id).Error)
			assert.Equal(t, tc.wantQuota, gotUser.UsedQuota)

			if tc.closeLogDB {
				return
			}

			var gotLog model.Log
			require.NoError(t, logDB.Where("request_id = ?", reqID).First(&gotLog).Error)
			assert.Equal(t, tc.wantQuota, gotLog.Quota)
			assert.Equal(t, tc.wantPrompt, gotLog.PromptTokens)
			assert.Equal(t, 1, gotLog.CompletionTokens)

			var other map[string]any
			require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
			assert.Equal(t, float64(tc.wantCache), other["cache_tokens"])
			adminInfo, ok := other["admin_info"].(map[string]any)
			require.True(t, ok)
			assert.Equal(t, true, adminInfo["local_count_tokens"])
			assert.Equal(t, true, adminInfo["prompt_tokens_estimated"])
			assert.Equal(t, tc.wantBillingBy, adminInfo["usage_billing_path"])
			assert.Equal(t, float64(tc.est), adminInfo["estimated_prompt_tokens"])
			assert.NotContains(t, adminInfo, "local_usage_reference")
		})
	}
}

// TestPostTextConsumeQuota_RealUsageDoesNotQueryLogDB 验证拿到上游真实用量时不会查询 LOG_DB，
// 且 quota 与 cache_tokens 完全保持不变（测试项 C）。
func TestPostTextConsumeQuota_RealUsageDoesNotQueryLogDB(t *testing.T) {
	logDB := setupIsolatedLogDB(t)
	now := time.Now()
	const id = 970200

	require.NoError(t, model.DB.Create(&model.User{
		Id: id, Username: "est_real", AffCode: "est_real", Status: common.UserStatusEnabled, Quota: 10000000,
	}).Error)
	require.NoError(t, model.DB.Create(&model.Token{
		Id: id, UserId: id, Key: "est_real", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000,
	}).Error)
	require.NoError(t, model.DB.Create(&model.Channel{
		Id: id, Name: "est_real", Type: constant.ChannelTypeOpenAI, Key: "test-key",
	}).Error)
	t.Cleanup(func() {
		model.DB.Delete(&model.User{}, id)
		model.DB.Delete(&model.Token{}, id)
		model.DB.Delete(&model.Channel{}, id)
	})

	// 通过 GORM query callback 统计对 LOG_DB 的所有 SELECT 次数。
	selectCount := 0
	require.NoError(t, logDB.Callback().Query().Before("gorm:query").Register("test:count_select", func(_ *gorm.DB) {
		selectCount++
	}))

	ctx := makeEstimatedBillingContext("req-real-usage", common.TworkUsage{Session: testEstSession}, false, false)
	info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 10000, types.PriceData{
		ModelRatio:      2,
		CacheRatio:      0.25,
		CompletionRatio: 4,
		GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
	})
	usage := &dto.Usage{
		PromptTokens:     12000,
		CompletionTokens: 50,
		TotalTokens:      12050,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens: 8000,
		},
		PromptEstimated: false,
	}

	PostTextConsumeQuota(ctx, info, usage, nil)

	assert.Equal(t, 0, selectCount, "真实用量不应触发 LOG_DB 查询")

	var gotLog model.Log
	require.NoError(t, logDB.Where("request_id = ?", "req-real-usage").First(&gotLog).Error)
	// ((12000 - 8000) + 8000*0.25 + 50*4) * 2 = (4000 + 2000 + 200) * 2 = 12400
	assert.Equal(t, 12400, gotLog.Quota)
	assert.Equal(t, 12000, gotLog.PromptTokens)
	assert.Equal(t, 50, gotLog.CompletionTokens)

	var other map[string]any
	require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
	assert.Equal(t, float64(8000), other["cache_tokens"])
	adminInfo, ok := other["admin_info"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, usageBillingPathUpstream, adminInfo["usage_billing_path"])
	assert.Equal(t, float64(10000), adminInfo["estimated_prompt_tokens"])
	assert.NotContains(t, adminInfo, "prompt_tokens_estimated")
	assert.NotContains(t, adminInfo, "local_usage_reference")
}

// TestPostTextConsumeQuota_TieredExprAndAnthropicCacheWrite 验证分档表达式与 anthropic 语义带缓存写入时
// 推算结果准确且 total 不重复计算（测试项 D）。
func TestPostTextConsumeQuota_TieredExprAndAnthropicCacheWrite(t *testing.T) {
	now := time.Now()
	const expr = `tier("standard", p * 8 + c * 40 + cr * 0.4 + cc * 10)`

	cases := []struct {
		name           string
		relayFormat    types.RelayFormat
		usageSemantic  string
		prevPrompt     int
		prevOther      map[string]any
		wantPrevTotal  int
		wantPromptLog  int
		wantCacheLog   int
		wantQuota      int
		wantUnrefQuota int
		wantTierP      float64
		wantTierLen    float64
		wantTierCR     float64
		wantTierCC     float64
	}{
		{
			name:          "OpenAI语义分档表达式推算",
			relayFormat:   types.RelayFormatOpenAI,
			usageSemantic: "",
			prevPrompt:    100000,
			prevOther: map[string]any{
				"twork_session": testEstSession,
				"cache_tokens":  80000,
				"admin_info":    map[string]any{"estimated_prompt_tokens": 95000},
			},
			wantPrevTotal:  100000,
			wantPromptLog:  102000,
			wantCacheLog:   80000,
			wantQuota:      104200,
			wantUnrefQuota: 388200,
			wantTierP:      22000,
			wantTierLen:    102000,
			wantTierCR:     80000,
			wantTierCC:     0,
		},
		{
			name:          "Anthropic语义上一条带cache_write_tokens不重复计入total",
			relayFormat:   types.RelayFormatClaude,
			usageSemantic: "anthropic",
			prevPrompt:    500,
			prevOther: map[string]any{
				"twork_session":         testEstSession,
				"usage_semantic":        "anthropic",
				"cache_tokens":          80000,
				"cache_write_tokens":    19500,
				"cache_creation_tokens": 15000, // 优先取 cache_write_tokens=19500
				"admin_info":            map[string]any{"estimated_prompt_tokens": 95000},
			},
			wantPrevTotal:  100000, // 500 + 80000 + 19500
			wantPromptLog:  22000,  // 102000 - 80000
			wantCacheLog:   80000,
			wantQuota:      104200,
			wantUnrefQuota: 388200,
			wantTierP:      22000,
			wantTierLen:    102000,
			wantTierCR:     80000,
			wantTierCC:     0,
		},
		{
			name:          "Anthropic语义缺省cache_write_tokens时回退读取cache_creation_tokens",
			relayFormat:   types.RelayFormatClaude,
			usageSemantic: "anthropic",
			prevPrompt:    500,
			prevOther: map[string]any{
				"twork_session":         testEstSession,
				"usage_semantic":        "anthropic",
				"cache_tokens":          80000,
				"cache_creation_tokens": 19500,
				"admin_info":            map[string]any{"estimated_prompt_tokens": 95000},
			},
			wantPrevTotal:  100000,
			wantPromptLog:  22000,
			wantCacheLog:   80000,
			wantQuota:      104200,
			wantUnrefQuota: 388200,
			wantTierP:      22000,
			wantTierLen:    102000,
			wantTierCR:     80000,
			wantTierCC:     0,
		},
	}

	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logDB := setupIsolatedLogDB(t)
			id := 970300 + idx

			require.NoError(t, model.DB.Create(&model.User{
				Id: id, Username: fmt.Sprintf("est_tier_%d", id), AffCode: fmt.Sprintf("est_tier_%d", id), Status: common.UserStatusEnabled, Quota: 10000000,
			}).Error)
			require.NoError(t, model.DB.Create(&model.Token{
				Id: id, UserId: id, Key: fmt.Sprintf("est_tier_%d", id), Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000,
			}).Error)
			require.NoError(t, model.DB.Create(&model.Channel{
				Id: id, Name: fmt.Sprintf("est_tier_%d", id), Type: constant.ChannelTypeOpenAI, Key: "test-key",
			}).Error)
			t.Cleanup(func() {
				model.DB.Delete(&model.User{}, id)
				model.DB.Delete(&model.Token{}, id)
				model.DB.Delete(&model.Channel{}, id)
			})

			require.NoError(t, logDB.Create(&model.Log{
				UserId:           id,
				TokenId:          id,
				ChannelId:        id,
				ModelName:        "tiered-stop-model",
				Type:             model.LogTypeConsume,
				CreatedAt:        now.Unix() - 25,
				RequestId:        "req-prev-tier",
				PromptTokens:     tc.prevPrompt,
				CompletionTokens: 50,
				Other:            common.MapToJsonStr(tc.prevOther),
			}).Error)

			reqID := fmt.Sprintf("req-tier-%d", idx)
			ctx := makeEstimatedBillingContext(reqID, common.TworkUsage{Session: testEstSession}, true, false)
			info := makeEstimatedRelayInfo(id, "tiered-stop-model", now, 97000, types.PriceData{
				ModelRatio:      4,
				CacheRatio:      0.1,
				CompletionRatio: 5,
				GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
			})
			info.RelayFormat = tc.relayFormat
			info.FinalRequestRelayFormat = tc.relayFormat
			info.TieredBillingSnapshot = makeSnapshot(expr, 1, 0, 0)

			usage := &dto.Usage{
				PromptTokens:     97000,
				CompletionTokens: 10,
				TotalTokens:      97010,
				UsageSemantic:    tc.usageSemantic,
				PromptEstimated:  true,
			}
			// 构造 BillingUsage，验证在 effectiveBillingUsage 之后的副本上改写生效。
			if tc.usageSemantic == "anthropic" {
				usage.BillingUsage = dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{
					InputTokens:  97000,
					OutputTokens: 10,
				})
			}

			PostTextConsumeQuota(ctx, info, usage, nil)

			var gotLog model.Log
			require.NoError(t, logDB.Where("request_id = ?", reqID).First(&gotLog).Error)
			assert.Equal(t, tc.wantQuota, gotLog.Quota)
			assert.Equal(t, tc.wantPromptLog, gotLog.PromptTokens)
			assert.Equal(t, 10, gotLog.CompletionTokens)

			var other map[string]any
			require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
			assert.Equal(t, float64(tc.wantCacheLog), other["cache_tokens"])
			assert.Equal(t, "tiered_expr", other["billing_mode"])
			assert.Equal(t, "standard", other["matched_tier"])

			tokens, ok := other["billing_tokens"].(map[string]any)
			require.True(t, ok)
			assert.Equal(t, tc.wantTierP, tokens["p"])
			assert.Equal(t, float64(10), tokens["c"])
			assert.Equal(t, tc.wantTierLen, tokens["len"])
			assert.Equal(t, tc.wantTierCR, tokens["cr"])
			assert.Equal(t, tc.wantTierCC, tokens["cc"])

			adminInfo, ok := other["admin_info"].(map[string]any)
			require.True(t, ok)
			assert.Equal(t, usageBillingPathLocalPreviousUsage, adminInfo["usage_billing_path"])
			ref, ok := adminInfo["local_usage_reference"].(map[string]any)
			require.True(t, ok)
			assert.Equal(t, float64(tc.wantPrevTotal), ref["prompt_tokens"])
			assert.Equal(t, float64(tc.wantUnrefQuota), ref["unreferenced_quota"])
		})
	}
}

// TestPostTextConsumeQuota_BillingSessionSettlesOnceWithAccurateDelta 验证预扣差额结算准确且幂等（测试项 F）。
func TestPostTextConsumeQuota_BillingSessionSettlesOnceWithAccurateDelta(t *testing.T) {
	t.Setenv("LOG_SQL_DSN", "")
	require.NoError(t, model.InitLogDB())
	logDB := setupIsolatedLogDB(t)
	now := time.Now()
	const id = 970400
	const initialQuota = 5000000
	const preConsumeQuota = 1000000

	require.NoError(t, model.DB.Create(&model.User{
		Id: id, Username: "est_settle", AffCode: "est_settle", Status: common.UserStatusEnabled, Quota: initialQuota,
	}).Error)
	require.NoError(t, model.DB.Create(&model.Token{
		Id: id, UserId: id, Key: "est_settle_key", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: initialQuota,
	}).Error)
	require.NoError(t, model.DB.Create(&model.Channel{
		Id: id, Name: "est_settle", Type: constant.ChannelTypeOpenAI, Key: "test-key",
	}).Error)
	t.Cleanup(func() {
		model.DB.Delete(&model.User{}, id)
		model.DB.Delete(&model.Token{}, id)
		model.DB.Delete(&model.Channel{}, id)
	})

	require.NoError(t, logDB.Create(&model.Log{
		UserId:           id,
		TokenId:          id,
		ChannelId:        id,
		ModelName:        "gpt-5.2",
		Type:             model.LogTypeConsume,
		CreatedAt:        now.Unix() - 15,
		RequestId:        "req-prev-settle",
		PromptTokens:     328600,
		CompletionTokens: 120,
		Other: common.MapToJsonStr(map[string]any{
			"twork_session": testEstSession,
			"cache_tokens":  328384,
			"admin_info": map[string]any{
				"estimated_prompt_tokens": 303000,
			},
		}),
	}).Error)

	ctx := makeEstimatedBillingContext("req-curr-settle", common.TworkUsage{Session: testEstSession}, true, false)
	info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 304028, types.PriceData{
		ModelRatio:      4,
		CacheRatio:      0.25,
		CompletionRatio: 3.5,
		GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
	})
	info.TokenKey = "est_settle_key"
	info.ForcePreConsume = true
	info.UserSetting.BillingPreference = "wallet_only"

	billing, apiErr := NewBillingSession(ctx, info, preConsumeQuota)
	require.Nil(t, apiErr)
	info.Billing = billing

	usage := &dto.Usage{
		PromptTokens:     304028,
		CompletionTokens: 1,
		TotalTokens:      304029,
		PromptEstimated:  true,
	}

	PostTextConsumeQuota(ctx, info, usage, nil)

	const wantQuota = 333374
	var gotUser model.User
	var gotToken model.Token
	var gotChannel model.Channel
	require.NoError(t, model.DB.First(&gotUser, id).Error)
	require.NoError(t, model.DB.First(&gotToken, id).Error)
	require.NoError(t, model.DB.First(&gotChannel, id).Error)

	assert.Equal(t, initialQuota-wantQuota, gotUser.Quota, "预扣 1000000 后应退还差额 666626")
	assert.Equal(t, initialQuota-wantQuota, gotToken.RemainQuota)
	assert.Equal(t, wantQuota, gotUser.UsedQuota)
	assert.Equal(t, wantQuota, gotToken.UsedQuota)
	assert.Equal(t, int64(wantQuota), gotChannel.UsedQuota)

	// 再次调用 Settle 必须幂等，不重复扣费也不重复退款。
	require.NoError(t, billing.Settle(wantQuota))
	require.NoError(t, model.DB.First(&gotUser, id).Error)
	require.NoError(t, model.DB.First(&gotToken, id).Error)
	assert.Equal(t, initialQuota-wantQuota, gotUser.Quota, "重复结算不能重复扣退")
	assert.Equal(t, initialQuota-wantQuota, gotToken.RemainQuota)
}

// TestPostTextConsumeQuota_SkipsAuxAndLocalLogsAndGuardsAffinityAndOverflow 补充验证：
// 1. 跳过更新的辅助请求与本地估算记录，命中同一会话最近一条真实用量；
// 2. 估算用量已含缓存字段时不查库；
// 3. 亲和缓存命中率统计只记录原始 billingUsage，不写入推算命中；
// 4. 极端大数值相加防溢出回退原算法。
func TestPostTextConsumeQuota_SkipsAuxAndLocalLogsAndGuardsAffinityAndOverflow(t *testing.T) {
	now := time.Now()
	price := types.PriceData{
		ModelRatio:      4,
		CacheRatio:      0.25,
		CompletionRatio: 3.5,
		GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
	}

	t.Run("跳过不同aux与本地估算找到最近真实用量且不污染亲和命中统计", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970501
		require.NoError(t, model.DB.Create(&model.User{Id: id, Username: "est_skip_1", AffCode: "est_skip_1", Status: common.UserStatusEnabled, Quota: 10000000}).Error)
		require.NoError(t, model.DB.Create(&model.Token{Id: id, UserId: id, Key: "est_skip_1", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000}).Error)
		require.NoError(t, model.DB.Create(&model.Channel{Id: id, Name: "est_skip_1", Type: constant.ChannelTypeOpenAI, Key: "test-key"}).Error)
		t.Cleanup(func() {
			model.DB.Delete(&model.User{}, id)
			model.DB.Delete(&model.Token{}, id)
			model.DB.Delete(&model.Channel{}, id)
		})

		// 3 条记录从旧到新：真实记录 -> 本地估算中断记录 -> aux=title 辅助记录。
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 50, RequestId: "req-real-older", PromptTokens: 328600, CompletionTokens: 100,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 328384,
				"admin_info": map[string]any{"estimated_prompt_tokens": 303000},
			}),
		}).Error)
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 30, RequestId: "req-local-newer", PromptTokens: 303500, CompletionTokens: 1,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 0,
				"admin_info": map[string]any{"local_count_tokens": true, "prompt_tokens_estimated": true, "estimated_prompt_tokens": 303500},
			}),
		}).Error)
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 10, RequestId: "req-aux-title", PromptTokens: 1000, CompletionTokens: 10,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "twork_aux": "title", "cache_tokens": 0,
				"admin_info": map[string]any{"estimated_prompt_tokens": 1000},
			}),
		}).Error)

		ctx := makeEstimatedBillingContext("req-skip-curr", common.TworkUsage{Session: testEstSession}, true, false)
		ruleName := fmt.Sprintf("rule-est-usage-guard-%d", time.Now().UnixNano())
		setChannelAffinityContext(ctx, channelAffinityMeta{
			CacheKey:       "test:" + ruleName,
			TTLSeconds:     600,
			RuleName:       ruleName,
			UsingGroup:     "default",
			KeyFingerprint: "fp-est-usage-guard",
		})
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 304028, price)
		usage := &dto.Usage{PromptTokens: 304028, CompletionTokens: 1, TotalTokens: 304029, PromptEstimated: true}

		PostTextConsumeQuota(ctx, info, usage, nil)

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-skip-curr").First(&gotLog).Error)
		assert.Equal(t, 333374, gotLog.Quota)

		// 亲和缓存统计必须来自原始 billingUsage（CachedTokens=0），不能写入推算出的 328384。
		stats := GetChannelAffinityUsageCacheStats(ruleName, "default", "fp-est-usage-guard")
		assert.EqualValues(t, 1, stats.Total)
		assert.EqualValues(t, 0, stats.CachedTokens, "不能把推算的缓存命中写进亲和命中率统计")
	})

	t.Run("估算用量已带缓存字段时不查库", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970502
		require.NoError(t, model.DB.Create(&model.User{Id: id, Username: "est_skip_2", AffCode: "est_skip_2", Status: common.UserStatusEnabled, Quota: 10000000}).Error)
		require.NoError(t, model.DB.Create(&model.Token{Id: id, UserId: id, Key: "est_skip_2", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000}).Error)
		require.NoError(t, model.DB.Create(&model.Channel{Id: id, Name: "est_skip_2", Type: constant.ChannelTypeOpenAI, Key: "test-key"}).Error)
		t.Cleanup(func() {
			model.DB.Delete(&model.User{}, id)
			model.DB.Delete(&model.Token{}, id)
			model.DB.Delete(&model.Channel{}, id)
		})

		selectCount := 0
		require.NoError(t, logDB.Callback().Query().Before("gorm:query").Register("test:count_select_cached", func(_ *gorm.DB) {
			selectCount++
		}))

		ctx := makeEstimatedBillingContext("req-has-cache", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 10000, price)
		usage := &dto.Usage{
			PromptTokens:        10000,
			CompletionTokens:    1,
			TotalTokens:         10001,
			PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 500},
			PromptEstimated:     true,
		}

		PostTextConsumeQuota(ctx, info, usage, nil)
		assert.Equal(t, 0, selectCount, "估算用量已含缓存读/写时不应查库")
	})

	t.Run("超大token相加防溢出安全回退原算法", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970503
		require.NoError(t, model.DB.Create(&model.User{Id: id, Username: "est_skip_3", AffCode: "est_skip_3", Status: common.UserStatusEnabled, Quota: 10000000}).Error)
		require.NoError(t, model.DB.Create(&model.Token{Id: id, UserId: id, Key: "est_skip_3", Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000}).Error)
		require.NoError(t, model.DB.Create(&model.Channel{Id: id, Name: "est_skip_3", Type: constant.ChannelTypeOpenAI, Key: "test-key"}).Error)
		t.Cleanup(func() {
			model.DB.Delete(&model.User{}, id)
			model.DB.Delete(&model.Token{}, id)
			model.DB.Delete(&model.Channel{}, id)
		})

		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 10, RequestId: "req-overflow-prev", PromptTokens: 2147483600, CompletionTokens: 1,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 2000000000,
				"admin_info": map[string]any{"estimated_prompt_tokens": 100},
			}),
		}).Error)

		ctx := makeEstimatedBillingContext("req-overflow-curr", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 1000, price)
		usage := &dto.Usage{PromptTokens: 1000, CompletionTokens: 1, TotalTokens: 1001, PromptEstimated: true}

		PostTextConsumeQuota(ctx, info, usage, nil)

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-overflow-curr").First(&gotLog).Error)
		// (1000 + 3.5) * 4 = 4014，防溢出回退原算法，不能出现负额度。
		assert.Equal(t, 4014, gotLog.Quota)
	})
}

// TestPostTextConsumeQuota_ReviewFixes 覆盖评审意见 1~5 的回归场景。
func TestPostTextConsumeQuota_ReviewFixes(t *testing.T) {
	now := time.Now()
	price := types.PriceData{
		ModelRatio:      4,
		CacheRatio:      0.25,
		CompletionRatio: 3.5,
		GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
	}

	seedAccount := func(t *testing.T, id int, channelType int) {
		t.Helper()
		require.NoError(t, model.DB.Create(&model.User{
			Id: id, Username: fmt.Sprintf("est_rev_%d", id), AffCode: fmt.Sprintf("est_rev_%d", id), Status: common.UserStatusEnabled, Quota: 10000000,
		}).Error)
		require.NoError(t, model.DB.Create(&model.Token{
			Id: id, UserId: id, Key: fmt.Sprintf("est_rev_%d", id), Status: common.TokenStatusEnabled, ExpiredTime: -1, RemainQuota: 10000000,
		}).Error)
		require.NoError(t, model.DB.Create(&model.Channel{
			Id: id, Name: fmt.Sprintf("est_rev_%d", id), Type: channelType, Key: "test-key",
		}).Error)
		t.Cleanup(func() {
			model.DB.Delete(&model.User{}, id)
			model.DB.Delete(&model.Token{}, id)
			model.DB.Delete(&model.Channel{}, id)
		})
	}

	t.Run("并发记录在本次开始之后落库不引用", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970601
		seedAccount(t, id, constant.ChannelTypeOpenAI)

		// 另一条并发请求在本次 StartTime 之后（+5秒）才落库。
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() + 5, RequestId: "req-after-start", PromptTokens: 328600, CompletionTokens: 100,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 328384,
				"admin_info": map[string]any{"estimated_prompt_tokens": 303000},
			}),
		}).Error)

		ctx := makeEstimatedBillingContext("req-rev-1a", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 304028, price)
		usage := &dto.Usage{PromptTokens: 304028, CompletionTokens: 1, TotalTokens: 304029, PromptEstimated: true}

		PostTextConsumeQuota(ctx, info, usage, nil)

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-rev-1a").First(&gotLog).Error)
		assert.Equal(t, 1216126, gotLog.Quota, "不能引用晚于本次 StartTime 落库的并发记录")
	})

	t.Run("开始后有并发记录但开始前有合格记录时引用开始前那条", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970602
		seedAccount(t, id, constant.ChannelTypeOpenAI)

		// 开始前的合格记录。
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 20, RequestId: "req-before-start", PromptTokens: 328600, CompletionTokens: 100,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 328384,
				"admin_info": map[string]any{"estimated_prompt_tokens": 303000},
			}),
		}).Error)
		// 开始后的并发记录（即便命中为 0 或数据不同，也应被上界过滤掉）。
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() + 5, RequestId: "req-after-start", PromptTokens: 350000, CompletionTokens: 100,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 0,
				"admin_info": map[string]any{"estimated_prompt_tokens": 303000},
			}),
		}).Error)

		ctx := makeEstimatedBillingContext("req-rev-1b", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 304028, price)
		usage := &dto.Usage{PromptTokens: 304028, CompletionTokens: 1, TotalTokens: 304029, PromptEstimated: true}

		PostTextConsumeQuota(ctx, info, usage, nil)

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-rev-1b").First(&gotLog).Error)
		assert.Equal(t, 333374, gotLog.Quota)
		var other map[string]any
		require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
		adminInfo := other["admin_info"].(map[string]any)
		ref, ok := adminInfo["local_usage_reference"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "req-before-start", ref["request_id"])
	})

	t.Run("外层估算但嵌套BillingUsage为真实输入时费用不变且不查库", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970603
		seedAccount(t, id, constant.ChannelTypeOpenAI)

		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 20, RequestId: "req-prev-nested", PromptTokens: 10000, CompletionTokens: 50,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 9000,
				"admin_info": map[string]any{"estimated_prompt_tokens": 9500},
			}),
		}).Error)

		selectCount := 0
		require.NoError(t, logDB.Callback().Query().Before("gorm:query").Register("test:count_nested_real", func(_ *gorm.DB) {
			selectCount++
		}))

		ctx := makeEstimatedBillingContext("req-rev-2", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 12000, price)
		usage := &dto.Usage{
			PromptTokens:     12000,
			CompletionTokens: 1,
			TotalTokens:      12001,
			PromptEstimated:  true,
			BillingUsage: dto.NewOpenAIChatBillingUsage(&dto.Usage{
				PromptTokens:     10000,
				CompletionTokens: 1,
				TotalTokens:      10001,
			}),
		}

		PostTextConsumeQuota(ctx, info, usage, nil)

		assert.Equal(t, 0, selectCount, "结算实际使用嵌套 BillingUsage 真实输入时不得查库")

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-rev-2").First(&gotLog).Error)
		// (10000 + 1*3.5) * 4 = 40014
		assert.Equal(t, 40014, gotLog.Quota)
		assert.Equal(t, 10000, gotLog.PromptTokens)

		var other map[string]any
		require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
		assert.Equal(t, float64(0), other["cache_tokens"])
		adminInfo := other["admin_info"].(map[string]any)
		assert.NotContains(t, adminInfo, "prompt_tokens_estimated")
		assert.NotContains(t, adminInfo, "local_usage_reference")
	})

	t.Run("OpenRouter渠道直接不推算且不查库", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970604
		seedAccount(t, id, constant.ChannelTypeOpenRouter)

		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "anthropic/claude-sonnet-4-5", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 20, RequestId: "req-prev-or", PromptTokens: 1000, CompletionTokens: 50,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session":  testEstSession,
				"usage_semantic": "anthropic",
				"cache_tokens":   80000,
				"admin_info":     map[string]any{"estimated_prompt_tokens": 80000},
			}),
		}).Error)

		selectCount := 0
		require.NoError(t, logDB.Callback().Query().Before("gorm:query").Register("test:count_openrouter", func(_ *gorm.DB) {
			selectCount++
		}))

		ctx := makeEstimatedBillingContext("req-rev-3", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "anthropic/claude-sonnet-4-5", now, 81000, types.PriceData{
			ModelRatio:      1,
			CacheRatio:      0.1,
			CompletionRatio: 5,
			GroupRatioInfo:  types.GroupRatioInfo{GroupRatio: 1},
		})
		info.ChannelType = constant.ChannelTypeOpenRouter
		info.FinalRequestRelayFormat = types.RelayFormatClaude
		usage := &dto.Usage{
			PromptTokens:     81000,
			CompletionTokens: 1,
			TotalTokens:      81001,
			UsageSemantic:    "anthropic",
			PromptEstimated:  true,
		}

		PostTextConsumeQuota(ctx, info, usage, nil)

		assert.Equal(t, 0, selectCount, "OpenRouter 渠道不应查库推算")

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-rev-3").First(&gotLog).Error)
		// 原价 = 81000 + 1*5 = 81005
		assert.Equal(t, 81005, gotLog.Quota)
		assert.Equal(t, 81000, gotLog.PromptTokens)

		var other map[string]any
		require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
		adminInfo := other["admin_info"].(map[string]any)
		assert.Equal(t, usageBillingPathLocal, adminInfo["usage_billing_path"])
		assert.Equal(t, true, adminInfo["prompt_tokens_estimated"])
		assert.NotContains(t, adminInfo, "local_usage_reference")
	})

	t.Run("分档表达式对候选报错回退预扣时不得采用", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970605
		seedAccount(t, id, constant.ChannelTypeOpenAI)

		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "tiered-err-model", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 20, RequestId: "req-prev-tier-err", PromptTokens: 100000, CompletionTokens: 50,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 80000,
				"admin_info": map[string]any{"estimated_prompt_tokens": 95000},
			}),
		}).Error)

		// cr==0（原估算用量）正常算价；cr>0（推算候选用量）触发运行时下标越界错误，TryTieredSettle 回退预扣额度 10 且 result==nil。
		const failingCandidateExpr = `cr == 0 ? tier("standard", p * 8 + c * 40) : tier("cached", [1.0][int(cr)])`

		ctx := makeEstimatedBillingContext("req-rev-4", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "tiered-err-model", now, 97000, price)
		info.TieredBillingSnapshot = makeSnapshot(failingCandidateExpr, 1, 10, 10)
		usage := &dto.Usage{PromptTokens: 97000, CompletionTokens: 10, TotalTokens: 97010, PromptEstimated: true}

		PostTextConsumeQuota(ctx, info, usage, nil)

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-rev-4").First(&gotLog).Error)
		// 原用量：(97000*8 + 10*40) / 1e6 * 500000 = 388200；绝不能采用报错回退的预扣额度 10。
		assert.Equal(t, 388200, gotLog.Quota)

		var other map[string]any
		require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
		assert.Equal(t, float64(0), other["cache_tokens"])
		adminInfo := other["admin_info"].(map[string]any)
		assert.Equal(t, usageBillingPathLocal, adminInfo["usage_billing_path"])
		assert.NotContains(t, adminInfo, "local_usage_reference")
	})

	t.Run("上一条仅输出估算local_count_tokens为true但无prompt_tokens_estimated时可作依据", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970606
		seedAccount(t, id, constant.ChannelTypeOpenAI)

		// 输入真实、仅输出估算（如 Gemini/Claude 收到真实输入后中途断开）：local_count_tokens=true，但没有 prompt_tokens_estimated。
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 20, RequestId: "req-prev-output-only-est", PromptTokens: 328600, CompletionTokens: 1,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 328384,
				"admin_info": map[string]any{
					"local_count_tokens":      true,
					"estimated_prompt_tokens": 303000,
				},
			}),
		}).Error)

		ctx := makeEstimatedBillingContext("req-rev-5a", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 304028, price)
		usage := &dto.Usage{PromptTokens: 304028, CompletionTokens: 1, TotalTokens: 304029, PromptEstimated: true}

		PostTextConsumeQuota(ctx, info, usage, nil)

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-rev-5a").First(&gotLog).Error)
		assert.Equal(t, 333374, gotLog.Quota)

		var other map[string]any
		require.NoError(t, common.Unmarshal([]byte(gotLog.Other), &other))
		adminInfo := other["admin_info"].(map[string]any)
		assert.Equal(t, true, adminInfo["prompt_tokens_estimated"])
		assert.Equal(t, usageBillingPathLocalPreviousUsage, adminInfo["usage_billing_path"])
		ref, ok := adminInfo["local_usage_reference"].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, "req-prev-output-only-est", ref["request_id"])
	})

	t.Run("上一条仅输出估算且命中为0时不得越过它去用更旧记录", func(t *testing.T) {
		logDB := setupIsolatedLogDB(t)
		const id = 970607
		seedAccount(t, id, constant.ChannelTypeOpenAI)

		// 更旧的一条有高命中。
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 60, RequestId: "req-older-warm", PromptTokens: 328600, CompletionTokens: 100,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 328384,
				"admin_info": map[string]any{"estimated_prompt_tokens": 303000},
			}),
		}).Error)
		// 更新的一条是输入真实、仅输出估算（local_count_tokens=true，无 prompt_tokens_estimated），但缓存命中为 0。
		require.NoError(t, logDB.Create(&model.Log{
			UserId: id, TokenId: id, ChannelId: id, ModelName: "gpt-5.2", Type: model.LogTypeConsume,
			CreatedAt: now.Unix() - 20, RequestId: "req-newer-real-prompt-cold", PromptTokens: 328600, CompletionTokens: 1,
			Other: common.MapToJsonStr(map[string]any{
				"twork_session": testEstSession, "cache_tokens": 0,
				"admin_info": map[string]any{
					"local_count_tokens":      true,
					"estimated_prompt_tokens": 303000,
				},
			}),
		}).Error)

		ctx := makeEstimatedBillingContext("req-rev-5b", common.TworkUsage{Session: testEstSession}, true, false)
		info := makeEstimatedRelayInfo(id, "gpt-5.2", now, 304028, price)
		usage := &dto.Usage{PromptTokens: 304028, CompletionTokens: 1, TotalTokens: 304029, PromptEstimated: true}

		PostTextConsumeQuota(ctx, info, usage, nil)

		var gotLog model.Log
		require.NoError(t, logDB.Where("request_id = ?", "req-rev-5b").First(&gotLog).Error)
		assert.Equal(t, 1216126, gotLog.Quota, "最新真实输入记录命中为 0，不得越过它引用更旧记录")
	})
}
