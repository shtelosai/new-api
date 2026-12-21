package controller

import (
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
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

var relaySoftCooldownTestSequence atomic.Int64

func uniqueRelaySoftCooldownModelName(base string) string {
	return fmt.Sprintf("%s-%d", base, relaySoftCooldownTestSequence.Add(1))
}

func setupRelaySoftCooldownChannels(t *testing.T, modelName string, channelCount int, retryTimes int, maxAttempts int) []*model.Channel {
	t.Helper()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.Ability{}, &model.ChannelModelDisabled{}))

	originalDB := model.DB
	originalLogDB := model.LOG_DB
	originalMainDatabaseType := common.MainDatabaseType()
	originalLogDatabaseType := common.LogDatabaseType()
	originalMemoryCacheEnabled := common.MemoryCacheEnabled
	originalRedisEnabled := common.RedisEnabled
	originalLogConsumeEnabled := common.LogConsumeEnabled
	originalErrorLogEnabled := constant.ErrorLogEnabled
	originalRetryTimes := common.RetryTimes
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalHealthSetting := *healthSetting
	quotaSetting := operation_setting.GetQuotaSetting()
	originalQuotaSetting := *quotaSetting
	originalModelRatios, err := common.Marshal(ratio_setting.GetModelRatioCopy())
	require.NoError(t, err)
	require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(fmt.Sprintf(`{"%s":0}`, modelName)))

	model.DB = db
	model.LOG_DB = db
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	common.MemoryCacheEnabled = true
	common.RedisEnabled = false
	common.LogConsumeEnabled = false
	constant.ErrorLogEnabled = false
	common.RetryTimes = retryTimes
	healthSetting.SoftFailureCooldownEnabled = true
	healthSetting.SoftFailureCooldownSeconds = 30
	healthSetting.SoftFailureMaxAttempts = maxAttempts
	quotaSetting.EnableFreeModelPreConsume = false

	t.Cleanup(func() {
		require.Eventually(t, func() bool {
			return gopool.WorkerCount() == 0
		}, 3*time.Second, 10*time.Millisecond)
		model.DB = originalDB
		model.LOG_DB = originalLogDB
		common.SetDatabaseTypes(originalMainDatabaseType, originalLogDatabaseType)
		common.MemoryCacheEnabled = originalMemoryCacheEnabled
		common.RedisEnabled = originalRedisEnabled
		common.LogConsumeEnabled = originalLogConsumeEnabled
		constant.ErrorLogEnabled = originalErrorLogEnabled
		common.RetryTimes = originalRetryTimes
		*healthSetting = originalHealthSetting
		*quotaSetting = originalQuotaSetting
		require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(string(originalModelRatios)))
		if originalDB != nil {
			model.InitChannelCache()
		}
	})

	channels := make([]*model.Channel, 0, channelCount)
	for i := 0; i < channelCount; i++ {
		channelID := 9700 + i
		priority := int64(channelCount - i)
		weight := uint(100)
		autoBan := 0
		ratio := float64(0)
		baseURL := fmt.Sprintf("https://channel-%d.test", channelID)
		channel := &model.Channel{
			Id:       channelID,
			Type:     constant.ChannelTypeAnthropic,
			Name:     fmt.Sprintf("channel-%d", channelID),
			Key:      "sk-test",
			Status:   common.ChannelStatusEnabled,
			Models:   modelName,
			Group:    "default",
			Priority: &priority,
			Weight:   &weight,
			AutoBan:  &autoBan,
			Ratio:    &ratio,
			BaseURL:  &baseURL,
		}
		require.NoError(t, db.Create(channel).Error)
		require.NoError(t, db.Create(&model.Ability{
			Group:     "default",
			Model:     modelName,
			ChannelId: channelID,
			Enabled:   true,
			Priority:  &priority,
			Weight:    weight,
		}).Error)
		channels = append(channels, channel)
	}
	model.InitChannelCache()
	return channels
}

func setRelaySoftCooldownChannelModelMapping(t *testing.T, channel *model.Channel, mapping string) {
	t.Helper()
	channel.ModelMapping = common.GetPointer(mapping)
	require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("model_mapping", mapping).Error)
}

func runClaudeRelayWithStatuses(t *testing.T, modelName string, firstChannel *model.Channel, statuses []int) (*httptest.ResponseRecorder, int, int) {
	t.Helper()
	require.NotEmpty(t, statuses)
	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	require.NotNil(t, httpClient)
	originalTransport := httpClient.Transport
	attempts := 0
	httpClient.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		status := statuses[min(attempts, len(statuses)-1)]
		attempts++
		body := `{"type":"error","error":{"type":"api_error","message":"upstream internal failure"}}`
		if status == 529 {
			body = `{"type":"error","error":{"type":"overloaded_error","message":"upstream service overloaded"}}`
		} else if status == http.StatusOK {
			body = `{"id":"msg_test","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":0,"output_tokens":0}}`
		}
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    req,
		}, nil
	})
	t.Cleanup(func() { httpClient.Transport = originalTransport })

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(fmt.Sprintf(
		`{"model":"%s","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`,
		modelName,
	)))
	c.Request.Header.Set("Content-Type", "application/json")
	common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
	require.Nil(t, middleware.SetupContextForSelectedChannel(c, firstChannel, modelName))

	Relay(c, types.RelayFormatClaude)
	return w, attempts, len(c.GetStringSlice("use_channel"))
}

func configureClaudeAffinityForRelayTest(t *testing.T) {
	t.Helper()
	setting := operation_setting.GetChannelAffinitySetting()
	originalSetting := *setting
	setting.Enabled = true
	setting.SwitchOnSuccess = true
	setting.KeepOnChannelDisabled = false
	setting.DefaultTTLSeconds = 3600
	setting.Rules = []operation_setting.ChannelAffinityRule{
		{
			Name:              "claude relay integration",
			ModelRegex:        []string{"^claude-.*$"},
			PathRegex:         []string{"^/v1/messages$"},
			KeySources:        []operation_setting.ChannelAffinityKeySource{{Type: "gjson", Path: "metadata.user_id"}},
			IncludeUsingGroup: true,
			IncludeRuleName:   true,
		},
	}
	t.Cleanup(func() { *setting = originalSetting })
}

func seedClaudeAffinityForRelayTest(t *testing.T, modelName string, affinityKey string, channelID int) {
	t.Helper()
	body := fmt.Sprintf(`{"model":"%s","metadata":{"user_id":"%s"}}`, modelName, affinityKey)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	_, found := service.GetPreferredChannelByAffinity(c, modelName, "default")
	require.False(t, found)
	service.RecordChannelAffinity(c, channelID)
	t.Cleanup(func() { service.ClearCurrentChannelAffinityCache(c) })
}

func assertClaudeAffinityChannelForRelayTest(t *testing.T, modelName string, affinityKey string, channelID int) {
	t.Helper()
	body := fmt.Sprintf(`{"model":"%s","metadata":{"user_id":"%s"}}`, modelName, affinityKey)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")

	actualChannelID, found := service.GetPreferredChannelByAffinity(c, modelName, "default")
	assert.True(t, found)
	assert.Equal(t, channelID, actualChannelID)
}

func runClaudeRelayThroughDistribute(
	t *testing.T,
	modelName string,
	affinityKey string,
	errorBody string,
	statusForHost func(string) int,
) (*httptest.ResponseRecorder, []string, map[string]interface{}) {
	t.Helper()
	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	require.NotNil(t, httpClient)
	originalTransport := httpClient.Transport
	requestedHosts := make([]string, 0, 2)
	httpClient.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		requestedHosts = append(requestedHosts, req.URL.Host)
		status := statusForHost(req.URL.Host)
		body := errorBody
		if body == "" {
			body = `{"type":"error","error":{"type":"overloaded_error","message":"upstream service overloaded"}}`
		}
		if status == http.StatusOK {
			body = `{"id":"msg_integration","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":0,"output_tokens":0}}`
		}
		return &http.Response{
			StatusCode: status,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    req,
		}, nil
	})
	t.Cleanup(func() { httpClient.Transport = originalTransport })

	adminInfo := map[string]interface{}{}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
	})
	router.Use(middleware.Distribute())
	router.POST("/v1/messages", func(c *gin.Context) {
		Relay(c, types.RelayFormatClaude)
		service.AppendChannelSoftCooldownAdminInfo(c, adminInfo)
	})
	body := fmt.Sprintf(
		`{"model":"%s","max_tokens":16,"metadata":{"user_id":"%s"},"messages":[{"role":"user","content":"hello"}]}`,
		modelName,
		affinityKey,
	)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w, requestedHosts, adminInfo
}

func TestRelaySoftFailureRetriesCanUseExpandedAttemptBudget(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-soft-retry-budget")
	channels := setupRelaySoftCooldownChannels(t, modelName, 5, 3, 5)

	w, attempts, usedChannels := runClaudeRelayWithStatuses(t, modelName, channels[0], []int{529, 529, 529, 529, http.StatusOK})

	assert.Equal(t, 5, attempts)
	assert.Equal(t, 5, usedChannels)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), `"id":"msg_test"`)
}

func TestRelayChannelErrorsDoNotExpandAttemptBudgetWithoutSoftFailure(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-channel-error-retry-budget")
	channels := setupRelaySoftCooldownChannels(t, modelName, 5, 3, 5)
	for _, channel := range channels {
		setRelaySoftCooldownChannelModelMapping(t, channel, "{")
	}
	model.InitChannelCache()

	w, upstreamAttempts, usedChannels := runClaudeRelayWithStatuses(t, modelName, channels[0], []int{http.StatusOK})

	assert.Equal(t, 0, upstreamAttempts)
	assert.Equal(t, common.RetryTimes+1, usedChannels)
	// 渠道都失败后统一回友好的 503，最后一个渠道的原错误只进日志。
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestRelayNonSoftFailureKeepsGlobalRetryBudget(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-hard-retry-budget")
	channels := setupRelaySoftCooldownChannels(t, modelName, 5, 3, 5)

	w, attempts, usedChannels := runClaudeRelayWithStatuses(t, modelName, channels[0], []int{
		http.StatusInternalServerError,
		http.StatusInternalServerError,
		http.StatusInternalServerError,
		http.StatusInternalServerError,
		http.StatusInternalServerError,
	})

	assert.Equal(t, 4, attempts)
	assert.Equal(t, 4, usedChannels)
	// 渠道都失败后统一回友好的 503，最后一个渠道的原错误只进日志。
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestRelayMixedFailuresUseBudgetForLatestFailure(t *testing.T) {
	t.Run("soft failure followed by non-soft failure stops at global budget", func(t *testing.T) {
		modelName := uniqueRelaySoftCooldownModelName("claude-mixed-budget-soft-hard")
		channels := setupRelaySoftCooldownChannels(t, modelName, 4, 1, 4)

		w, attempts, usedChannels := runClaudeRelayWithStatuses(t, modelName, channels[0], []int{529, http.StatusInternalServerError, http.StatusOK})

		assert.Equal(t, 2, attempts)
		assert.Equal(t, 2, usedChannels)
		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	})

	t.Run("channel error followed by soft failures can use expanded budget", func(t *testing.T) {
		modelName := uniqueRelaySoftCooldownModelName("claude-mixed-budget-hard-soft")
		channels := setupRelaySoftCooldownChannels(t, modelName, 4, 1, 4)
		setRelaySoftCooldownChannelModelMapping(t, channels[0], "{")
		model.InitChannelCache()

		w, upstreamAttempts, usedChannels := runClaudeRelayWithStatuses(t, modelName, channels[0], []int{529, 529, http.StatusOK})

		assert.Equal(t, 3, upstreamAttempts)
		assert.Equal(t, 4, usedChannels)
		assert.Equal(t, http.StatusOK, w.Code)
	})
}

func TestRelayCountsSuccessAfterCoolingAffinityIsCleared(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-affinity-cleared-outcome")
	affinityKey := "affinity-cleared-outcome"
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", channels[0].Id).Update("priority", 1).Error)
	require.NoError(t, model.DB.Model(&model.Ability{}).Where("channel_id = ?", channels[0].Id).Update("priority", 1).Error)
	require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", channels[1].Id).Update("priority", 2).Error)
	require.NoError(t, model.DB.Model(&model.Ability{}).Where("channel_id = ?", channels[1].Id).Update("priority", 2).Error)
	model.InitChannelCache()
	configureClaudeAffinityForRelayTest(t)
	seedClaudeAffinityForRelayTest(t, modelName, affinityKey, channels[0].Id)
	service.RecordChannelSoftCooldown(nil, channels[0].Id, modelName, 529, "overloaded_error")
	outcomeBefore := gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{
		"outcome": service.SoftFailoverOutcomeSameRequestSuccess,
	})

	w, requestedHosts, adminInfo := runClaudeRelayThroughDistribute(t, modelName, affinityKey, "", func(host string) int {
		if host == "channel-9701.test" {
			return http.StatusOK
		}
		return http.StatusInternalServerError
	})

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []string{"channel-9701.test"}, requestedHosts)
	assertClaudeAffinityChannelForRelayTest(t, modelName, affinityKey, channels[1].Id)
	softCooldown, ok := adminInfo["soft_cooldown"].(map[string]interface{})
	assert.True(t, ok)
	assert.Equal(t, true, softCooldown["affinity_cleared"])
	assert.Equal(t, outcomeBefore+1, gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{
		"outcome": service.SoftFailoverOutcomeSameRequestSuccess,
	}))
}

func TestDistributeRelaySoftFailureFailoverRebindsAffinity(t *testing.T) {
	clock := newFakeCooldownClock(t)
	modelName := uniqueRelaySoftCooldownModelName("claude-full-soft-failover")
	affinityKey := "full-soft-failover"
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	configureClaudeAffinityForRelayTest(t)
	seedClaudeAffinityForRelayTest(t, modelName, affinityKey, channels[0].Id)

	// 529 属于第 2 类偶发故障：先由其他请求记下首次失败时间，3 秒后再失败即确认持续故障并立即冷却改粘。
	wInit, _, _ := runClaudeRelayThroughDistribute(t, modelName, "other-session-init", "", func(host string) int {
		if host == "channel-9700.test" {
			return 529
		}
		return http.StatusOK
	})
	require.Equal(t, http.StatusOK, wInit.Code)
	_, coolingBefore := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	require.False(t, coolingBefore)
	clock.Advance(3 * time.Second)

	appliedBefore := gatheredCounterValue(t, "newapi_channel_soft_cooldown_applied_total", map[string]string{
		"channel_id":  "9700",
		"error_class": "overloaded",
	})
	outcomeBefore := gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{
		"outcome": service.SoftFailoverOutcomeSameRequestSuccess,
	})

	w, requestedHosts, adminInfo := runClaudeRelayThroughDistribute(t, modelName, affinityKey, "", func(host string) int {
		if host == "channel-9700.test" {
			return 529
		}
		return http.StatusOK
	})

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), `"id":"msg_integration"`)
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, requestedHosts)
	assertClaudeAffinityChannelForRelayTest(t, modelName, affinityKey, channels[1].Id)
	entry, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.True(t, cooling)
	assert.Equal(t, "overloaded", entry.ErrorClass)
	softCooldown, ok := adminInfo["soft_cooldown"].(map[string]interface{})
	assert.True(t, ok)
	assert.Equal(t, true, softCooldown["applied"])
	assert.Equal(t, "overloaded", softCooldown["reason_class"])
	assert.Equal(t, false, softCooldown["cache_degraded"])
	// 失败渠道的会话绑定先清掉，成功后改绑到新渠道。
	assert.Equal(t, true, softCooldown["affinity_cleared"])
	assert.Equal(t, appliedBefore+1, gatheredCounterValue(t, "newapi_channel_soft_cooldown_applied_total", map[string]string{
		"channel_id":  "9700",
		"error_class": "overloaded",
	}))
	assert.Equal(t, outcomeBefore+1, gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{
		"outcome": service.SoftFailoverOutcomeSameRequestSuccess,
	}))
}

func TestDistributeUpstreamRequestRejectionFailsOverWithoutCoolingChannel(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("claude-request-rejection")
	affinityKey := "request-rejection-failover"
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	configureClaudeAffinityForRelayTest(t)
	seedClaudeAffinityForRelayTest(t, modelName, affinityKey, channels[0].Id)
	// 生产原文：上游只封这段对话，渠道本身对其他请求照常可用。
	rejection := `{"type":"error","error":{"type":"permission_error","message":"已拦截（Key 有效，无需重新登录）：这段对话中有请求被上游模型拒绝，此后 1 小时内这段对话的后续请求都会被拦截，不计费。开新对话即可继续，不属于违规。 | Blocked (your API key is valid; no need to log in again): The upstream model refused a request in this conversation. Further requests in this conversation are blocked for 1 hour after that refusal; start a new conversation to continue."}}`

	w, requestedHosts, _ := runClaudeRelayThroughDistribute(t, modelName, affinityKey, rejection, func(host string) int {
		if host == "channel-9700.test" {
			return http.StatusForbidden
		}
		return http.StatusOK
	})

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, requestedHosts)
	// 这段对话改走成功的渠道，原渠道不冷却，其他用户照常用。
	assertClaudeAffinityChannelForRelayTest(t, modelName, affinityKey, channels[1].Id)
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling)
}

func configureOpenAIChatAffinityForRelayTest(t *testing.T) {
	t.Helper()
	setting := operation_setting.GetChannelAffinitySetting()
	originalSetting := *setting
	setting.Enabled = true
	setting.SwitchOnSuccess = true
	setting.KeepOnChannelDisabled = false
	setting.DefaultTTLSeconds = 3600
	setting.Rules = []operation_setting.ChannelAffinityRule{
		{
			Name:              "openai chat relay integration",
			ModelRegex:        []string{"^summarization-.*$"},
			PathRegex:         []string{"^/v1/chat/completions$"},
			KeySources:        []operation_setting.ChannelAffinityKeySource{{Type: "gjson", Path: "user"}},
			IncludeUsingGroup: true,
			IncludeRuleName:   true,
		},
	}
	t.Cleanup(func() { *setting = originalSetting })
}

func seedOpenAIChatAffinityForRelayTest(t *testing.T, modelName string, affinityKey string, channelID int) {
	t.Helper()
	body := fmt.Sprintf(`{"model":"%s","user":"%s"}`, modelName, affinityKey)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	_, found := service.GetPreferredChannelByAffinity(c, modelName, "default")
	require.False(t, found)
	service.RecordChannelAffinity(c, channelID)
	t.Cleanup(func() { service.ClearCurrentChannelAffinityCache(c) })
}

func assertOpenAIChatAffinityChannelForRelayTest(t *testing.T, modelName string, affinityKey string, channelID int) {
	t.Helper()
	body := fmt.Sprintf(`{"model":"%s","user":"%s"}`, modelName, affinityKey)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")

	actualChannelID, found := service.GetPreferredChannelByAffinity(c, modelName, "default")
	assert.True(t, found)
	assert.Equal(t, channelID, actualChannelID)
}

func runOpenAIChatRelayThroughDistribute(
	t *testing.T,
	modelName string,
	affinityKey string,
	replyForHost func(string) upstreamReply,
) (*httptest.ResponseRecorder, []string, map[string]interface{}) {
	t.Helper()
	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	require.NotNil(t, httpClient)
	originalTransport := httpClient.Transport
	requestedHosts := make([]string, 0, 2)
	httpClient.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		requestedHosts = append(requestedHosts, req.URL.Host)
		reply := replyForHost(req.URL.Host)
		return &http.Response{
			StatusCode: reply.status,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(reply.body)),
			Request:    req,
		}, nil
	})
	t.Cleanup(func() { httpClient.Transport = originalTransport })

	adminInfo := map[string]interface{}{}
	router := gin.New()
	router.Use(func(c *gin.Context) {
		common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
	})
	router.Use(middleware.Distribute())
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		Relay(c, types.RelayFormatOpenAI)
		service.AppendChannelSoftCooldownAdminInfo(c, adminInfo)
	})
	body := fmt.Sprintf(
		`{"model":"%s","user":"%s","messages":[{"role":"user","content":"please summarize this synthetic test text"}]}`,
		modelName,
		affinityKey,
	)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w, requestedHosts, adminInfo
}

func TestDistributeAliyunDataInspectionFailsOverWithoutCoolingOrDisablingChannel(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("summarization-aliyun-inspection")
	affinityKey := "aliyun-inspection-failover"
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, true)
	withAutoDisable(t)
	origRanges := operation_setting.AutomaticDisableStatusCodeRanges
	operation_setting.AutomaticDisableStatusCodeRanges = []operation_setting.StatusCodeRange{{Start: 400, End: 400}}
	t.Cleanup(func() { operation_setting.AutomaticDisableStatusCodeRanges = origRanges })
	configureOpenAIChatAffinityForRelayTest(t)
	seedOpenAIChatAffinityForRelayTest(t, modelName, affinityKey, channels[0].Id)

	aliyunInspectionBody := `{"error":{"code":"data_inspection_failed","message":"Input text data may contain inappropriate content.","param":null,"type":"data_inspection_failed"},"request_id":"test"}`

	w, requestedHosts, adminInfo := runOpenAIChatRelayThroughDistribute(t, modelName, affinityKey, func(host string) upstreamReply {
		if host == "channel-9700.test" {
			return upstreamReply{status: http.StatusBadRequest, body: aliyunInspectionBody}
		}
		return upstreamReply{status: http.StatusOK, body: chatOKBody}
	})

	require.Eventually(t, func() bool {
		return gopool.WorkerCount() == 0
	}, 3*time.Second, 10*time.Millisecond)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "备用渠道成功")
	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, requestedHosts)
	// 原渠道不冷却、渠道模型没被禁用，会话粘性先清除并改粘到第二条渠道。
	_, cooling := service.GetChannelSoftCooldown(nil, channels[0].Id, modelName)
	assert.False(t, cooling)
	softCooldown, ok := adminInfo["soft_cooldown"].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, false, softCooldown["applied"])
	assert.Equal(t, true, softCooldown["affinity_cleared"])
	var disabledCount int64
	require.NoError(t, model.DB.Model(&model.ChannelModelDisabled{}).Where("channel_id = ? AND model = ?", channels[0].Id, modelName).Count(&disabledCount).Error)
	assert.Zero(t, disabledCount)
	var ability model.Ability
	require.NoError(t, model.DB.Where("channel_id = ? AND model = ?", channels[0].Id, modelName).First(&ability).Error)
	assert.True(t, ability.Enabled)
	assertOpenAIChatAffinityChannelForRelayTest(t, modelName, affinityKey, channels[1].Id)
}

func TestDistributeAliyunDataInspectionAllChannelsRejectedPreservesOriginalError(t *testing.T) {
	modelName := uniqueRelaySoftCooldownModelName("summarization-aliyun-all-rejected")
	affinityKey := "aliyun-inspection-all-rejected"
	channels := setupRelaySoftCooldownChannels(t, modelName, 2, 3, 5)
	useOpenAIChannels(t, channels, true)
	withAutoDisable(t)
	configureOpenAIChatAffinityForRelayTest(t)

	aliyunInspectionBody := `{"error":{"code":"data_inspection_failed","message":"Input text data may contain inappropriate content.","param":null,"type":"data_inspection_failed"},"request_id":"test"}`

	w, requestedHosts, _ := runOpenAIChatRelayThroughDistribute(t, modelName, affinityKey, func(string) upstreamReply {
		return upstreamReply{status: http.StatusBadRequest, body: aliyunInspectionBody}
	})

	require.Eventually(t, func() bool {
		return gopool.WorkerCount() == 0
	}, 3*time.Second, 10*time.Millisecond)

	assert.Equal(t, []string{"channel-9700.test", "channel-9701.test"}, requestedHosts)
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "data_inspection_failed")
	assert.Contains(t, w.Body.String(), "Input text data may contain inappropriate content.")
	assert.NotContains(t, w.Body.String(), string(types.ErrorCodeUpstreamUnavailable))
	assert.NotContains(t, w.Body.String(), service.UpstreamUnavailableMessage)
	for _, ch := range channels {
		_, cooling := service.GetChannelSoftCooldown(nil, ch.Id, modelName)
		assert.False(t, cooling)
		var disabledCount int64
		require.NoError(t, model.DB.Model(&model.ChannelModelDisabled{}).Where("channel_id = ? AND model = ?", ch.Id, modelName).Count(&disabledCount).Error)
		assert.Zero(t, disabledCount)
	}
}
