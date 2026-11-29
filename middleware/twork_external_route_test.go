package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type externalRouteResult struct {
	ChannelID  int    `json:"channel_id"`
	RouteModel string `json:"route_model"`
	OMPVersion string `json:"omp_version"`
	WireAPI    string `json:"wire_api"`
}

// 外部工具的请求：不带任何 X-Twork-* 头，只有令牌。
func requestExternal(t *testing.T, tokenID int, path, modelName string, headers map[string]string) (int, externalRouteResult) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(func(c *gin.Context) {
		common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
		common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
		common.SetContextKey(c, constant.ContextKeyTokenId, tokenID)
	})
	router.Use(Distribute())
	router.POST(path, func(c *gin.Context) {
		policy, _ := common.GetContextKeyType[model.TworkRoutePolicy](c, constant.ContextKeyTworkRoutePolicy)
		c.JSON(http.StatusOK, externalRouteResult{
			ChannelID:  c.GetInt("channel_id"),
			RouteModel: common.GetContextKeyString(c, constant.ContextKeyTworkRouteModel),
			OMPVersion: common.GetContextKeyString(c, constant.ContextKeyTworkOMPVersion),
			WireAPI:    policy.WireAPI,
		})
	})
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"model":"`+modelName+`"}`))
	req.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	var result externalRouteResult
	if rec.Code == http.StatusOK {
		require.NoError(t, common.Unmarshal(rec.Body.Bytes(), &result))
	}
	return rec.Code, result
}

func seedOMPChannel(t *testing.T, id int, modelName, wire, profile string, tokenID int) {
	t.Helper()
	seedDistributorChannel(t, id, modelName, 10)
	setting := `{"twork_runtime":"omp","twork_wire_api":"` + wire + `","twork_omp_compatibility":"` + profile + `"}`
	require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", id).Update("setting", setting).Error)
	if tokenID > 0 {
		require.NoError(t, model.DB.Create(&model.TokenModelChannel{TokenId: tokenID, ModelId: modelName, ChannelId: id}).Error)
	}
}

func TestExternalRequestShouldUseOMPRouteWhenModelOnlyHasOMPChannel(t *testing.T) {
	require.NoError(t, i18n.Init())
	setupDistributorTokenAffinityDB(t)
	seedOMPChannel(t, 7101, "gpt-omp-only", "responses", "openai", 71)
	model.InitChannelCache()

	code, result := requestExternal(t, 71, "/v1/responses", "gpt-omp-only", nil)

	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, 7101, result.ChannelID)
	assert.Equal(t, "gpt-omp-only", result.RouteModel)
	assert.Equal(t, dto.TworkOMPSnapshotVersion(), result.OMPVersion)
	assert.Equal(t, "responses", result.WireAPI)
}

func TestExternalRequestShouldMatchOMPWireToRequestPath(t *testing.T) {
	require.NoError(t, i18n.Init())
	setupDistributorTokenAffinityDB(t)
	seedOMPChannel(t, 7201, "claude-omp-only", "anthropic-messages", "anthropic", 72)
	model.InitChannelCache()

	code, result := requestExternal(t, 72, "/v1/messages", "claude-omp-only", nil)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, 7201, result.ChannelID)
	assert.Equal(t, "anthropic-messages", result.WireAPI)

	// 跨协议不补偿：Claude 渠道不能被 Chat Completions 请求拿到。
	code, _ = requestExternal(t, 72, "/v1/chat/completions", "claude-omp-only", nil)
	assert.NotEqual(t, http.StatusOK, code)
}

func TestExternalRequestShouldKeepLegacyRouteWhenLegacyChannelExists(t *testing.T) {
	require.NoError(t, i18n.Init())
	setupDistributorTokenAffinityDB(t)
	seedDistributorChannel(t, 7301, "shared-model", 0)
	seedOMPChannel(t, 7302, "shared-model", "chat-completions", "aiand", 73)
	model.InitChannelCache()

	code, result := requestExternal(t, 73, "/v1/chat/completions", "shared-model", nil)

	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, 7301, result.ChannelID)
	assert.Empty(t, result.RouteModel)
	assert.Empty(t, result.OMPVersion)
}

func TestExternalRouteShouldNotApplyWhenAnyTworkHeaderIsPresent(t *testing.T) {
	require.NoError(t, i18n.Init())
	setupDistributorTokenAffinityDB(t)
	seedOMPChannel(t, 7401, "gpt-omp-only", "responses", "openai", 74)
	model.InitChannelCache()

	code, _ := requestExternal(t, 74, "/v1/responses", "gpt-omp-only", map[string]string{"X-Twork-Session": "s1"})

	assert.NotEqual(t, http.StatusOK, code)
}

func TestExternalRouteShouldNotApplyWithoutTokenGrant(t *testing.T) {
	require.NoError(t, i18n.Init())
	setupDistributorTokenAffinityDB(t)
	seedOMPChannel(t, 7501, "gpt-omp-only", "responses", "openai", 0)
	model.InitChannelCache()

	code, _ := requestExternal(t, 75, "/v1/responses", "gpt-omp-only", nil)

	assert.NotEqual(t, http.StatusOK, code)
}
