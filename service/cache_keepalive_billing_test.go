package service

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/types"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const keepaliveSession = "0123456789abcdef0123456789abcdef"

func keepaliveContext(usage common.TworkUsage) *gin.Context {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Set(common.TworkUsageContextKey, usage)
	return ctx
}

func keepaliveRelayInfo(format types.RelayFormat) *relaycommon.RelayInfo {
	return &relaycommon.RelayInfo{
		RelayFormat:             format,
		FinalRequestRelayFormat: format,
		OriginModelName:         "claude-opus-5-5",
		PriceData: types.PriceData{
			ModelRatio:         1,
			CompletionRatio:    5,
			CacheRatio:         0.1,
			CacheCreationRatio: 1.25,
			GroupRatioInfo:     types.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}
}

var keepalive = common.TworkUsage{Aux: common.TworkAuxCacheKeepalive, Session: keepaliveSession}

// 实测续期请求：读缓存 2.6 万、未缓存输入 4、输出 1、写缓存 0。只免缓存读取，其余照常。
func TestCacheKeepaliveSkipsOnlyCacheReadForClaudeUsage(t *testing.T) {
	usage := &dto.Usage{PromptTokens: 4, CompletionTokens: 1, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 26000}}
	info := keepaliveRelayInfo(types.RelayFormatClaude)

	normal := calculateTextQuotaSummary(keepaliveContext(common.TworkUsage{Session: keepaliveSession}), info, usage)
	free := calculateTextQuotaSummary(keepaliveContext(keepalive), info, usage)

	assert.Equal(t, 4+2600+5, normal.Quota, "普通请求：输入 + 缓存读取 ×0.1 + 输出 ×5")
	assert.Equal(t, 4+5, free.Quota, "续期：只免缓存读取")
	assert.True(t, free.CacheReadFree)
	assert.Equal(t, 26000, free.CacheTokens, "日志里的缓存读取量照实记录")
}

// 冒充续期发大段未缓存输入或写缓存：照常扣，只白读缓存。
func TestCacheKeepaliveStillChargesUncachedInputCacheWriteAndOutput(t *testing.T) {
	usage := &dto.Usage{PromptTokens: 50000, CompletionTokens: 2000, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 10000, CachedCreationTokens: 8000}}
	info := keepaliveRelayInfo(types.RelayFormatClaude)
	free := calculateTextQuotaSummary(keepaliveContext(keepalive), info, usage)
	assert.Equal(t, 50000+10000+2000*5, free.Quota, "未缓存输入 + 写缓存 ×1.25 + 输出 ×5，缓存读取 0")
}

// OpenAI 口径的用量（prompt_tokens 含缓存读取）：缓存读取不能被当成普通输入多收。
func TestCacheKeepaliveSkipsOnlyCacheReadForOpenAIUsage(t *testing.T) {
	usage := &dto.Usage{PromptTokens: 26004, CompletionTokens: 1, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 26000}}
	info := keepaliveRelayInfo(types.RelayFormatOpenAI)
	normal := calculateTextQuotaSummary(keepaliveContext(common.TworkUsage{}), info, usage)
	free := calculateTextQuotaSummary(keepaliveContext(keepalive), info, usage)
	assert.Equal(t, 4+2600+5, normal.Quota)
	assert.Equal(t, 4+5, free.Quota)
}

func TestCacheKeepaliveRequiresSessionAndNoTurn(t *testing.T) {
	assert.False(t, common.TworkUsage{Aux: common.TworkAuxCacheKeepalive}.CacheReadFree(), "没有会话号不免")
	assert.False(t, common.TworkUsage{Aux: "composer_prediction", Session: keepaliveSession}.CacheReadFree(), "别的辅助请求不免")

	h := http.Header{}
	h.Set("X-Twork-Aux", common.TworkAuxCacheKeepalive)
	h.Set("X-Twork-Session", keepaliveSession)
	require.True(t, common.ParseTworkUsageHeaders(h).CacheReadFree())
	h.Set("X-Twork-Turn", keepaliveSession)
	assert.False(t, common.ParseTworkUsageHeaders(h).CacheReadFree(), "带回合号的是正常回复，不按续期算")
	h.Set("X-Twork-Turn", "not-a-hash")
	assert.False(t, common.ParseTworkUsageHeaders(h).CacheReadFree(), "带了不合法的回合号也不按续期算")
	h.Del("X-Twork-Turn")
	h.Set("X-Twork-Session", "not-a-hash")
	assert.False(t, common.ParseTworkUsageHeaders(h).CacheReadFree(), "会话号不合法不免")
}

// OpenRouter 转 Claude：输入里含缓存读取，先扣掉再按比例算；续期同样只免缓存读取那部分。
func TestCacheKeepaliveOpenRouterClaudeUsage(t *testing.T) {
	usage := &dto.Usage{UsageSemantic: "anthropic", PromptTokens: 26004, CompletionTokens: 1, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 26000}}
	info := keepaliveRelayInfo(types.RelayFormatClaude)
	info.ChannelMeta = &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeOpenRouter}
	normal := calculateTextQuotaSummary(keepaliveContext(common.TworkUsage{}), info, usage)
	free := calculateTextQuotaSummary(keepaliveContext(keepalive), info, usage)
	assert.Equal(t, 4+2600+5, normal.Quota)
	assert.Equal(t, 4+5, free.Quota)
}

// 续期免读只给 Claude：其他模型带同样的请求头，缓存读取照常按倍率收费。
func TestCacheKeepaliveDoesNotApplyToNonClaudeModels(t *testing.T) {
	usage := &dto.Usage{PromptTokens: 26004, CompletionTokens: 1, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 26000}}
	info := keepaliveRelayInfo(types.RelayFormatOpenAI)
	info.OriginModelName = "gpt-5"
	free := calculateTextQuotaSummary(keepaliveContext(keepalive), info, usage)
	assert.False(t, free.CacheReadFree)
	assert.Equal(t, 4+2600+5, free.Quota)
}

// 带命名空间的 Claude 模型名（与路由口径一致）也算续期。
func TestCacheKeepaliveRecognisesNamespacedClaudeModel(t *testing.T) {
	usage := &dto.Usage{PromptTokens: 4, CompletionTokens: 1, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 26000}}
	info := keepaliveRelayInfo(types.RelayFormatClaude)
	info.OriginModelName = "anthropic/claude-3.7-sonnet"
	free := calculateTextQuotaSummary(keepaliveContext(keepalive), info, usage)
	assert.True(t, free.CacheReadFree)
	assert.Equal(t, 4+5, free.Quota)
}
