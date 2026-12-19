package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsChannelSideFailure(t *testing.T) {
	upstream := func(status int, errType, code, message string) *types.NewAPIError {
		return types.WithOpenAIError(types.OpenAIError{Message: message, Type: errType, Code: code}, status)
	}
	tests := []struct {
		name string
		err  *types.NewAPIError
		want bool
	}{
		{name: "上游 502", err: upstream(http.StatusBadGateway, "upstream_error", "", "The upstream service could not complete the request."), want: true},
		{name: "上游 429 限流", err: upstream(http.StatusTooManyRequests, "rate_limit_error", "", "Too many requests"), want: true},
		{name: "上游 401 凭证失效", err: upstream(http.StatusUnauthorized, "authentication_error", "invalid_api_key", "Invalid API key"), want: true},
		{name: "上游 404 模型不在该分组", err: upstream(http.StatusNotFound, "new_api_error", "model_not_found", `Model "claude-haiku-5-5" is not available for this group`), want: true},
		{name: "上游欠费", err: upstream(http.StatusTooManyRequests, "exceeded_current_quota_error", "", "suspended due to insufficient balance"), want: true},
		{name: "本网关连接上游失败", err: types.NewError(errors.New("dial tcp: timeout"), types.ErrorCodeDoRequestFailed), want: true},
		{name: "渠道配置错误", err: types.NewError(errors.New("no available key"), types.ErrorCodeChannelNoAvailableKey), want: true},
		{name: "重试时选不出渠道", err: types.NewError(errors.New("no untried channel"), types.ErrorCodeGetChannelFailed), want: true},
		{name: "上游 400 请求不合法", err: upstream(http.StatusBadRequest, "invalid_request_error", "", "messages: field required"), want: false},
		{name: "上游 413 请求太大", err: upstream(http.StatusRequestEntityTooLarge, "invalid_request_error", "", "request too large"), want: false},
		{name: "上下文超长但状态码是 500", err: upstream(http.StatusInternalServerError, "invalid_request_error", "", "prompt is too long: 250000 tokens > 200000 maximum"), want: false},
		{name: "内容审核", err: upstream(http.StatusForbidden, "data_inspection_failed", "", "Input data may contain inappropriate content."), want: false},
		{name: "用户自己积分不足", err: types.NewErrorWithStatusCode(errors.New("用户额度不足"), types.ErrorCodeInsufficientUserQuota, http.StatusForbidden), want: false},
		{name: "本网关请求校验失败", err: types.NewError(errors.New("invalid request"), types.ErrorCodeInvalidRequest), want: false},
		{name: "空错误", err: nil, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsChannelSideFailure(tt.err))
		})
	}
}

func TestChainedUpstreamUnavailableIsSoftFailure(t *testing.T) {
	// 上游也是本网关：它回的统一繁忙错误只冷却，不能被下游按 503 写成禁用。
	chained := types.WithOpenAIError(types.OpenAIError{Message: UpstreamUnavailableMessage, Type: "new_api_error", Code: "upstream_unavailable"}, http.StatusServiceUnavailable)
	assert.True(t, IsSoftModelHealthError(chained))
}

func TestIsChannelSideFailureExcludesUserCausedUpstreamErrors(t *testing.T) {
	// Claude 流内错误一律包成 500：非法请求要按结构化类型认出来，不说成繁忙。
	streamInvalid := types.WithClaudeError(types.ClaudeError{Type: "invalid_request_error", Message: "messages.0.content: tool_use ids must be unique"}, http.StatusInternalServerError)
	assert.False(t, IsChannelSideFailure(streamInvalid))
	// 内容审核与违规费：已经可能收了违规费，不能提示「不是你的问题」。
	csam := types.WithOpenAIError(types.OpenAIError{Message: "Failed check: SAFETY_CHECK_TYPE_CSAM", Type: "invalid_request_error"}, http.StatusForbidden)
	assert.False(t, IsChannelSideFailure(csam))
	violation := types.NewErrorWithStatusCode(errors.New("违规"), types.ErrorCode("violation_fee.grok.csam"), http.StatusForbidden)
	assert.False(t, IsChannelSideFailure(violation))
	// 渠道不支持这次请求的协议：换个渠道就可能成功。
	assert.True(t, IsChannelSideFailure(types.NewError(errors.New("not implemented"), types.ErrorCodeChannelUnsupportedProtocol)))
}

func TestIsHardChannelFailure(t *testing.T) {
	upstream := func(status int, errType, code, message string) *types.NewAPIError {
		return types.WithOpenAIError(types.OpenAIError{Message: message, Type: errType, Code: code}, status)
	}
	tests := []struct {
		name string
		err  *types.NewAPIError
		want bool
	}{
		{name: "鉴权失败", err: upstream(http.StatusUnauthorized, "authentication_error", "invalid_api_key", "Invalid API key"), want: true},
		{name: "没开通该模型", err: upstream(http.StatusNotFound, "new_api_error", "model_not_found", "not available for this group"), want: true},
		{name: "上游欠费", err: upstream(http.StatusTooManyRequests, "exceeded_current_quota_error", "", "insufficient balance"), want: true},
		{name: "渠道没有可用密钥", err: types.NewError(errors.New("no keys"), types.ErrorCodeChannelNoAvailableKey), want: true},
		{name: "一次 500", err: upstream(http.StatusInternalServerError, "server_error", "", "internal error"), want: false},
		{name: "502", err: upstream(http.StatusBadGateway, "upstream_error", "", "bad gateway"), want: false},
		{name: "限流", err: upstream(http.StatusTooManyRequests, "rate_limit_error", "", "too many requests"), want: false},
		{name: "连接失败", err: types.NewError(errors.New("dial tcp"), types.ErrorCodeDoRequestFailed), want: false},
		{name: "协议不支持", err: types.NewError(errors.New("not implemented"), types.ErrorCodeChannelUnsupportedProtocol), want: false},
		{name: "请求本身的问题", err: upstream(http.StatusBadRequest, "invalid_request_error", "", "bad input"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, IsHardChannelFailure(tt.err))
		})
	}
}

func TestUpstreamRequestRejectionFailsOverWithoutDisablingChannel(t *testing.T) {
	origEnabled := common.AutomaticDisableChannelEnabled
	origRanges := operation_setting.AutomaticDisableStatusCodeRanges
	common.AutomaticDisableChannelEnabled = true
	operation_setting.AutomaticDisableStatusCodeRanges = []operation_setting.StatusCodeRange{{Start: 401, End: 401}, {Start: 403, End: 403}}
	t.Cleanup(func() {
		common.AutomaticDisableChannelEnabled = origEnabled
		operation_setting.AutomaticDisableStatusCodeRanges = origRanges
	})
	derouterBlock := func(message string) *types.NewAPIError {
		return types.WithOpenAIError(types.OpenAIError{Message: message, Type: "permission_error"}, http.StatusForbidden)
	}

	// 生产日志原文（P-000020 等）：上游只拦这一条请求或这段对话，换个渠道就可能过，渠道本身没坏。
	requestScoped := []struct{ name, message string }{
		{"7 天内被拒过的相同请求", "已拦截（Key 有效，无需重新登录）：这条请求与上游模型在 7 天内拒绝过的请求完全相同，原样重发会再次被拒，不计费。修改内容或跳过这一条即可，不属于违规。 | Blocked (your API key is valid; no need to log in again): This request is identical to one the upstream model refused within the last 7 days. Resending it unchanged will be refused again; change the content or skip this item."},
		{"对话里有请求被拒后封 1 小时", "已拦截（Key 有效，无需重新登录）：这段对话中有请求被上游模型拒绝，此后 1 小时内这段对话的后续请求都会被拦截，不计费。开新对话即可继续，不属于违规。 | Blocked (your API key is valid; no need to log in again): The upstream model refused a request in this conversation. Further requests in this conversation are blocked for 1 hour after that refusal; start a new conversation to continue."},
		{"对话里拒绝了回答", "已拦截（Key 有效，无需重新登录）：Claude / OpenAI 在这段对话里拒绝了回答，这段对话暂时不能再接着发（不计费）。开一段新对话就行，不算违规。 | Blocked (your API key is valid; no need to log in again): Claude / OpenAI refused a request in this conversation. Further requests in this conversation are blocked for 1 hour after that refusal; start a new conversation to continue."},
	}
	for _, tt := range requestScoped {
		t.Run(tt.name, func(t *testing.T) {
			// 原文中文在前；中间环节截掉英文半句时也要认得出。
			chineseOnly, _, _ := strings.Cut(tt.message, " | ")
			for _, message := range []string{tt.message, chineseOnly} {
				err := derouterBlock(message)
				assert.True(t, IsChannelSideFailure(err), "仍换渠道重试")
				assert.False(t, ShouldEscalateChannelFailure(err, 0))
				assert.False(t, ShouldEscalateChannelFailure(err, ChannelCooldownStrikesBeforeDisable))
				assert.False(t, ShouldDisableChannel(err))
			}
		})
	}

	// 按 Key 或客户端整体拦截：这个渠道对所有请求都接不了（12-04 渠道 269 成功数归零），照旧禁用。
	channelWide := []struct{ name, message string }{
		{"Key 在该模型上被封", "已拦截（Key 有效，无需重新登录）：此 Key 下未带终端用户标识（X-End-User 请求头）的请求在 claude-haiku-5-5 上多次被上游拒绝，该 Key 在此模型上已被停用，不会自动解除。"},
		{"只接受 Claude Code 客户端", "已拦截（Key 有效，无需重新登录）：Claude 模型目前只接受 Claude Code 这类客户端发来的请求。 | Blocked (your API key is valid; no need to log in again): Claude models currently accept requests only from clients such as Claude Code."},
	}
	for _, tt := range channelWide {
		t.Run(tt.name, func(t *testing.T) {
			err := derouterBlock(tt.message)
			assert.True(t, ShouldEscalateChannelFailure(err, 0))
			assert.True(t, ShouldDisableChannel(err))
		})
	}
}

func TestAliyunDataInspectionIsUpstreamRequestRejection(t *testing.T) {
	origEnabled := common.AutomaticDisableChannelEnabled
	origRanges := operation_setting.AutomaticDisableStatusCodeRanges
	common.AutomaticDisableChannelEnabled = true
	operation_setting.AutomaticDisableStatusCodeRanges = []operation_setting.StatusCodeRange{{Start: 400, End: 400}}
	t.Cleanup(func() {
		common.AutomaticDisableChannelEnabled = origEnabled
		operation_setting.AutomaticDisableStatusCodeRanges = origRanges
	})

	parseRelay400 := func(showBody bool, body string) *types.NewAPIError {
		resp := &http.Response{
			StatusCode: http.StatusBadRequest,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(body)),
		}
		return RelayErrorHandler(context.Background(), resp, showBody)
	}

	compatibleBody := `{"error":{"code":"data_inspection_failed","message":"Input text data may contain inappropriate content.","param":null,"type":"data_inspection_failed"},"request_id":"test"}`
	// 验证真实形状的阿里云 OpenAI 兼容 400 经过 RelayErrorHandler 解析后，err.Error() 不含 code/type，
	// 因此阿里云判定读取 ToOpenAIError() 的 Type/Code/Message。
	parsedCompatible := parseRelay400(false, compatibleBody)
	assert.Equal(t, "Input text data may contain inappropriate content.", parsedCompatible.Error())

	tests := []struct {
		name          string
		err           *types.NewAPIError
		wantRejection bool
	}{
		{
			name:          "兼容模式完整回包经 RelayErrorHandler(showBody=false) 解析",
			err:           parsedCompatible,
			wantRejection: true,
		},
		{
			name:          "兼容模式完整回包经 RelayErrorHandler(showBody=true) 解析",
			err:           parseRelay400(true, compatibleBody),
			wantRejection: true,
		},
		{
			name:          "兼容模式只有 code/type 没有英文 message（经 RelayErrorHandler 解析）",
			err:           parseRelay400(false, `{"error":{"code":"data_inspection_failed","message":"输入内容审核未通过","param":null,"type":"data_inspection_failed"},"request_id":"test"}`),
			wantRejection: true,
		},
		{
			name:          "只有 code/type 无 message",
			err:           types.WithOpenAIError(types.OpenAIError{Code: "data_inspection_failed", Type: "data_inspection_failed"}, http.StatusBadRequest),
			wantRejection: true,
		},
		{
			name:          "只有 Input data message",
			err:           types.WithOpenAIError(types.OpenAIError{Type: "invalid_request_error", Message: "Input data may contain inappropriate content."}, http.StatusBadRequest),
			wantRejection: true,
		},
		{
			name:          "只有 Input text data message",
			err:           types.WithOpenAIError(types.OpenAIError{Type: "invalid_request_error", Message: "Input text data may contain inappropriate content."}, http.StatusBadRequest),
			wantRejection: true,
		},
		{
			name:          "只有 Input image data message",
			err:           types.WithOpenAIError(types.OpenAIError{Type: "invalid_request_error", Message: "Input image data may contain inappropriate content."}, http.StatusBadRequest),
			wantRejection: true,
		},
		{
			name:          "只有 Output data message",
			err:           types.WithOpenAIError(types.OpenAIError{Type: "invalid_request_error", Message: "Output data may contain inappropriate content."}, http.StatusBadRequest),
			wantRejection: true,
		},
		{
			name:          "context_length_exceeded 400 不算单请求拒绝",
			err:           types.WithOpenAIError(types.OpenAIError{Code: "context_length_exceeded", Type: "invalid_request_error", Message: "This model's maximum context length is 8192 tokens."}, http.StatusBadRequest),
			wantRejection: false,
		},
		{
			name:          "普通 invalid_request_error 400 不算单请求拒绝",
			err:           types.WithOpenAIError(types.OpenAIError{Type: "invalid_request_error", Message: "messages: field required"}, http.StatusBadRequest),
			wantRejection: false,
		},
		{
			name:          "泛泛含 inappropriate content 的 OpenAI content_policy 不匹配阿里云",
			err:           types.WithOpenAIError(types.OpenAIError{Code: "content_policy_violation", Type: "invalid_request_error", Message: "Your request was rejected by our content_policy because it may contain inappropriate content."}, http.StatusBadRequest),
			wantRejection: false,
		},
		{
			name:          "code=content_policy_violation 且含 data may contain inappropriate content 不匹配阿里云",
			err:           types.WithOpenAIError(types.OpenAIError{Code: "content_policy_violation", Type: "invalid_request_error", Message: "Your data may contain inappropriate content."}, http.StatusBadRequest),
			wantRejection: false,
		},
		{
			name:          "本地 new_api_error 带阿里云原文不算单请求拒绝",
			err:           types.NewError(errors.New("data_inspection_failed: Input text data may contain inappropriate content."), types.ErrorCodeInvalidRequest),
			wantRejection: false,
		},
		{
			name:          "违规费 code 带阿里云原文不算单请求拒绝",
			err:           types.WithOpenAIError(types.OpenAIError{Code: string(types.ErrorCodeViolationFeeGrokCSAM), Type: "data_inspection_failed", Message: "Input text data may contain inappropriate content."}, http.StatusForbidden),
			wantRejection: false,
		},
		{
			name:          "CSAM 标记带阿里云原文不算单请求拒绝",
			err:           types.WithOpenAIError(types.OpenAIError{Code: "data_inspection_failed", Type: "data_inspection_failed", Message: "Input text data may contain inappropriate content. Failed check: SAFETY_CHECK_TYPE_CSAM"}, http.StatusBadRequest),
			wantRejection: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.wantRejection, IsUpstreamRequestRejection(tt.err))
			assert.False(t, IsChannelSideFailure(tt.err))
			assert.False(t, ShouldEscalateChannelFailure(tt.err, 0))
			assert.False(t, ShouldEscalateChannelFailure(tt.err, ChannelCooldownStrikesBeforeDisable))
			if tt.wantRejection {
				assert.False(t, ShouldDisableChannel(tt.err))
			}
		})
	}
}

func TestRecordChannelFailureCooldownCountsConsecutiveEpisodes(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 30)
	const channelID = 92001
	const modelName = "strikes-model"
	cleanupChannelSoftCooldownKey(t, channelID, modelName)
	key := fmt.Sprintf("%d:%s", channelID, modelName)

	// 第一次失败冷却 1 次；冷却期内再失败不加。
	assert.Equal(t, 1, RecordChannelFailureCooldown(nil, channelID, modelName, 502, "upstream_error"))
	assert.Equal(t, 1, RecordChannelFailureCooldown(nil, channelID, modelName, 502, "upstream_error"))

	// 冷却到期后试探又失败才加一次。
	for want := 2; want <= 3; want++ {
		entry, found, err := getChannelSoftCooldownCache().Get(key)
		require.NoError(t, err)
		require.True(t, found)
		entry.ExpiresAt = time.Now().Add(-time.Second)
		require.NoError(t, getChannelSoftCooldownCache().SetWithTTL(key, entry, time.Minute))
		assert.Equal(t, want, RecordChannelFailureCooldown(nil, channelID, modelName, 502, "upstream_error"))
	}
}

func TestFixedChannelRequestsAreNotFailoverEligible(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 30)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	assert.True(t, ChannelFailoverEligible(c))
	common.SetContextKey(c, constant.ContextKeyTworkExplicitChannelRoute, true)
	assert.False(t, ChannelFailoverEligible(c), "用户指定了具体渠道，只走那个渠道")
}

func TestIsChannelSideFailureHonorsStructuredChannelMarkersOn400(t *testing.T) {
	// 有的上游用 400 回「没开通该模型 / 密钥无效」：仍是渠道的问题，而且明确坏掉。
	notEnabled := types.WithOpenAIError(types.OpenAIError{Message: "model not available", Type: "invalid_request_error", Code: "model_not_found"}, http.StatusBadRequest)
	assert.True(t, IsChannelSideFailure(notEnabled))
	assert.True(t, IsHardChannelFailure(notEnabled))
	badKey := types.WithOpenAIError(types.OpenAIError{Message: "bad key", Type: "invalid_request_error", Code: "invalid_api_key"}, http.StatusBadRequest)
	assert.True(t, IsHardChannelFailure(badKey))
}

func TestCoolingFallbackSharesProbeLeaseAcrossRequests(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 30)
	const channelID = 92101
	const modelName = "fallback-lease"
	cleanupChannelSoftCooldownKey(t, channelID, modelName)
	key := fmt.Sprintf("%d:%s", channelID, modelName)
	RecordChannelFailureCooldown(nil, channelID, modelName, 502, "upstream_error")
	entry, found, err := getChannelSoftCooldownCache().Get(key)
	require.NoError(t, err)
	require.True(t, found)

	newCtx := func() *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		return c
	}
	first, second := newCtx(), newCtx()
	// 全冷却时同一渠道同一时刻只放一个请求过去。
	assert.True(t, claimCoolingFallback(first, key, entry))
	assert.False(t, claimCoolingFallback(second, key, entry))

	// 放行的这次试探失败：哪怕还在冷却期内也算新的一次。
	assert.Equal(t, 2, RecordChannelFailureCooldown(first, channelID, modelName, 502, "upstream_error"))
}

func TestModelHasConfiguredChannelsAcrossAutoGroups(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 30)
	cleanServiceTokenRoutingTables(t)
	require.NoError(t, model.DB.Create(&model.Ability{Group: "vip", Model: "configured-model", ChannelId: 1, Enabled: false}).Error)
	assert.True(t, model.ModelHasConfiguredChannels("auto", "configured-model", 0, false))
	assert.True(t, model.ModelHasConfiguredChannels("vip", "configured-model", 0, false), "禁用中的渠道也算配过")
	assert.False(t, model.ModelHasConfiguredChannels("default", "configured-model", 0, false))
	assert.False(t, model.ModelHasConfiguredChannels("auto", "never-configured-model", 0, false))
}

func TestExpiredCooldownProbeLeaseCannotBeBypassedAndSuccessClearsStrikes(t *testing.T) {
	setupChannelSoftCooldownTest(t, true, 30)
	const channelID = 92201
	const modelName = "probe-lease"
	cleanupChannelSoftCooldownKey(t, channelID, modelName)
	key := fmt.Sprintf("%d:%s", channelID, modelName)
	RecordChannelFailureCooldown(nil, channelID, modelName, 502, "upstream_error")
	entry, _, err := getChannelSoftCooldownCache().Get(key)
	require.NoError(t, err)
	entry.ExpiresAt = time.Now().Add(-time.Second)
	entry.ProbeAfterExpiry = true
	require.NoError(t, getChannelSoftCooldownCache().SetWithTTL(key, entry, time.Minute))

	newCtx := func() *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		return c
	}
	prober, other := newCtx(), newCtx()
	_, cooling := GetChannelSoftCooldown(prober, channelID, modelName)
	require.False(t, cooling, "第一个请求拿到试探名额")
	seen, cooling := GetChannelSoftCooldown(other, channelID, modelName)
	require.True(t, cooling)
	// 别的请求拿着读到的记录走「全冷却放行」，也拿不到第二个名额。
	assert.False(t, claimCoolingFallback(other, key, seen))
	assert.True(t, seen.AvailableAt().After(time.Now()))

	// 试探成功：整条记录清掉，连续次数归零。
	CompleteResponsesRecovery(prober, channelID, modelName)
	_, found, err := getChannelSoftCooldownCache().Get(key)
	require.NoError(t, err)
	assert.False(t, found)
}
