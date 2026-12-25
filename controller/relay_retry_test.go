package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newRetryTestContext() *gin.Context {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	return c
}

func newCanceledRetryTestContext() *gin.Context {
	c := newRetryTestContext()
	requestCtx, cancel := context.WithCancel(c.Request.Context())
	c.Request = c.Request.WithContext(requestCtx)
	cancel()
	return c
}

type relayRoundTripperFunc func(*http.Request) (*http.Response, error)

func (f relayRoundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func gatheredCounterValue(t *testing.T, metricName string, labels map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != metricName {
			continue
		}
		for _, metric := range family.GetMetric() {
			matched := true
			for labelName, labelValue := range labels {
				found := false
				for _, label := range metric.GetLabel() {
					if label.GetName() == labelName && label.GetValue() == labelValue {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if matched {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func withRetryStatusRanges(t *testing.T, ranges []operation_setting.StatusCodeRange) {
	t.Helper()
	orig := operation_setting.AutomaticRetryStatusCodeRanges
	operation_setting.AutomaticRetryStatusCodeRanges = ranges
	t.Cleanup(func() { operation_setting.AutomaticRetryStatusCodeRanges = orig })
}

func TestShouldRetryRetriesGatewayTimeoutWhenRetryAvailable(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 500, End: 599}})
	c := newRetryTestContext()
	err := types.InitOpenAIError(types.ErrorCodeBadResponseStatusCode, http.StatusGatewayTimeout)

	require.True(t, shouldRetry(c, err, 1))
}

func TestShouldRetryKeepsExplicitChannelPinnedOnChannelErrors(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 500, End: 599}})
	channelErr := types.NewError(
		errors.New("模型映射无效"),
		types.ErrorCodeChannelModelMappedError,
		types.ErrOptionWithSkipRetry(),
	)
	tests := []struct {
		name   string
		pinned bool
		err    *types.NewAPIError
		want   bool
	}{
		{name: "普通请求保留渠道错误重试", err: channelErr, want: true},
		{name: "指定渠道拒绝渠道错误重试", pinned: true, err: channelErr, want: false},
		{name: "指定渠道拒绝上游错误重试", pinned: true, err: types.InitOpenAIError(types.ErrorCodeBadResponseStatusCode, http.StatusBadGateway), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newRetryTestContext()
			if tt.pinned {
				common.SetContextKey(c, constant.ContextKeyTokenSpecificChannelId, "42")
			}
			assert.Equal(t, tt.want, shouldRetry(c, tt.err, 1))
		})
	}
}

func TestShouldRetryRetriesCloudflareTimeoutWhenRetryAvailable(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 500, End: 599}})
	c := newRetryTestContext()
	err := types.InitOpenAIError(types.ErrorCodeBadResponseStatusCode, 524)

	require.True(t, shouldRetry(c, err, 1))
}

func TestShouldRetryDoesNotRetryAfterResponseStarted(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 500, End: 599}})
	c := newRetryTestContext()
	c.String(http.StatusOK, "partial")
	err := types.InitOpenAIError(types.ErrorCodeBadResponseStatusCode, http.StatusGatewayTimeout)

	require.False(t, shouldRetry(c, err, 1))
}

func TestShouldRetryHonorsSkipRetryForGatewayTimeout(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 500, End: 599}})
	c := newRetryTestContext()
	err := types.NewErrorWithStatusCode(
		errors.New("upstream gateway timeout"),
		types.ErrorCodeBadResponseStatusCode,
		http.StatusGatewayTimeout,
		types.ErrOptionWithSkipRetry(),
	)

	require.False(t, shouldRetry(c, err, 1))
}

func TestShouldRetryRetriesConfiguredUpstreamBadRequest(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 400, End: 499}})
	c := newRetryTestContext()
	err := types.NewOpenAIError(
		errors.New("upstream rejected the request"),
		types.ErrorCodeBadResponseStatusCode,
		http.StatusBadRequest,
	)

	require.True(t, shouldRetry(c, err, 1))
}

func TestShouldRetryHonorsSkipRetryForUpstreamBadRequest(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 400, End: 499}})
	c := newRetryTestContext()
	err := types.NewOpenAIError(
		errors.New("invalid local request"),
		types.ErrorCodeInvalidRequest,
		http.StatusBadRequest,
		types.ErrOptionWithSkipRetry(),
	)

	require.False(t, shouldRetry(c, err, 1))
}

func TestShouldRetryDoesNotRetryUpstreamBadRequestAfterResponseStarted(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 400, End: 499}})
	c := newRetryTestContext()
	c.String(http.StatusOK, "partial")
	err := types.NewOpenAIError(
		errors.New("upstream rejected the request"),
		types.ErrorCodeBadResponseStatusCode,
		http.StatusBadRequest,
	)

	require.False(t, shouldRetry(c, err, 1))
}

func TestShouldRetryDoesNotRetryUpstreamBadRequestWithoutRetryBudget(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 400, End: 499}})
	c := newRetryTestContext()
	err := types.NewOpenAIError(
		errors.New("upstream rejected the request"),
		types.ErrorCodeBadResponseStatusCode,
		http.StatusBadRequest,
	)

	require.False(t, shouldRetry(c, err, 0))
}

func TestShouldRetryDoesNotRetryAlwaysSkipErrorCodeForBadRequest(t *testing.T) {
	withRetryStatusRanges(t, []operation_setting.StatusCodeRange{{Start: 400, End: 499}})
	c := newRetryTestContext()
	err := types.NewOpenAIError(
		errors.New("bad upstream response body"),
		types.ErrorCodeBadResponseBody,
		http.StatusBadRequest,
	)

	require.False(t, shouldRetry(c, err, 1))
}

func TestShouldRetryRetriesEmptyResponseBeforeWrite(t *testing.T) {
	c := newRetryTestContext()
	err := types.NewError(errors.New("upstream stream ended without any content"), types.ErrorCodeEmptyResponse)

	require.True(t, shouldRetry(c, err, 1))
}

func TestShouldRetryRetriesClaudeEmptyResponseAfterKeepalive(t *testing.T) {
	c := newRetryTestContext()
	_, writeErr := c.Writer.Write([]byte(": PING\n\n"))
	require.NoError(t, writeErr)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamGateActive, true)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamCommitted, false)
	err := types.NewError(errors.New("upstream stream ended with zero usage and no output"), types.ErrorCodeEmptyResponse)

	require.True(t, shouldRetry(c, err, 1))
}

func TestShouldRetryDoesNotRetryClaudeErrorAfterSemanticCommit(t *testing.T) {
	c := newRetryTestContext()
	_, writeErr := c.Writer.Write([]byte("data: partial\n\n"))
	require.NoError(t, writeErr)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamGateActive, true)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamCommitted, true)
	err := types.NewError(errors.New("upstream stream failed after output"), types.ErrorCodeEmptyResponse)

	require.False(t, shouldRetry(c, err, 1))
}

func TestRelayWritesClaudeStreamErrorAfterKeepalive(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	_, writeErr := c.Writer.Write([]byte(": PING\n\n"))
	require.NoError(t, writeErr)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamGateActive, true)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamCommitted, false)

	Relay(c, types.RelayFormatClaude)

	require.Contains(t, w.Body.String(), "event: error\n")
	require.Contains(t, w.Body.String(), "data: {\"type\":\"error\"")
	require.NotContains(t, w.Body.String(), "\n{\"error\":")
}

func TestRelayWritesOpenAIStreamErrorAfterKeepalive(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	_, writeErr := c.Writer.Write([]byte(": PING\n\n"))
	require.NoError(t, writeErr)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamGateActive, true)
	common.SetContextKey(c, constant.ContextKeyClaudeStreamCommitted, false)

	Relay(c, types.RelayFormatOpenAI)

	require.Contains(t, w.Body.String(), "data: {\"error\":")
	require.NotContains(t, w.Body.String(), "\n{\"error\":")
}

func TestRelayMarksSuccessfulClaudeRequest(t *testing.T) {
	if service.GetHttpClient() == nil {
		service.InitHttpClient()
	}
	httpClient := service.GetHttpClient()
	require.NotNil(t, httpClient)
	originalTransport := httpClient.Transport
	httpClient.Transport = relayRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body: io.NopCloser(strings.NewReader(
				`{"id":"msg_test","type":"message","role":"assistant","model":"claude-3-haiku-20240307","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":0,"output_tokens":0}}`,
			)),
			Request: req,
		}, nil
	})
	t.Cleanup(func() { httpClient.Transport = originalTransport })

	originalLogConsumeEnabled := common.LogConsumeEnabled
	originalRedisEnabled := common.RedisEnabled
	quotaSetting := operation_setting.GetQuotaSetting()
	originalQuotaSetting := *quotaSetting
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalHealthSetting := *healthSetting
	originalModelRatios, err := common.Marshal(ratio_setting.GetModelRatioCopy())
	require.NoError(t, err)
	require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(`{"claude-relay-success-test":0}`))
	common.LogConsumeEnabled = false
	common.RedisEnabled = false
	quotaSetting.EnableFreeModelPreConsume = false
	healthSetting.SoftFailureCooldownEnabled = true
	healthSetting.SoftFailureCooldownSeconds = 30
	t.Cleanup(func() {
		common.LogConsumeEnabled = originalLogConsumeEnabled
		common.RedisEnabled = originalRedisEnabled
		*quotaSetting = originalQuotaSetting
		*healthSetting = originalHealthSetting
		require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(string(originalModelRatios)))
	})

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude-relay-success-test","max_tokens":16,"messages":[{"role":"user","content":"hello"}]}`))
	c.Request.Header.Set("Content-Type", "application/json")
	common.SetContextKey(c, constant.ContextKeyOriginalModel, "claude-relay-success-test")
	common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{AcceptUnsetRatioModel: true})
	common.SetContextKey(c, constant.ContextKeyChannelId, 9501)
	common.SetContextKey(c, constant.ContextKeyChannelName, "claude-success-test")
	common.SetContextKey(c, constant.ContextKeyChannelType, constant.ChannelTypeAnthropic)
	common.SetContextKey(c, constant.ContextKeyChannelKey, "sk-test")
	common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, "https://claude.test")
	common.SetContextKey(c, constant.ContextKeyChannelRatio, float64(0))
	service.RecordChannelSoftCooldown(c, 9510, "claude-prior-soft-failure", 529, "overloaded_error")
	outcomeBefore := gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{"outcome": service.SoftFailoverOutcomeSameRequestSuccess})

	Relay(c, types.RelayFormatClaude)

	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"id":"msg_test"`)
	require.True(t, common.GetContextKeyBool(c, constant.ContextKeyClaudeRelaySucceeded))
	require.Equal(t, outcomeBefore+1, gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{"outcome": service.SoftFailoverOutcomeSameRequestSuccess}))
}

func TestShouldRetryDoesNotRetryAfterClientCancel(t *testing.T) {
	c := newCanceledRetryTestContext()

	tests := []struct {
		name string
		err  *types.NewAPIError
	}{
		{
			name: "empty response",
			err:  types.NewError(errors.New("upstream stream ended without any content"), types.ErrorCodeEmptyResponse),
		},
		{
			name: "channel error",
			err:  types.NewError(errors.New("no available key"), types.ErrorCodeChannelNoAvailableKey),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.False(t, shouldRetry(c, tt.err, 1))
		})
	}
}

func TestShouldRetryTaskRelayDoesNotRetryAfterClientCancel(t *testing.T) {
	c := newCanceledRetryTestContext()
	err := &dto.TaskError{
		Code:       "upstream_timeout",
		Message:    "upstream timeout",
		StatusCode: http.StatusGatewayTimeout,
	}

	require.False(t, shouldRetryTaskRelay(c, 1, err, 1))
}

// 2026-10-23 起冷却与切换覆盖所有协议，限流/过载的扩展预算不再只给 Claude。
func TestRelayAttemptLimitExpandsAllFormatsWhenSoftCooldownEnabled(t *testing.T) {
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalSetting := *healthSetting
	originalRetryTimes := common.RetryTimes
	t.Cleanup(func() {
		*healthSetting = originalSetting
		common.RetryTimes = originalRetryTimes
	})
	healthSetting.SoftFailureMaxAttempts = 5
	common.RetryTimes = 0
	c := newRetryTestContext()

	healthSetting.SoftFailureCooldownEnabled = false
	require.Equal(t, 1, relayAttemptLimit(c, types.RelayFormatClaude))

	healthSetting.SoftFailureCooldownEnabled = true
	require.Equal(t, 5, relayAttemptLimit(c, types.RelayFormatClaude))
	require.Equal(t, 5, relayAttemptLimit(c, types.RelayFormatOpenAIResponses))
	require.Equal(t, 5, relayAttemptLimit(c, types.RelayFormatOpenAI))

	c.Set(string(constant.ContextKeyTokenSpecificChannelId), "42")
	require.Equal(t, 1, relayAttemptLimit(c, types.RelayFormatClaude))

	c = newRetryTestContext()
	common.RetryTimes = 6
	require.Equal(t, 7, relayAttemptLimit(c, types.RelayFormatClaude), "开启冷却后不能缩小既有真实请求预算")
}

func TestRecordChannelSoftFailoverTerminalOutcomeMapsRelayState(t *testing.T) {
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalSetting := *healthSetting
	originalRedisEnabled := common.RedisEnabled
	healthSetting.SoftFailureCooldownEnabled = true
	healthSetting.SoftFailureCooldownSeconds = 30
	common.RedisEnabled = false
	t.Cleanup(func() {
		*healthSetting = originalSetting
		common.RedisEnabled = originalRedisEnabled
	})

	tests := []struct {
		name      string
		succeeded bool
		committed bool
		outcome   string
	}{
		{name: "same request success", succeeded: true, outcome: service.SoftFailoverOutcomeSameRequestSuccess},
		{name: "deferred after commit", committed: true, outcome: service.SoftFailoverOutcomeDeferredAfterCommit},
		{name: "exhausted", outcome: service.SoftFailoverOutcomeExhausted},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := newRetryTestContext()
			service.RecordChannelSoftCooldown(ctx, 9350+i, fmt.Sprintf("claude-outcome-%d", i), 529, "overloaded_error")
			common.SetContextKey(ctx, constant.ContextKeyClaudeStreamCommitted, tt.committed)
			before := gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{"outcome": tt.outcome})

			recordChannelSoftFailoverTerminalOutcome(ctx, tt.succeeded)

			require.Equal(t, before+1, gatheredCounterValue(t, "newapi_channel_soft_failover_total", map[string]string{"outcome": tt.outcome}))
		})
	}
}

func TestRecordChannelSoftCooldownForRelayHonorsRoutingBoundaries(t *testing.T) {
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalSetting := *healthSetting
	originalRedisEnabled := common.RedisEnabled
	healthSetting.SoftFailureCooldownEnabled = true
	healthSetting.SoftFailureCooldownSeconds = 30
	common.RedisEnabled = false
	t.Cleanup(func() {
		*healthSetting = originalSetting
		common.RedisEnabled = originalRedisEnabled
	})

	softErr := types.WithOpenAIError(types.OpenAIError{
		Message: "upstream rate limit exceeded",
		Type:    "rate_limit_error",
		Code:    "rate_limit_error",
	}, http.StatusTooManyRequests)
	hardErr := types.WithOpenAIError(types.OpenAIError{
		Message: "invalid api key",
		Type:    "authentication_error",
		Code:    "invalid_api_key",
	}, http.StatusUnauthorized)

	tests := []struct {
		name        string
		relayFormat types.RelayFormat
		info        *relaycommon.RelayInfo
		err         *types.NewAPIError
		setup       func(*gin.Context)
		enabled     bool
		wantCooling bool
		wantClass   string
	}{
		{name: "claude soft error", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{}, err: softErr, enabled: true, wantCooling: true},
		{name: "feature disabled", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{}, err: softErr, enabled: false},
		// 2026-10-23 起所有协议、所有渠道侧故障都冷却；请求本身的问题不冷却。
		{name: "non claude", relayFormat: types.RelayFormatOpenAIResponses, info: &relaycommon.RelayInfo{}, err: softErr, enabled: true, wantCooling: true},
		{name: "request error", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{}, err: types.WithOpenAIError(types.OpenAIError{
			Message: "prompt is too long", Type: "invalid_request_error"}, http.StatusBadRequest), enabled: true},
		{name: "specific channel", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{}, err: softErr, enabled: true, setup: func(c *gin.Context) {
			c.Set(string(constant.ContextKeyTokenSpecificChannelId), "42")
		}},
		{name: "admin channel test", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{IsChannelTest: true}, err: softErr, enabled: true},
		{name: "client canceled", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{}, err: softErr, enabled: true, setup: func(c *gin.Context) {
			requestCtx, cancel := context.WithCancel(c.Request.Context())
			c.Request = c.Request.WithContext(requestCtx)
			cancel()
		}},
		{name: "hard error", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{}, err: hardErr, enabled: true, wantCooling: true, wantClass: "unknown"},
		// 上游只拦这一条请求：换渠道重试，但不让其他用户绕开这个渠道。
		{name: "upstream rejected only this request", relayFormat: types.RelayFormatClaude, info: &relaycommon.RelayInfo{}, err: types.WithOpenAIError(types.OpenAIError{
			Message: "Blocked (your API key is valid; no need to log in again): This request is identical to one the upstream model refused within the last 7 days.",
			Type:    "permission_error"}, http.StatusForbidden), enabled: true},
		// 阿里云内容安全误拦：换渠道并清会话粘性，但不冷却渠道。
		{name: "aliyun data inspection failed", relayFormat: types.RelayFormatOpenAI, info: &relaycommon.RelayInfo{}, err: types.WithOpenAIError(types.OpenAIError{
			Message: "Input text data may contain inappropriate content.",
			Type:    "data_inspection_failed",
			Code:    "data_inspection_failed"}, http.StatusBadRequest), enabled: true},
	}

	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			channelID := 9300 + i
			modelName := fmt.Sprintf("claude-record-boundary-%d", i)
			c := newRetryTestContext()
			if tt.setup != nil {
				tt.setup(c)
			}
			healthSetting.SoftFailureCooldownEnabled = tt.enabled

			recordChannelSoftCooldownForRelay(c, tt.relayFormat, tt.info, channelID, modelName, tt.err, service.CooldownNow())

			healthSetting.SoftFailureCooldownEnabled = true
			entry, cooling := service.GetChannelSoftCooldown(c, channelID, modelName)
			require.Equal(t, tt.wantCooling, cooling)
			if tt.wantCooling {
				wantClass := tt.wantClass
				if wantClass == "" {
					wantClass = "rate_limit"
				}
				require.Equal(t, wantClass, entry.ErrorClass)
				require.Equal(t, tt.err.StatusCode, entry.StatusCode)
			}
		})
	}
}

func TestShouldRetryAliyunDataInspectionOnFailoverEligibleRequest(t *testing.T) {
	healthSetting := operation_setting.GetChannelHealthSetting()
	originalSetting := *healthSetting
	healthSetting.SoftFailureCooldownEnabled = true
	t.Cleanup(func() { *healthSetting = originalSetting })

	aliyunErr := types.WithOpenAIError(types.OpenAIError{
		Message: "Input text data may contain inappropriate content.",
		Type:    "data_inspection_failed",
		Code:    "data_inspection_failed",
	}, http.StatusBadRequest)

	tests := []struct {
		name       string
		pinned     bool
		retryTimes int
		err        *types.NewAPIError
		want       bool
	}{
		{
			name:       "可切换请求遇到阿里云内容安全 400 换渠道重试",
			retryTimes: 1,
			err:        aliyunErr,
			want:       true,
		},
		{
			name:       "可切换请求遇到阿里云仅有 code 的 400 换渠道重试",
			retryTimes: 1,
			err: types.WithOpenAIError(types.OpenAIError{
				Message: "输入内容审核未通过",
				Type:    "data_inspection_failed",
				Code:    "data_inspection_failed",
			}, http.StatusBadRequest),
			want: true,
		},
		{
			name:       "重试次数耗尽不再换渠道",
			retryTimes: 0,
			err:        aliyunErr,
			want:       false,
		},
		{
			name:       "指定渠道遇到阿里云 400 不换渠道",
			pinned:     true,
			retryTimes: 1,
			err:        aliyunErr,
			want:       false,
		},
		{
			name:       "context_length_exceeded 400 不换渠道",
			retryTimes: 1,
			err: types.WithOpenAIError(types.OpenAIError{
				Message: "This model's maximum context length is 8192 tokens.",
				Type:    "invalid_request_error",
				Code:    "context_length_exceeded",
			}, http.StatusBadRequest),
			want: false,
		},
		{
			name:       "普通 invalid_request_error 400 不换渠道",
			retryTimes: 1,
			err: types.WithOpenAIError(types.OpenAIError{
				Message: "messages: field required",
				Type:    "invalid_request_error",
			}, http.StatusBadRequest),
			want: false,
		},
		{
			name:       "泛泛含 inappropriate content 的 OpenAI content_policy 400 不换渠道",
			retryTimes: 1,
			err: types.WithOpenAIError(types.OpenAIError{
				Message: "Your request was rejected by our content_policy because it may contain inappropriate content.",
				Type:    "invalid_request_error",
				Code:    "content_policy_violation",
			}, http.StatusBadRequest),
			want: false,
		},
		{
			name:       "code=content_policy_violation 且含 data may contain inappropriate content 不换渠道",
			retryTimes: 1,
			err: types.WithOpenAIError(types.OpenAIError{
				Message: "Your data may contain inappropriate content.",
				Type:    "invalid_request_error",
				Code:    "content_policy_violation",
			}, http.StatusBadRequest),
			want: false,
		},
		{
			name:       "本地 new_api_error 带阿里云原文不换渠道",
			retryTimes: 1,
			err:        types.NewError(errors.New("data_inspection_failed: Input text data may contain inappropriate content."), types.ErrorCodeInvalidRequest),
			want:       false,
		},
		{
			name:       "违规费 code 带阿里云原文不换渠道",
			retryTimes: 1,
			err: types.WithOpenAIError(types.OpenAIError{
				Message: "Input text data may contain inappropriate content.",
				Type:    "data_inspection_failed",
				Code:    string(types.ErrorCodeViolationFeeGrokCSAM),
			}, http.StatusForbidden),
			want: false,
		},
		{
			name:       "CSAM 标记带阿里云原文不换渠道",
			retryTimes: 1,
			err: types.WithOpenAIError(types.OpenAIError{
				Message: "Input text data may contain inappropriate content. Failed check: SAFETY_CHECK_TYPE_CSAM",
				Type:    "data_inspection_failed",
				Code:    "data_inspection_failed",
			}, http.StatusBadRequest),
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newRetryTestContext()
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			if tt.pinned {
				c.Set("specific_channel_id", "42")
			}
			assert.Equal(t, tt.want, shouldRetry(c, tt.err, tt.retryTimes))
		})
	}
}
