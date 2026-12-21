package types

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestToClaudeErrorFallbackWhenCodeEmpty(t *testing.T) {
	tests := []struct {
		name     string
		err      *NewAPIError
		wantType string
	}{
		{
			name: "OpenAI 错误 Code 为 nil 时回退到 Type",
			err: WithOpenAIError(OpenAIError{
				Message: "prompt is too long",
				Type:    "invalid_request_error",
				Code:    nil,
			}, http.StatusBadRequest),
			wantType: "invalid_request_error",
		},
		{
			name: "OpenAI 错误 Code 为空字符串时回退到 Type",
			err: WithOpenAIError(OpenAIError{
				Message: "request exceeds maximum size",
				Type:    "request_too_large",
				Code:    "",
			}, http.StatusRequestEntityTooLarge),
			wantType: "request_too_large",
		},
		{
			name: "OpenAI 错误 Code 为空 ErrorCode 时回退到 Type",
			err: WithOpenAIError(OpenAIError{
				Message: "bad input",
				Type:    "invalid_request_error",
				Code:    ErrorCode(""),
			}, http.StatusBadRequest),
			wantType: "invalid_request_error",
		},
		{
			name: "OpenAI 错误有非空字符串 Code 时保持原样",
			err: WithOpenAIError(OpenAIError{
				Message: "rate limited",
				Type:    "rate_limit_error",
				Code:    "rate_limit_exceeded",
			}, http.StatusTooManyRequests),
			wantType: "rate_limit_exceeded",
		},
		{
			name: "OpenAI 错误有非空 ErrorCode 时保持原样",
			err: WithOpenAIError(OpenAIError{
				Message: "upstream unavailable",
				Type:    "server_error",
				Code:    ErrorCodeUpstreamUnavailable,
			}, http.StatusServiceUnavailable),
			wantType: string(ErrorCodeUpstreamUnavailable),
		},
		{
			name: "Claude 错误保持原 Type",
			err: WithClaudeError(ClaudeError{
				Message: "overloaded",
				Type:    "overloaded_error",
			}, http.StatusServiceUnavailable),
			wantType: "overloaded_error",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.err.ToClaudeError()
			assert.Equal(t, tc.wantType, got.Type)
			assert.NotEqual(t, "<nil>", got.Type)
		})
	}
}
