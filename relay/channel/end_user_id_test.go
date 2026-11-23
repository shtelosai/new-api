package channel

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"

	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Derouter 文档要求的格式：^[A-Za-z0-9_.:-]{1,128}$
var derouterEndUserFormat = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)

func endUserTestContext(t *testing.T) *gin.Context {
	t.Helper()
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	return ctx
}

func endUserInfo(tokenID int, isTest bool) *relaycommon.RelayInfo {
	return &relaycommon.RelayInfo{
		TokenId:       tokenID,
		IsChannelTest: isTest,
		ChannelMeta: &relaycommon.ChannelMeta{
			HeadersOverride: map[string]any{
				"User-Agent":          "claude-cli/2.1.312",
				"X-DeRouter-End-User": "{end_user_id}",
			},
		},
	}
}

func TestProcessHeaderOverride_EndUserIDIsStablePerTokenAndValidFormat(t *testing.T) {
	t.Parallel()

	a1, err := processHeaderOverride(endUserInfo(176, false), endUserTestContext(t))
	require.NoError(t, err)
	a2, err := processHeaderOverride(endUserInfo(176, false), endUserTestContext(t))
	require.NoError(t, err)
	b, err := processHeaderOverride(endUserInfo(177, false), endUserTestContext(t))
	require.NoError(t, err)

	id := a1["x-derouter-end-user"]
	require.Len(t, id, 32)
	require.Regexp(t, derouterEndUserFormat, id)
	require.Equal(t, id, a2["x-derouter-end-user"], "同一令牌必须永远同一个值")
	require.NotEqual(t, id, b["x-derouter-end-user"], "不同令牌必须不同")
	require.NotContains(t, id, "176", "不能直接暴露令牌 id")
	require.Equal(t, "claude-cli/2.1.312", a1["user-agent"])
}

func TestProcessHeaderOverride_EndUserIDIgnoresClientSuppliedHeaders(t *testing.T) {
	t.Parallel()

	ctx := endUserTestContext(t)
	ctx.Request.Header.Set("X-DeRouter-End-User", "someone-else")
	ctx.Request.Header.Set("X-End-User", "someone-else")

	headers, err := processHeaderOverride(endUserInfo(176, false), ctx)
	require.NoError(t, err)
	require.Equal(t, gatewayEndUserID(&relaycommon.RelayInfo{TokenId: 176}), headers["x-derouter-end-user"])
	_, passed := headers["x-end-user"]
	require.False(t, passed, "客户端的 X-End-User 不得透传")
}

func TestProcessHeaderOverride_EndUserIDOmittedWithoutToken(t *testing.T) {
	t.Parallel()

	for _, info := range []*relaycommon.RelayInfo{endUserInfo(0, true), endUserInfo(0, false)} {
		headers, err := processHeaderOverride(info, endUserTestContext(t))
		require.NoError(t, err)
		_, ok := headers["x-derouter-end-user"]
		require.False(t, ok, "拿不到令牌时不发这个头，也不发占位符原文")
		require.Equal(t, "claude-cli/2.1.312", headers["user-agent"])
	}
}

func TestProcessHeaderOverride_ClientHeaderPlaceholderDoesNotExpandEndUserID(t *testing.T) {
	t.Parallel()

	ctx := endUserTestContext(t)
	ctx.Request.Header.Set("X-Trace-Id", "{end_user_id}")
	info := &relaycommon.RelayInfo{
		TokenId: 176,
		ChannelMeta: &relaycommon.ChannelMeta{
			HeadersOverride: map[string]any{"X-Upstream-Trace": "{client_header:X-Trace-Id}"},
		},
	}
	headers, err := processHeaderOverride(info, ctx)
	require.NoError(t, err)
	require.Equal(t, "{end_user_id}", headers["x-upstream-trace"], "客户端内容里不做占位符替换")
}
