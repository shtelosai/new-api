package controller

import (
	"testing"

	"github.com/QuantumNous/new-api/model"
	"github.com/stretchr/testify/require"
)

func TestBuildFetchModelsHeaders_SkipsEndUserPlaceholder(t *testing.T) {
	t.Parallel()

	override := `{"User-Agent":"claude-cli/2.1.312","X-DeRouter-End-User":"{end_user_id}"}`
	ch := &model.Channel{HeaderOverride: &override}
	headers, err := buildFetchModelsHeaders(ch, "sk-test")
	require.NoError(t, err)
	require.Equal(t, "claude-cli/2.1.312", headers.Get("User-Agent"))
	require.Empty(t, headers.Get("X-DeRouter-End-User"), "拉模型列表没有令牌，不能发占位符原文")
}
