package common

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tworkResponsesCase struct {
	path    string
	apiType int
	flag    bool
}

func tworkResponsesContext(t *testing.T, path string, payload map[string]any) *gin.Context {
	t.Helper()
	raw, err := common.Marshal(payload)
	require.NoError(t, err)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", path, strings.NewReader(string(raw)))
	common.SetContextKey(c, constant.ContextKeyTworkOMPVersion, "18.14.2")
	return c
}

func buildWith(t *testing.T, c *gin.Context, tc tworkResponsesCase) map[string]any {
	t.Helper()
	info := &RelayInfo{ChannelMeta: &ChannelMeta{ApiType: tc.apiType, UpstreamModelName: "gpt-6.2-sol", ChannelSetting: dto.ChannelSettings{
		TworkRuntime: "omp", TworkWireAPI: "responses", TworkInstructionsAsDeveloper: tc.flag,
	}}}
	data, err := BuildTworkModelRequest(c, info)
	require.NoError(t, err)
	var body map[string]any
	require.NoError(t, common.Unmarshal(data, &body))
	return body
}

func responsesPayload(instructions any, input any) map[string]any {
	return map[string]any{"model": "original", "instructions": instructions, "input": input}
}

var nativeResponses = tworkResponsesCase{path: "/v1/responses", apiType: constant.APITypeOpenAI, flag: true}

func TestShouldMoveLongInstructionsIntoLeadingDeveloperMessageWhenChannelOptsIn(t *testing.T) {
	long := strings.Repeat("S", 5000)
	body := buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload(long, []any{map[string]any{"role": "user", "content": "hi"}})), nativeResponses)
	assert.Equal(t, TworkInstructionsStub, body["instructions"])
	input := body["input"].([]any)
	require.Len(t, input, 2)
	assert.Equal(t, map[string]any{"role": "developer", "content": long}, input[0])
	assert.Equal(t, "user", input[1].(map[string]any)["role"])
}

func TestShouldLeaveInstructionsWhenChannelDoesNotOptIn(t *testing.T) {
	long := strings.Repeat("S", 5000)
	tc := nativeResponses
	tc.flag = false
	body := buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload(long, []any{map[string]any{"role": "user", "content": "hi"}})), tc)
	assert.Equal(t, long, body["instructions"])
	assert.Len(t, body["input"].([]any), 1)
}

func TestShouldBeIdempotentWhenClientAlreadyMovedInstructions(t *testing.T) {
	long := strings.Repeat("S", 5000)
	migrated := []any{map[string]any{"role": "developer", "content": long}, map[string]any{"role": "user", "content": "hi"}}
	body := buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload(TworkInstructionsStub, migrated)), nativeResponses)
	assert.Equal(t, TworkInstructionsStub, body["instructions"])
	input := body["input"].([]any)
	require.Len(t, input, 2)
	assert.Equal(t, map[string]any{"role": "developer", "content": long}, input[0])
}

func TestShouldUseCharacterCountThresholdWhenInstructionsAreMultiByte(t *testing.T) {
	under := strings.Repeat("中", 1999)
	at := strings.Repeat("中", 2000)
	input := []any{map[string]any{"role": "user", "content": "hi"}}
	assert.Equal(t, under, buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload(under, input)), nativeResponses)["instructions"])
	assert.Equal(t, TworkInstructionsStub, buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload(at, input)), nativeResponses)["instructions"])
}

func TestShouldSkipWhenInputIsNotArrayOrInstructionsAreEmpty(t *testing.T) {
	long := strings.Repeat("S", 5000)
	body := buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload(long, "plain text input")), nativeResponses)
	assert.Equal(t, long, body["instructions"])
	assert.Equal(t, "plain text input", body["input"])
	body = buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload("", []any{map[string]any{"role": "user", "content": "hi"}})), nativeResponses)
	assert.Equal(t, "", body["instructions"])
	assert.Len(t, body["input"].([]any), 1)
}

func TestShouldNotRewriteCompactOrConvertedRoutesEvenWhenChannelOptsIn(t *testing.T) {
	long := strings.Repeat("S", 5000)
	input := []any{map[string]any{"role": "user", "content": "hi"}}
	compact := nativeResponses
	compact.path = "/v1/responses/compact"
	body := buildWith(t, tworkResponsesContext(t, compact.path, responsesPayload(long, input)), compact)
	assert.Equal(t, long, body["instructions"])
	converted := nativeResponses
	converted.apiType = constant.APITypeAdvancedCustom
	body = buildWith(t, tworkResponsesContext(t, "/v1/responses", responsesPayload(long, input)), converted)
	assert.Equal(t, long, body["instructions"])
	assert.Len(t, body["input"].([]any), 1)
}

func TestShouldRebuildFromOriginalWhenRetryMovesToChannelWithoutFlag(t *testing.T) {
	long := strings.Repeat("S", 5000)
	c := tworkResponsesContext(t, "/v1/responses", responsesPayload(long, []any{map[string]any{"role": "user", "content": "hi"}}))
	first := buildWith(t, c, nativeResponses)
	assert.Equal(t, TworkInstructionsStub, first["instructions"])
	off := nativeResponses
	off.flag = false
	second := buildWith(t, c, off)
	assert.Equal(t, long, second["instructions"])
	assert.Len(t, second["input"].([]any), 1)
}
