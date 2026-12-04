package relay

import (
	"fmt"
	"time"

	"github.com/QuantumNous/new-api/logger"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"

	"github.com/gin-gonic/gin"
)

// logUnrecordedResponsesFailure 给客户端已断开、又没有结算用量的流式 Responses 尝试补一行网关程序日志：
// 这类请求控制器不写错误日志，没有可见正文时也没有消费日志。
// 不写进 logs 表（监控按条数把消费记录算成功、错误记录算失败），只记元数据，不记请求与回复内容。
func logUnrecordedResponsesFailure(c *gin.Context, info *relaycommon.RelayInfo, attemptStart time.Time, gotHeaders bool, upstreamEvents int) {
	if !info.IsStream || info.RelayMode != relayconstant.RelayModeResponses || c.Request.Context().Err() == nil {
		return
	}
	stage := "awaiting_headers"
	if gotHeaders {
		stage = "after_headers"
	}
	// 没进到读流阶段就失败时没有流状态，此时能确定的只有客户端已断开。
	reason := relaycommon.StreamEndReasonClientGone
	if info.StreamStatus != nil {
		reason = info.StreamStatus.EndReason
	}
	lastProgress := info.ResponsesLastProgressAt
	if lastProgress.IsZero() {
		lastProgress = attemptStart
	}
	logger.LogWarn(c, fmt.Sprintf("responses_stream_diagnostic: channel_id=%d model=%q stage=%s reason=%s elapsed_s=%.1f upstream_events=%d silent_s=%.1f",
		info.ChannelId, info.OriginModelName, stage, reason,
		time.Since(attemptStart).Seconds(), upstreamEvents, time.Since(lastProgress).Seconds()))
}
