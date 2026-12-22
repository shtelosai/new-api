package service

import (
	"context"
	"math"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"

	"github.com/gin-gonic/gin"
)

const (
	previousUsageLookbackSeconds = 300
	previousUsageQueryLimit      = 20
	previousUsageQueryTimeout    = time.Second
)

type localUsageReference struct {
	RequestId             string
	PromptTokens          int
	CacheTokens           int
	EstimatedPromptTokens int
	UnreferencedQuota     int
}

type previousConsumeLogOther struct {
	TworkAux            string `json:"twork_aux"`
	UsageSemantic       string `json:"usage_semantic"`
	CacheTokens         int    `json:"cache_tokens"`
	CacheWriteTokens    *int   `json:"cache_write_tokens"`
	CacheCreationTokens int    `json:"cache_creation_tokens"`
	AdminInfo           struct {
		PromptTokensEstimated bool `json:"prompt_tokens_estimated"`
		EstimatedPromptTokens int  `json:"estimated_prompt_tokens"`
	} `json:"admin_info"`
}

func hasUsageCacheTokens(usage *dto.Usage) bool {
	if usage == nil {
		return false
	}
	if usage.PromptTokensDetails.CachedTokens > 0 ||
		usage.PromptCacheHitTokens > 0 ||
		usage.PromptTokensDetails.CacheCreationTokensTotal() > 0 ||
		usage.PromptTokensDetails.CacheWriteTokensDetails.HasTokens() ||
		usage.ClaudeCacheCreation5mTokens > 0 ||
		usage.ClaudeCacheCreation1hTokens > 0 {
		return true
	}
	if usage.InputTokensDetails != nil {
		if usage.InputTokensDetails.CachedTokens > 0 ||
			usage.InputTokensDetails.CacheCreationTokensTotal() > 0 ||
			usage.InputTokensDetails.CacheWriteTokensDetails.HasTokens() {
			return true
		}
	}
	return false
}

// safeAddTokenInt 对非负 token 计数做防溢出加法，上限限定在 int32 范围内，
// 与数据库日志列宽及计费安全约束保持一致。
func safeAddTokenInt(values ...int) (int, bool) {
	var sum int64
	for _, v := range values {
		if v < 0 {
			return 0, false
		}
		if int64(v) > math.MaxInt32-sum {
			return 0, false
		}
		sum += int64(v)
	}
	return int(sum), true
}

// inferEstimatedUsageFromPrevious 在输入为本地估算且无缓存信息时，尝试从同一会话最近一条
// 真实用量记录推算总输入与缓存命中，并返回修改后的用量副本与参考元信息。
func inferEstimatedUsageFromPrevious(ctx *gin.Context, relayInfo *relaycommon.RelayInfo, billingUsage *dto.Usage) (*dto.Usage, *localUsageReference) {
	if relayInfo == nil || billingUsage == nil {
		return nil, nil
	}
	// OpenRouter 的 Claude 用量口径与直连不同，原结算逻辑会再扣除一次缓存，直接不推算。
	if relayInfo.ChannelMeta != nil && relayInfo.ChannelType == constant.ChannelTypeOpenRouter {
		return nil, nil
	}
	if common.GetContextKeyBool(ctx, constant.ContextKeyChannelIsMultiKey) {
		return nil, nil
	}
	twork := common.GetTworkUsage(ctx)
	if twork.Session == "" {
		return nil, nil
	}
	est := relayInfo.GetEstimatePromptTokens()
	if est <= 0 {
		return nil, nil
	}

	maxCreatedAt := relayInfo.StartTime.Unix()
	if relayInfo.StartTime.IsZero() {
		maxCreatedAt = time.Now().Unix()
	}
	minCreatedAt := maxCreatedAt - previousUsageLookbackSeconds

	// 客户端可能已断开导致请求 ctx 取消，查询日志需脱离取消并施加独立超时。
	baseCtx := context.Background()
	if ctx != nil && ctx.Request != nil {
		baseCtx = context.WithoutCancel(ctx.Request.Context())
	}
	queryCtx, cancel := context.WithTimeout(baseCtx, previousUsageQueryTimeout)
	defer cancel()

	rows, err := model.FindRecentSessionConsumeLogs(queryCtx, relayInfo.TokenId, relayInfo.ChannelId, relayInfo.OriginModelName, twork.Session, minCreatedAt, maxCreatedAt, previousUsageQueryLimit)
	if err != nil {
		logger.LogWarn(ctx, "查询上一条真实用量失败，保持原本地估算计费: "+err.Error())
		return nil, nil
	}

	// 从新到旧找到第一条输入为真实用量的记录（非 prompt_tokens_estimated 且 aux 与本次一致）；
	// 只看这一条，若其不满足推算条件则立即放弃，不再继续往前找。
	var prevRow *model.RecentSessionConsumeLog
	var prevOther previousConsumeLogOther
	for i := range rows {
		var parsed previousConsumeLogOther
		if err := common.UnmarshalJsonStr(rows[i].Other, &parsed); err != nil {
			continue
		}
		if parsed.AdminInfo.PromptTokensEstimated || parsed.TworkAux != twork.Aux {
			continue
		}
		prevRow = &rows[i]
		prevOther = parsed
		break
	}
	if prevRow == nil {
		return nil, nil
	}

	prevEst := prevOther.AdminInfo.EstimatedPromptTokens
	if prevEst <= 0 || est < prevEst {
		return nil, nil
	}

	prevCached := prevOther.CacheTokens
	var prevTotal int
	if prevOther.UsageSemantic == "anthropic" {
		cacheWrite := prevOther.CacheCreationTokens
		if prevOther.CacheWriteTokens != nil {
			cacheWrite = *prevOther.CacheWriteTokens
		}
		var ok bool
		prevTotal, ok = safeAddTokenInt(prevRow.PromptTokens, prevCached, cacheWrite)
		if !ok {
			return nil, nil
		}
	} else {
		if prevRow.PromptTokens <= 0 {
			return nil, nil
		}
		prevTotal = prevRow.PromptTokens
	}
	if prevCached <= 0 || prevCached > prevTotal {
		return nil, nil
	}

	delta := est - prevEst
	total, ok := safeAddTokenInt(prevTotal, delta)
	if !ok {
		return nil, nil
	}

	// 构造 billingUsage 的独立副本，绝不原地修改调用方传入的 usage。
	clone := *billingUsage
	clone.BillingUsage = nil
	clone.PromptTokensDetails = billingUsage.PromptTokensDetails.Clone()
	clone.InputTokensDetails = nil

	if usageSemanticFromUsage(relayInfo, billingUsage) == "anthropic" {
		clone.UsageSemantic = "anthropic"
		clone.PromptTokens = total - prevCached
		clone.PromptTokensDetails.CachedTokens = prevCached
		clone.InputTokens = total
	} else {
		clone.PromptTokens = total
		clone.PromptTokensDetails.CachedTokens = prevCached
		if clone.InputTokens > 0 {
			clone.InputTokens = total
		}
	}

	totalTokens, ok := safeAddTokenInt(clone.PromptTokens, clone.CompletionTokens)
	if !ok {
		return nil, nil
	}
	clone.TotalTokens = totalTokens

	ref := &localUsageReference{
		RequestId:             prevRow.RequestId,
		PromptTokens:          prevTotal,
		CacheTokens:           prevCached,
		EstimatedPromptTokens: prevEst,
	}
	return &clone, ref
}

func applyLocalUsageReferenceToLog(other map[string]interface{}, ref *localUsageReference) {
	if other == nil || ref == nil {
		return
	}
	adminInfo, ok := other["admin_info"].(map[string]interface{})
	if !ok || adminInfo == nil {
		adminInfo = make(map[string]interface{})
		other["admin_info"] = adminInfo
	}
	adminInfo["usage_billing_path"] = usageBillingPathLocalPreviousUsage
	adminInfo["local_usage_reference"] = map[string]interface{}{
		"request_id":              ref.RequestId,
		"prompt_tokens":           ref.PromptTokens,
		"cache_tokens":            ref.CacheTokens,
		"estimated_prompt_tokens": ref.EstimatedPromptTokens,
		"unreferenced_quota":      ref.UnreferencedQuota,
	}
}
