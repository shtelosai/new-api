package constant

type ContextKey string

const (
	ContextKeyTokenCountMeta  ContextKey = "token_count_meta"
	ContextKeyPromptTokens    ContextKey = "prompt_tokens"
	ContextKeyEstimatedTokens ContextKey = "estimated_tokens"

	ContextKeyOriginalModel    ContextKey = "original_model"
	ContextKeyRequestStartTime ContextKey = "request_start_time"
	ContextKeyConversationHash ContextKey = "conversation_hash"

	/* token related keys */
	ContextKeyTokenUnlimited         ContextKey = "token_unlimited_quota"
	ContextKeyTokenKey               ContextKey = "token_key"
	ContextKeyTokenId                ContextKey = "token_id"
	ContextKeyTokenGroup             ContextKey = "token_group"
	ContextKeyTokenSpecificChannelId ContextKey = "specific_channel_id"
	ContextKeyTokenModelLimitEnabled ContextKey = "token_model_limit_enabled"
	ContextKeyTokenModelLimit        ContextKey = "token_model_limit"
	ContextKeyTokenCrossGroupRetry   ContextKey = "token_cross_group_retry"

	/* channel related keys */
	ContextKeyChannelId                ContextKey = "channel_id"
	ContextKeyChannelName              ContextKey = "channel_name"
	ContextKeyChannelCreateTime        ContextKey = "channel_create_time"
	ContextKeyChannelBaseUrl           ContextKey = "base_url"
	ContextKeyChannelType              ContextKey = "channel_type"
	ContextKeyChannelSetting           ContextKey = "channel_setting"
	ContextKeyChannelOtherSetting      ContextKey = "channel_other_setting"
	ContextKeyChannelParamOverride     ContextKey = "param_override"
	ContextKeyChannelHeaderOverride    ContextKey = "header_override"
	ContextKeyChannelOrganization      ContextKey = "channel_organization"
	ContextKeyChannelAutoBan           ContextKey = "auto_ban"
	ContextKeyChannelModelMapping      ContextKey = "model_mapping"
	ContextKeyChannelStatusCodeMapping ContextKey = "status_code_mapping"
	ContextKeyChannelIsMultiKey        ContextKey = "channel_is_multi_key"
	ContextKeyChannelMultiKeyIndex     ContextKey = "channel_multi_key_index"
	ContextKeyChannelKey               ContextKey = "channel_key"
	ContextKeyChannelRatio             ContextKey = "channel_ratio"

	ContextKeyAutoGroup           ContextKey = "auto_group"
	ContextKeyAutoGroupIndex      ContextKey = "auto_group_index"
	ContextKeyAutoGroupRetryIndex ContextKey = "auto_group_retry_index"

	/* user related keys */
	ContextKeyUserId      ContextKey = "id"
	ContextKeyUserSetting ContextKey = "user_setting"
	ContextKeyUserQuota   ContextKey = "user_quota"
	ContextKeyUserStatus  ContextKey = "user_status"
	ContextKeyUserEmail   ContextKey = "user_email"
	ContextKeyUserGroup   ContextKey = "user_group"
	ContextKeyUsingGroup  ContextKey = "group"
	ContextKeyUserName    ContextKey = "username"

	ContextKeyLocalCountTokens ContextKey = "local_count_tokens"

	ContextKeySystemPromptOverride ContextKey = "system_prompt_override"

	// ContextKeyFileSourcesToCleanup stores file sources that need cleanup when request ends
	ContextKeyFileSourcesToCleanup ContextKey = "file_sources_to_cleanup"

	// ContextKeyAdminRejectReason stores an admin-only reject/block reason extracted from upstream responses.
	// It is not returned to end users, but can be persisted into consume/error logs for debugging.
	ContextKeyAdminRejectReason ContextKey = "admin_reject_reason"

	// ContextKeyLanguage stores the user's language preference for i18n
	ContextKeyLanguage ContextKey = "language"
	ContextKeyIsStream ContextKey = "is_stream"

	// Claude 流式响应提交前允许只发送 keepalive；只有真正业务事件写出后才视为已提交。
	ContextKeyClaudeStreamGateActive ContextKey = "claude_stream_gate_active"
	ContextKeyClaudeStreamCommitted  ContextKey = "claude_stream_committed"
	ContextKeyClaudeRelaySucceeded   ContextKey = "claude_relay_succeeded"

	// OpenAI Chat 流同样缓冲首段：首段就是上游错误时还没写给客户端，可以换渠道。
	ContextKeyOpenAIStreamGateActive ContextKey = "openai_stream_gate_active"
	ContextKeyOpenAIStreamCommitted  ContextKey = "openai_stream_committed"
	// 已经写出正文后上游才报错或断流：为 true 表示本次回复未完成，不视为成功（故障计数、是否冷却或避让由写错误帧前的回调按规则处理）。
	ContextKeyUpstreamFailedAfterCommit ContextKey = "upstream_failed_after_commit"
	// 写出正文后断流在发错误帧前触发的回调 func(*types.NewAPIError)，确保客户端收到错误前已完成计数，并已定好下一轮留在原渠道还是避让。
	ContextKeyOnUpstreamFailedAfterCommit ContextKey = "on_upstream_failed_after_commit"
	// 非流式回复已确认完整（带结束标志），开始写给下游时客户端仍在；下游读完即断开不应丢失渠道恢复确认。
	ContextKeyNonStreamResponseComplete ContextKey = "non_stream_response_complete"
	// 选路时所有候选都在冷却，本次已经放行过一个最早到期的渠道试一次。
	ContextKeyCoolingFallbackUsed ContextKey = "cooling_fallback_used"

	// ContextKeyAuditLogged marks that the current request has already recorded
	// a manage/operation audit log inside the handler. When set, the admin-audit
	// fallback in authHelper (finishAdminAudit) skips its record to avoid
	// duplicate entries.
	ContextKeyAuditLogged ContextKey = "audit_logged"
)

// 显式渠道请求通过鉴权后固定选路，不允许跨渠道重试。
const ContextKeyTworkExplicitChannelRoute ContextKey = "twork_explicit_channel_route"
const ContextKeyTworkRoutePolicy ContextKey = "twork_route_policy"
const ContextKeyTworkRouteModel ContextKey = "twork_route_model"
const ContextKeyTworkPiCompatibilityVersion ContextKey = "twork_pi_compatibility_version"
const ContextKeyTworkOMPVersion ContextKey = "twork_omp_version"
const ContextKeyTworkRelaySucceeded ContextKey = "twork_relay_succeeded"
const ContextKeyTworkResponsesStreamCommitted ContextKey = "twork_responses_stream_committed"

// 专用图片路由只由鉴权中间件设置。
const ContextKeyTworkImageRoute ContextKey = "twork_image_route"
