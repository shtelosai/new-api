# 外部工具直接调用时的 OMP 选路兜底

## 背景

Twork 给每个用户一个令牌。桌面端调模型时带一组 `X-Twork-*` 头（OMP 模型级选路），网关据此把请求分到 OMP 渠道。用户把同一把令牌拿到 Claude Code、OpenAI SDK、Cursor 等外部工具里用时，这些头都不会带，只挂在 OMP 渠道上的模型（GPT-6、Kimi K3.1、Gemini 4 等）在旧版选路里找不到渠道，返回 503。

## 规则（`middleware/twork_route.go` 的 `externalTworkOMPRoute`）

同时满足才生效，否则一律按原流程：

- 请求里没有任何 `X-Twork-*` 头；
- 路径是 `/v1/messages`、`/v1/chat/completions`、`/v1/responses` 之一，按路径推出协议（`anthropic-messages` / `chat-completions` / `responses`）；
- 令牌 id > 0，分组非空且不是 `auto`；没有令牌固定渠道后缀、不是图片或数字员工路由；
- 旧版选路（`GetRandomSatisfiedChannelExcluding`，空策略）找不到渠道，且会话绑定未命中当前令牌仍可用的旧版渠道。上次成功留下的 OMP 绑定必须重新校验当前模型、协议和授权，不能因此跳过 OMP 选路。
- `GetTworkRoutedChannel` 确认令牌在这个协议下有已授权（`token_model_channels`）、启用、未禁用的 OMP 渠道。

生效后构造与桌面端相同的策略：`ModelRoute=true`、`WireAPI` 为推出的协议、`OMPVersion` 为网关内置快照版本（`dto.TworkOMPSnapshotVersion()`）。之后的重建、重试、Responses 换渠道、计费都从上下文取策略，与桌面端一致。

## 外部请求的差异

- 不带思考档位头，`applyOMPThinking` 不动客户端自己的思考参数（Responses 的 `reasoning.effort` 仍按快照映射）。
- 流式 Chat 在渠道支持时补 `stream_options.include_usage=true`，与旧版路径的 `FORCE_STREAM_OPTION` 一致，避免只能估算计费。
- 依赖渠道专属服务端状态的请求（`previous_response_id`、`conversation`、`item_reference`、加密 `compaction`）返回 400 `invalid_request`（`ErrTworkStatefulHistory`），不重试；模型级选路只接受完整公开历史。
- 没有 Twork 回合头，用量按普通请求记账，不享受缓存续期免读。

## 同一把密钥并发调用

- 多个会话可以共用密钥，同一会话可以复用 `prompt_cache_key`。无需额外请求头。每次调用独立鉴权，余额和用量按令牌共享。
- 三种对话协议都按已选渠道倍率预扣。换到更贵的渠道时先补差额，结算时按实际渠道、用量和缓存计算。客户端的输出上限保持原值。
- 实时计费的钱包请求在一个短事务内预扣令牌和钱包，事务结束后才请求上游。仍有批量增量的旧队列沿用原计费路径。可用额度暂时为零时返回额度不足，保留密钥启用状态，结算退回差额后可直接继续。

## 保持原有选路的请求

- 带任何 `X-Twork-*` 头的请求（桌面端 OMP / Pi、旧版客户端）。
- 旧版能选到渠道的请求，包括 Claude、DeepSeek Flash 等同时挂了旧版渠道的模型。
- 跨协议不补偿：Claude 渠道不会被 Chat Completions 请求拿到。

回归测试见 `middleware/twork_external_route_test.go`、`controller/relay_external_concurrency_test.go`、`controller/stream_error_after_heartbeat_test.go`、`model/chat_quota_test.go` 和 `relay/common/twork_model_request_test.go`。
