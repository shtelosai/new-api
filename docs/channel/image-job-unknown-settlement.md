# 异步生图「结果未知」任务的结算

状态：**负责人 2026-12-04 选定方案 B，已实现，未部署**。

## 为什么需要

- 任务进入 `unknown` 后预扣一直占着。适配服务任务超时是 24 小时（`task_timeout_seconds=86400`）；超过超时的 `unknown`，以及没有上游任务号的 `unknown`，适配服务不会再推进，用户不可能再拿到图。
- 2026-12-04 故障时有 67 个任务停在 `unknown`，预扣 ¥22.40。

没交付就不能扣费，用户这一侧只有退款一个合理结果；上游万一已经收费，这部分成本由公司承担。退款不会送出图片，用户无法靠制造未知任务白嫖。

## 规则

| 条件 | 处理 |
|---|---|
| 创建满 24 小时仍未结束（任何状态） | 进入人工核查列表，可人工退款 |
| 创建满 72 小时、网关状态 `unknown`，且适配服务当场回应仍是 `unknown` 或 `image_task_not_found` | 自动退款，错误码 `image_unknown_expired` |
| 适配服务连不上、回其他错误（含路由配错的 404） | 不自动退 |
| 满 24 小时仍是 `running` / `downloading` / `settling` | 只进列表，不自动退；通常是网关或存储故障 |
| 迟到的成功结果 | 照常交付扣费 |

自动退款与结算走同一事务（锁顺序 token → job → 钱包），人工退款、重复点击和 worker 并发时每个任务只结算一次。**不提供强制扣费。**

## 人工入口（仅超级管理员）

用超级管理员的系统访问令牌调用，请求头带 `Authorization` 和 `New-Api-User`。

- `GET /api/image-job/stuck?p=1&page_size=100`：超时未结束任务（从早到晚），附总数 `total` 和预扣合计 `reserved_quota`（500000 = 1 元）。不返回提示词和图片。
- `POST /api/image-job/<任务号>/refund`，正文 `{"reason":"…"}`（1–200 字）：退款并写一条管理日志（操作人、任务号、用户、金额、原因）。错误码 `image_manual_refund`。

## 自动退款开关

`TWORK_IMAGE_TASKS_AUTO_REFUND_ENABLED`，默认开启；设为 `false` 后只剩人工退款。改环境变量要重建网关容器（按单写切换流程）。

## Database / DDL

无。

## Production Impact

只需发布网关。**上线后会对库里已经满 72 小时的存量 `unknown` 任务立即退款**，发布前先只读统计并给负责人确认：

```sql
SELECT status,
       COUNT(*) AS tasks,
       SUM(reserved_quota) / 500000 AS reserved_yuan,
       SUM(created_at <= UNIX_TIMESTAMP() - 259200) AS over_72h,
       SUM(IF(created_at <= UNIX_TIMESTAMP() - 259200, reserved_quota, 0)) / 500000 AS over_72h_yuan
FROM image_jobs
WHERE status IN ('queued', 'submitting', 'running', 'downloading', 'settling', 'unknown')
  AND created_at <= UNIX_TIMESTAMP() - 86400
GROUP BY status;
```

想先看列表再放开自动退款，就带 `TWORK_IMAGE_TASKS_AUTO_REFUND_ENABLED=false` 发布，确认后再重建一次容器。tbackend 的额度同步按 `charged_quota` 与未结算 `reserved_quota` 计算，退款后自然一致，发布后抽一个账号复核。

## Release Notes

长时间没有结果的生图任务会按失败处理并退回预扣积分。

## Test Plan

- `service`：不满时限、适配服务不可用、路由 404、网关尚未记为 unknown、开关关闭时不退；超时 unknown 与查无任务时退一次；迟到成功照常扣费。
- `model`：人工退款边界与金额；人工退款、重复点击与结算并发只结算一次（SQLite；`NEWAPI_TEST_IMAGE_MYSQL_DSN` 下验证 MySQL）。
- `router`：普通管理员被拒；列表、退款、审计日志。

## Manual Acceptance Prompt

「在测试库造一个结果未知的生图任务，把创建时间改到 2 天前，确认超级管理员列表能看到、退款后积分回到原值、管理日志有记录，再点一次提示已经结束且积分不变。」只在测试库做。

## 遗留

适配服务一侧的参考图清理已在 `b1d66882e` 处理（超过任务超时的 `unknown` 清掉提示词和参考图），随适配服务发布生效。
