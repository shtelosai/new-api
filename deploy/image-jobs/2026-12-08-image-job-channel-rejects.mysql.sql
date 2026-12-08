-- 仅提供上线 DDL；部署写入新字段的网关代码之前执行。image_jobs 在主库。
-- 记录各渠道明确未受理并打回排队时的上游拒单原话 JSON 数组。历史行不回填，回滚代码无需删列。
ALTER TABLE image_jobs ADD COLUMN channel_rejects TEXT NULL, ALGORITHM=INSTANT;
