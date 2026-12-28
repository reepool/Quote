# 财务核对读取与 PIT 优化验证记录

- 基线 `06fc2f92`；阶段一独立提交 `f64df83b`，独立静态审查通过，最终独立回归 82 项通过（6 条警告，0 失败）。
- 阶段一私有固定样本 8 证券 × 6 报告期，6 次交错 dry-run：141 个完整 readiness 答案一致，26 个候选、7 个 accepted gap、8 个 stale-gap 清理匹配均一致。连接 275→38，SQL 1668→435，返回行 18498→748，JSON 解码字节 31177916→831191；样本耗时不能外推全市场。历史映射边界复测保留基线判定，常规样本读取计数不变。
- 阶段二保留无事实 pair 删除、失败和事务语义；批次共享输入；持久待刷记录可在取消和进程退出后恢复。最终专项覆盖写入/发布锁竞争、外部库提交与 panel 发布的交错、超过 25 条的恢复、部分失败、旧版可选库回退、dry-run 和逐列等价。最终独立代码复审无阻塞项。
- 合并回归按唯一用例计 242 passed、4 failed、0 skipped。4 项失败均在干净基线复现：财务摘要缺 `financial_summaries` 表、调度报告缺 `官方结构化源降级` 文案、两项 fallback 字段计数 `5 != 4`。未把该回归记为全部通过。严格 OpenSpec 校验及 `git diff --check` 通过。
- 25 pair 的 QuoteBak 私库对照输出逐列相同。恢复环节逐项 22.156 秒，批量 19.251 秒（不含登记待刷记录）；早期含登记结果在 QuoteBak 上较慢。两者均是 NFS 证据，不是生产类 ext4 的端到端收益。`QUOTE_ENABLE_DISCLOSURE_PIT_BATCH` 默认关闭；已有 intent 仍逐项恢复。未跑 ext4 放行基准，不启用生产批处理。
- 工作在隔离开发分支：未更改生产数据库、既有业务表结构、调度配置或超时，未重启或全市场重跑。全量耗时未测。证据保留于 ComputeR `/home/python/Quote/data/QuoteBak/financial-reconciliation-phase1-06fc2f92/` 与 `/home/python/Quote/data/QuoteBak/financial-reconciliation-pit-cycle2/`。
