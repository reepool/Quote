## Why

`financial_disclosure_reconciliation_sync` 在 2026-12-20 09:30 启动后，于 18,000 秒上限处被取消。12:05 心跳已扫描 61,264 个证券×报告期组合并形成 1,349 个候选，14:25 仍停在已应用 1,000 个候选。已记录的 1,199 个候选中，1,197 个是上市前报告期，2 个是已接受的延迟或暂停披露，均记为 `accepted_disclosure_gap`，不是上千份财报漏采。

取消收尾已由 `594f522c` 修复。2026-12-21 的只读剖析进一步证明，剩余耗时来自本地重复连接、证券级资料重复读取、官方合并宽读，以及状态写入后的逐项 PIT 刷新。继续拉长超时只会掩盖问题。

## What Changes

- 在单次核对运行、单个 worker 和实际数据库路径内复用只读连接，消除逐目标重新连接和重复 PRAGMA。
- 对不随报告期变化的公司与行业资料使用带版本失效的运行期快照，保留运行期间外部更新的可见性。
- 官方事实合并只查询目标证券、报告期和缺失的 canonical facts，同时保留来源识别、版本、lineage 与冲突选择所需字段。
- 保留扫描、应用前、应用后及 fresh recheck 的业务重读；不缓存最终 readiness 答案。
- 第二阶段单独优化 PIT：无财务事实的 pair 不单独触发日历和估值加载，但保留原删除与清理；同一刷新范围只加载一次日历和同一证券的估值序列；小批刷新必须有持久 dirty 标记和取消、崩溃恢复。
- 同一任务末尾的 stale local-gap 清理复用上述只读优化，不改变清理条件和清理结果。
- 不新增大型覆盖索引，不改变股票池、报告期、判定口径、生命周期分类、超时、调度或写入 owner。

## Capabilities

### New Capabilities

- `financial-reconciliation-read-efficiency`: 周度财务核对的连接复用、证券级输入复用、官方事实窄查，以及不牺牲 fresh-read 的读取成本边界。

### Modified Capabilities

- `financial-pit-panel`: 披露状态更新触发的增量 PIT 刷新改为可合并、可恢复，同时保持现有 panel 语义和单写入 owner。

## Impact

- 受影响代码：`research/financial_disclosure_incremental_sync.py`、`research/financial_statement_maintenance_repair.py`、`research/storage.py` 的只读查询路径，以及 `research/financial_pit_panel.py` 的单 pair 刷新路径。
- 不改变 `financial_disclosure_event_state`、财务事实和 panel 的表结构，也不改变披露状态、分类、原因和缺失字段的既有语义。PIT dirty 记录不得写入这些业务字段。
- 不改 scheduler job、超时和报告字段。
- 与已完成的 `accelerate-financial-readiness-queries` 互补：该 change 已收窄本地 core facts；本 change 处理其未覆盖的官方合并宽读、连接抖动和 PIT 刷新。
- 已移除活动变更 `cut-financial-disclosure-read-amplification`。它要求同一次运行内事实只读一次并共享最终判定，会削弱 fresh-read；不要恢复该 change，也不要合并它的 spec。
- 生产不变量：扫描期零写、判定结果、来源标注、accepted gap、取消收尾和 PIT 可见性保持不变。运行中的常驻进程需重启后才加载新代码，本 change 不授权重启或全量重跑。
