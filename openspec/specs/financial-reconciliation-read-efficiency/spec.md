# financial-reconciliation-read-efficiency Specification

## Purpose
TBD - created by archiving change cut-financial-reconciliation-read-amplification. Update Purpose after archive.
## Requirements
### Requirement: Reconciliation read connections stay scoped to one worker and database

周度财务核对在同一 worker 处理连续只读目标时 SHALL 复用与实际数据库路径匹配的只读连接，SHALL NOT 为同一路径上的每个证券×报告期目标新建连接并重复连接级 PRAGMA。连接 MUST 支持嵌套作用域，离开作用域时 MUST 关闭，且 MUST NOT 成为跨任务或跨线程共享连接。

#### Scenario: Consecutive targets use the same financial database

- **WHEN** 一个 worker 连续评估同一 financials 数据库上的多个核对目标
- **THEN** 这些目标 SHALL 复用该作用域内的一条只读连接
- **AND** 系统 SHALL NOT 在每个目标开始时重复执行相同的连接级 PRAGMA

#### Scenario: A nested read scope exits

- **WHEN** 内层只读作用域结束
- **THEN** 内层 MUST NOT 关闭外层仍在使用的连接
- **AND** 最外层作用域结束时连接 SHALL 关闭

#### Scenario: The database path differs

- **WHEN** 后续读取的实际数据库路径与当前复用连接不一致
- **THEN** 系统 SHALL 停止复用该连接并按现有短连接语义读取正确数据库
- **AND** 系统 MUST NOT 返回前一数据库中的行

### Requirement: Instrument metadata reuse must not freeze readiness

同一核对运行内，不随报告期变化的公司资料和行业分类 SHALL 在有明确版本边界的作用域内复用。系统 MUST NOT 缓存最终 readiness 判定、缺失字段集合或来源标注来替代后续事实读取。

#### Scenario: The same instrument has multiple report periods

- **WHEN** 连续评估同一证券的多个报告期且公司资料与行业分类版本未变化
- **THEN** 系统 SHALL 复用该证券的资料快照
- **AND** 每个报告期的财务事实 SHALL 仍按该报告期单独读取

#### Scenario: Instrument metadata changes during the run

- **WHEN** 公司资料或行业分类的版本边界显示输入已变化
- **THEN** 后续目标 SHALL 重新读取新版本
- **AND** MUST NOT 继续使用旧快照

#### Scenario: No reliable metadata version exists

- **WHEN** 当前数据没有可验证的版本或更新边界
- **THEN** 系统 SHALL 回退为现有逐次读取
- **AND** MUST NOT 使用进程级永久缓存

#### Scenario: A later readiness follows a new fact commit

- **WHEN** 另一连接已提交同一目标的新财务事实或披露事件
- **THEN** 后续 readiness SHALL 读到该已提交数据并重新判定
- **AND** 系统 MUST NOT 返回缓存的旧 readiness 答案

### Requirement: Official readiness merge reads only missing canonical facts

当 readiness 需要用官方数据补齐缺失事实时，系统 SHALL 只查询目标证券、目标报告期和本轮缺失的 canonical facts。查询 MUST 保留现有来源识别、parser、版本、raw lineage、排序和冲突选择所需字段，并保持 hot 与 history 的现有选择语义。

#### Scenario: Only five canonical facts are missing

- **WHEN** 一个目标仅缺少五个所需 canonical facts，而该证券该报告期存在更多数值事实
- **THEN** 官方合并查询 SHALL 仅返回这五个 canonical facts 的候选行
- **AND** 合并结果 SHALL 与使用现有全量事实集合判定时的完整 readiness 答案一致

#### Scenario: Source identity depends on raw metadata

- **WHEN** 一个官方事实不能仅凭单一 source 列识别，还依赖 parser 或 raw 元数据
- **THEN** 窄查询 SHALL 提供这些识别字段
- **AND** 系统 MUST NOT 因窄查询漏列而改变官方、备源或拒绝来源的分类

#### Scenario: No official fact is required

- **WHEN** 本地 readiness 已包含全部所需事实
- **THEN** 系统 SHALL NOT 为该目标执行官方事实合并查询

#### Scenario: Existing wide readers remain unchanged

- **WHEN** PIT、导出、审计或其他现有调用方使用原宽查询
- **THEN** 这些调用方 SHALL 继续获得变更前的字段、排序和历史合并结果

### Requirement: Read optimization preserves reconciliation coverage and cancellation

读取优化 MUST NOT 缩小核对股票池、报告期窗口、候选集合或 accepted-gap 覆盖，MUST NOT 删除 fresh recheck，也 MUST NOT 改变既有逐候选取消让出和终态收尾语义。

#### Scenario: A pre-listing period remains in scope

- **WHEN** 一个上市前报告期按现有规则需要核对
- **THEN** 优化后的任务 SHALL 继续评估并记录该目标
- **AND** MUST NOT 因性能优化直接跳过该报告期

#### Scenario: Fresh recheck is still required

- **WHEN** 应用阶段对未 ready 目标执行 fresh recheck
- **THEN** 系统 SHALL 使用独立的新读取视图重新判定
- **AND** 新读取视图 SHALL 看见此前已提交的事实

#### Scenario: Lifecycle classification remains equivalent

- **WHEN** 同一证券和报告期在读取优化前后分别评估
- **THEN** 生命周期分类、accepted-gap 原因和缺失字段集合 SHALL 保持不变
- **AND** 系统 MUST NOT 因减少读取而改变上市前、上市后或已接受披露缺口的分类

#### Scenario: Stale local-gap cleanup uses the same optimized reads

- **WHEN** 同一任务在候选应用后评估 stale local-gap 状态
- **THEN** 这些 readiness 读取 SHALL 使用同一套连接复用、证券级资料复用和官方窄查询
- **AND** 被清理的状态集合 SHALL 与优化前一致
- **AND** 系统 MUST NOT 为了减少读取而扩大或缩小清理范围

#### Scenario: Cancellation occurs during optimized reads

- **WHEN** 调度器在只读扫描或复核期间请求取消
- **THEN** 系统 SHALL 保持现有候选级让出和取消收尾行为
- **AND** 连接复用 MUST NOT 延长取消后的阻塞时间
