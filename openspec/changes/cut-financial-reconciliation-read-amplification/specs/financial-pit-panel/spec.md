## ADDED Requirements

### Requirement: Incremental PIT refresh avoids work for absent facts

披露状态更新触发的单 pair PIT 刷新 SHALL 先判断该 `(instrument_id, report_period)` 是否存在 financial facts。不存在时，系统 MUST 直接执行变更前定义的 panel DELETE、commit 和异常处理，SHALL NOT 先加载交易日历、估值序列或其他派生输入。

#### Scenario: A pre-listing pair has no financial facts

- **WHEN** 一个披露状态 pair 在 financial facts 中没有对应行
- **THEN** PIT 刷新 SHALL 删除该 pair 的现有 panel 行并提交
- **AND** 该 pair MUST NOT 单独触发交易日历或估值历史读取
- **AND** 同一批次中其他有事实 pair 所需的一次共享日历或估值读取 SHALL 允许保留

#### Scenario: Financial facts exist

- **WHEN** 一个 pair 存在 financial facts
- **THEN** 系统 SHALL 继续按现有规则加载派生 PIT 所需输入并重建该 panel 行

#### Scenario: Delete fails for an absent-fact pair

- **WHEN** 无事实 pair 的 panel DELETE 或 commit 失败
- **THEN** 系统 SHALL 保留变更前的失败可见性和恢复语义
- **AND** MUST NOT 因跳过输入加载而把失败报告为成功

### Requirement: Sibling PIT inputs are loaded once per instrument scope

同一证券的 PIT 刷新需要历史报告期和指标快照时，系统 SHALL 在同一 owner 内批量加载这些 sibling 输入。批量结果 MUST 与逐期查询的行集、缺行处理和选择顺序一致。

#### Scenario: Multiple historical periods have indicator snapshots

- **WHEN** 一个证券有多个历史报告期且部分报告期有指标快照
- **THEN** 系统 SHALL 用一次批量读取获得全部所需 sibling facts 和 indicator snapshots
- **AND** 每个报告期 SHALL 得到与逐期查询相同的快照或空缺结果

#### Scenario: A sibling period has no indicator snapshot

- **WHEN** 批量结果中某个历史报告期没有 indicator snapshot
- **THEN** 该报告期 SHALL 保持变更前的空缺语义
- **AND** MUST NOT 继承相邻报告期的指标

### Requirement: A PIT refresh scope loads shared inputs once

同一次 PIT 刷新范围无论包含多少报告期，交易日历 SHALL 至多加载和解析一次，每个证券的估值序列 SHALL 至多读取一次。此共享 MUST NOT 改变逐 pair 刷新的 panel 结果。

#### Scenario: Several fact-bearing periods share one calendar

- **WHEN** 同一次刷新包含多个存在 financial facts 的 pair
- **THEN** 系统 SHALL 只加载一次交易日历
- **AND** 每个证券的估值序列 SHALL 只读取一次
- **AND** 每个 panel 行 SHALL 与逐 pair 刷新结果一致

#### Scenario: A no-fact pair is alone in the scope

- **WHEN** 一次刷新范围中的所有 pair 都没有 financial facts
- **THEN** 系统 SHALL NOT 为这些 pair 加载交易日历或估值历史
- **AND** 原有 panel DELETE 和提交语义 SHALL 保持不变

### Requirement: Batched PIT refresh is durable across cancellation and restart

若实现将多个 pair 的 PIT 刷新合并，系统 MUST 持久化尚未刷新的 dirty pair，并使其与相应披露状态写入处于可恢复边界。取消、进程退出或刷新失败后，后续恢复 SHALL 继续刷新这些 pair。PIT 刷新成功前，系统 MUST NOT 清除 dirty 标记，也 MUST NOT 报告对应 panel 已更新。dirty 记录 MUST NOT 改变 `financial_disclosure_event_state`、财务事实或 panel 的表结构，也 MUST NOT 改写披露状态、分类、原因或缺失字段。

#### Scenario: Cancellation happens before a batch finishes

- **WHEN** 一个 pair 的披露状态已提交但所属 PIT 批次尚未完成时收到取消
- **THEN** 系统 SHALL 先按既有契约完成取消收尾
- **AND** 未刷新 pair SHALL 保持可恢复的 dirty 标记
- **AND** 系统 MUST NOT 为等待整批 PIT 完成而推迟取消

#### Scenario: The process restarts with dirty pairs

- **WHEN** 进程在 PIT 刷新完成前退出并随后恢复
- **THEN** 恢复流程 SHALL 找到全部未清除的 dirty pair 并继续刷新
- **AND** 已成功刷新且已清除标记的 pair MUST NOT 被重复记为未完成
- **AND** 启动恢复 SHALL 按可取消的有限大小分页处理启动水位以内的记录，每个 generation 最多尝试一次；持续失败不得阻塞后面的 pair
- **AND** 读取启动水位和后续页面时遇到发布锁竞争 SHALL 可取消地等待，而非因短锁超时放弃剩余页面；真实队列错误不得作为锁竞争重试

#### Scenario: A publisher temporarily holds the disclosure fence

- **WHEN** 发布者持有 PIT 恢复锁，另一任务要提交披露状态
- **THEN** 披露任务 SHALL 可取消地等待锁，不得绕过意图落盘后再提交的顺序
- **AND** 真正的意图持久化错误 SHALL 按错误处理，不得当作锁竞争重试

#### Scenario: External inputs change between pair publications

- **WHEN** 已读取的交易日历、估值或财务输入在后续 pair 发布前变化
- **THEN** 系统 SHALL 用新输入重新推导或保留待恢复意图
- **AND** MUST NOT 用旧输入覆盖新 panel 行或以旧结果清除待恢复意图

#### Scenario: An external SQLite writer races a queued panel commit

- **WHEN** 待恢复 pair 的发布依赖配置的外部日历或估值 SQLite 数据库
- **THEN** 发布者 MUST 在原读取连接校验版本前取得每个外部数据库的非阻塞写保留，并持有到 panel 提交和标记确认完成；与 financials 同文件的输入由 panel 写事务保护到其提交点
- **AND** 同文件别名 MUST NOT 重复取锁；无法确认或取得保护的输入 SHALL 使本次发布失败并保留意图，且 MUST NOT 修改外部表数据

#### Scenario: An ordinary PIT write encounters a lagging optional schema

- **WHEN** 非队列的 `refresh_pairs` 或 `build_full` 无法查询不兼容的可选日历或估值表
- **THEN** 系统 SHALL 保留既有降级输出：无日历时 `effective_at` 为空，无估值时继续用可用的事实锚点进行派生

#### Scenario: Batching has not passed the release gate

- **WHEN** 没有经授权启用 PIT 合并刷新
- **THEN** 系统 SHALL 逐 pair 刷新新写入和已有待恢复意图，保持持久化和取消语义

#### Scenario: One pair in a batch fails

- **WHEN** 小批刷新中的一个 pair 失败
- **THEN** 失败 pair SHALL 保留 dirty 标记和变更前的错误语义
- **AND** 同批已成功 pair 的成功结果 MUST NOT 被回滚为未刷新，除非原事务边界本来要求原子回滚

#### Scenario: PIT failure does not undo the disclosure state

- **WHEN** 披露状态已经提交，随后的 panel 刷新失败
- **THEN** 已提交的披露状态、分类、原因和缺失字段 SHALL 保持不变
- **AND** 未完成 pair SHALL 保持可恢复
- **AND** 系统 MUST NOT 把该失败报告为 panel 已更新
- **AND** PIT 失败 MUST NOT 使财务核对任务本身失败

#### Scenario: A reader observes panel freshness

- **WHEN** 一个 dirty pair 尚未刷新完成
- **THEN** 系统 MUST NOT 将该 pair 的旧 panel 标记或报告为本次状态更新后的新结果
- **AND** 刷新完成后的 panel 内容 SHALL 与逐 pair 刷新结果一致

## MODIFIED Requirements

### Requirement: Incremental refresh after financial sync
The system SHALL refresh affected panel rows after the financial statement sync pipeline commits new or updated source rows, and after disclosure-event updates that affect availability derivation, within a bounded refresh time, through a single write owner. Disclosure-event refreshes MAY be coalesced for the same instrument and report-period scope, but every affected pair MUST remain durably tracked until its panel refresh succeeds. The 30-second bound applies to an incremental refresh after a routine financial-statement sync batch; it does not require a weekly reconciliation disclosure-event backlog to finish within 30 seconds.

#### Scenario: Source upsert triggers panel refresh
- **WHEN** a financial statement sync upserts a source row and its `updated_at` changes
- **THEN** the affected panel row SHALL be refreshed with recomputed values and availability
- **AND** the refreshed row SHALL become visible in the changes feed

#### Scenario: Disclosure event update re-derives availability
- **WHEN** a disclosure event for an `(instrument_id, report_period)` is inserted or updated
- **THEN** the panel row availability derivation SHALL be re-evaluated
- **AND** a quality change (for example `statutory_deadline` to `delayed_estimate`) SHALL be reflected in the panel and coverage outputs

#### Scenario: Refresh stays bounded
- **WHEN** an incremental refresh runs after a routine sync batch
- **THEN** the refresh SHALL complete within 30 seconds

#### Scenario: Coalesced disclosure refresh is recovered
- **WHEN** disclosure-event panel refreshes are coalesced and the process stops before all pairs finish
- **THEN** every unfinished pair SHALL remain recoverable through its durable dirty marker
- **AND** recovery SHALL refresh those pairs through the same single write owner
