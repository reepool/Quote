# financial-pit-panel Specification

## Purpose
TBD - created by archiving change add-financial-pit-panel-cross-section. Update Purpose after archive.
## Requirements
### Requirement: Financial PIT panel materialization
The system SHALL materialize a point-in-time financial panel table `financial_pit_panel` in the financials database, with exactly one row per `(instrument_id, report_period)` built from `financial_facts` joined with `financial_indicator_snapshots`, carrying base statement values, ratio indicators, derived indicators, availability metadata, attribution quality, a reserved delisting flag, and lineage fields.

#### Scenario: Full build covers every ingested instrument-period pair
- **WHEN** a full panel build runs against the current financials database
- **THEN** the system SHALL produce one panel row per `(instrument_id, report_period)` pair present in `financial_facts`
- **AND** each row SHALL carry its `available_at`, `available_at_quality`, `effective_at` when derivable, `panel_version`, and `built_at`

#### Scenario: Rebuild is idempotent
- **WHEN** a panel build runs twice with unchanged source rows and the same panel version
- **THEN** the second build SHALL leave row count and row content unchanged
- **AND** rows whose source `updated_at` did not change SHALL NOT be rewritten

#### Scenario: Sparse early periods are preserved as-is
- **WHEN** a report period before 2023-12-31 contains only sparse coverage (single-digit rows)
- **THEN** the panel SHALL include those rows without fabricating additional instruments
- **AND** cross-section consumers SHALL see them subject to the same availability rules

#### Scenario: Delisting flag is reserved and constant
- **WHEN** any panel row is materialized or returned
- **THEN** `is_delisted` SHALL be present with value `false`
- **AND** the API documentation SHALL state the field is reserved with no data promise for this change

### Requirement: Point-in-time availability derivation
The system SHALL derive each panel row's `available_at` as the maximum of the announcement-date derivation chain result and the last substantive value change date, SHALL derive `effective_at` as the next trading day after `available_at` when the trading calendar covers it (null otherwise), and SHALL record a quality level distinguishing real disclosure dates, disclosure-event dates, statutory-deadline fallbacks, and delayed estimates.

#### Scenario: Real publish date is used when present
- **WHEN** a panel row's `(instrument_id, report_period)` has a non-empty `financial_facts.publish_date`
- **THEN** the derivation chain result SHALL be that publish date with quality `exact`

#### Scenario: Disclosure event date is used when matched
- **WHEN** a row lacks `publish_date` but a matching disclosure event exists in `financial_disclosure_event_state` with a non-empty `announcement_time`
- **THEN** the derivation chain result SHALL be derived from that announcement time with quality `exact_event`

#### Scenario: Statutory deadline fallback never precedes the deadline
- **WHEN** neither `publish_date` nor a matching disclosure event exists
- **THEN** the derivation chain result SHALL be the statutory disclosure deadline (Q1 report -> 04-30, semi-annual -> 08-31, Q3 -> 10-31, annual -> 04-30 of the following year) with quality `statutory_deadline`
- **AND** the resulting `available_at` SHALL NOT be earlier than that deadline

#### Scenario: Delayed filers are pushed later
- **WHEN** a matching delay or unable-to-file-on-time event exists in `financial_disclosure_event_state`
- **THEN** the derivation chain result SHALL be `max(statutory deadline, delay announcement date + grace parameter)` with quality `delayed_estimate`
- **AND** the grace parameter SHALL be calibrated against the measured delayed-filer event hit rate on the 2026Q2/2026Q3 periods before the fallback strategy is accepted

#### Scenario: Substantive value change pushes availability later
- **WHEN** the last `data_change_log` record for the `(instrument_id, report_period)` with `old_hash != new_hash` has a `changed_at` later than the derivation chain result
- **THEN** the row `available_at` SHALL be that `changed_at`
- **AND** the row SHALL set `revised_after_publish = true` and expose `last_value_change_at`

#### Scenario: Non-substantive updates do not push availability
- **WHEN** source rows are re-parsed or re-ingested without any value change (`old_hash = new_hash` or no change-log record with differing hashes)
- **THEN** the row `available_at` SHALL NOT advance due to those updates

#### Scenario: Effective date is the next trading day
- **WHEN** a panel row has a derived `available_at` and the trading calendar covers dates after it
- **THEN** the system SHALL derive `effective_at` as the next trading day strictly after `available_at` using the trading calendar
- **AND** responses SHALL expose both `available_at` (announcement semantics) and `effective_at` (execution semantics) with their meanings documented
- **AND** when the trading calendar does not cover dates after `available_at`, `effective_at` SHALL be null rather than approximated

### Requirement: As-of cross-section query
The system SHALL provide a batch cross-section query that, for a required `as_of` date, returns for each instrument the latest panel row whose `available_at` is on or before `as_of`, with optional report-period, exchange, field-projection, and pagination controls, assembled server-side in a single query path, using `YYYYMMDD` date formatting at the API layer.

#### Scenario: Each instrument returns its latest known period
- **WHEN** the query runs with `as_of = T`
- **THEN** every returned row SHALL satisfy `available_at <= T`
- **AND** for each returned instrument no panel row with a later `report_period` and `available_at <= T` SHALL exist
- **AND** an instrument whose newest filing is not yet available at T SHALL fall back to its latest earlier visible period

#### Scenario: No future data is returned
- **WHEN** a panel row's `available_at` is after the requested `as_of`
- **THEN** the row SHALL NOT appear in the cross-section result for that `as_of`

#### Scenario: Revision-guarded rows fall back before the change date
- **WHEN** a panel row has `revised_after_publish = true` because a substantive change occurred after the original announcement
- **THEN** an as-of query before that change date SHALL NOT return that `(instrument_id, report_period)` row
- **AND** the instrument SHALL instead return its latest earlier visible period
- **AND** cross-section and panel responses SHALL expose `last_value_change_at` and `revised_after_publish` so consumers can detect pushed availability

#### Scenario: Optional lenient revision guard only when thresholds are exceeded
- **WHEN** the measured substantive-change impact exceeds 5% of rows or an average fallback of more than one period
- **THEN** the cross-section endpoint SHALL accept a `revision_guard` parameter with default `strict` and optional `lenient`
- **AND** `lenient` mode SHALL reinstate announcement-based availability while marking every response with `guard=lenient` and an explicit lookahead warning in the API documentation
- **AND** when thresholds are not exceeded the parameter SHALL NOT be implemented

#### Scenario: Optional filters, paging, and response statistics apply
- **WHEN** the query includes `report_period`, `exchange`, `fields`, `limit`, or `offset` parameters
- **THEN** the system SHALL apply them after the per-instrument latest-row selection
- **AND** single-page size SHALL NOT exceed 2000 rows
- **AND** the response SHALL include a `stats` block with the period-lag distribution of returned rows and the attribution-quality distribution

#### Scenario: Universe limitation and completeness are disclosed
- **WHEN** any panel API endpoint returns a response
- **THEN** the response SHALL carry a universe note stating that coverage is the listed-instrument universe only and delisted stocks are not covered
- **AND** the cross-section universe note SHALL include the latest complete report period and, when the newest period is still inside its disclosure window, its incomplete status

### Requirement: Derived indicators with computability boundaries
The system SHALL precompute per-share, year-over-year, and TTM derived indicators at panel build time from cumulative statement values, SHALL compute them only when the required prior-period inputs exist, and SHALL return null outside the computability boundaries. Per-share denominators SHALL be resolved through multi-source cross-validation with the outcome annotated, never silently substituted.

#### Scenario: YoY boundaries reflect available history
- **WHEN** a panel row's report period is an annual period on or after 2024-12-31, or a quarterly period on or after the corresponding 2025 period
- **THEN** `rev_yoy` and `np_yoy` SHALL be computed against the prior-year same period when that input exists
- **AND** for earlier periods (2023-12-31 and quarterly 2024 periods) these fields SHALL be null

#### Scenario: TTM boundary reflects available history
- **WHEN** a panel row's report period is on or after 2025-03-31
- **THEN** `ttm_revenue` and `ttm_net_income` SHALL be computed as current cumulative plus prior annual minus prior-year same-period cumulative when inputs exist
- **AND** for earlier periods these fields SHALL be null

#### Scenario: Denominator cross-validation reaches consensus
- **WHEN** a panel row's available share anchors (shares-outstanding canonical fact, share-capital fact, valuation-implied shares, EPS-implied shares, plus the paid-in-capital fact as a validator) agree within their tolerance bands
- **THEN** the denominator SHALL be the highest-preference anchor value
- **AND** the row SHALL carry `share_validation=consensus` with `share_basis` naming the adopted anchor

#### Scenario: Anchor disagreement is annotated, not silently fixed
- **WHEN** any two available anchors disagree beyond their tolerance bands
- **THEN** the denominator SHALL still be the highest-preference available anchor value
- **AND** the row SHALL carry `share_validation=discrepancy` with `share_candidates` recording every anchor's value, basis, and absence reasons
- **AND** consumers SHALL be able to filter or inspect flagged rows through the API and coverage outputs

#### Scenario: Paid-in-capital anchor is implicitly par-validated
- **WHEN** the paid-in-capital fact (a CNY amount) disagrees with other share-count anchors
- **THEN** it SHALL NOT be adopted as the denominator and the disagreement SHALL be visible in `share_candidates`
- **AND** it SHALL be adopted as the denominator only when no share-count anchor of any kind is available, with `share_basis` marking the par-value assumption
- **AND** no explicit par-value reference table SHALL be required

#### Scenario: EPS anchor is skipped when either operand is unstable
- **WHEN** net income or the reported basic EPS is near zero
- **THEN** the EPS-implied anchor SHALL be excluded and the exclusion reason recorded in `share_candidates`

#### Scenario: Weighted-anchor drift is advisory, not a status flip
- **WHEN** the EPS-implied (weighted-average) anchor alone disagrees with the adopted period-end value while the period-end anchors agree with each other
- **THEN** the row SHALL remain `share_validation=consensus` with an `eps_weighted_drift_advisory` note and the EPS value recorded in `share_candidates`
- **AND** the EPS dissent SHALL escalate to a status flip only when it corroborates a dissenting period-end anchor or serves as the de facto validator (fewer than two period-end anchors)

#### Scenario: Unit-mismatch of the paid-in-capital validator does not flip consensus
- **WHEN** all available share-count anchors agree with each other but the paid-in-capital fact (a CNY amount) disagrees with them
- **THEN** the row SHALL remain `share_validation=consensus` with a `unit_mismatch` note (likely non-unit par value) recorded in `share_candidates`
- **AND** the paid-in-capital disagreement SHALL escalate to `discrepancy` only when fewer than two share-count anchors are available or when it corroborates a dissenting share-count anchor

#### Scenario: Non-positive share values are excluded from anchor assembly
- **WHEN** an anchor's fact value is zero or negative
- **THEN** that anchor SHALL be treated as absent with the reason recorded, and SHALL never become the adopted denominator

#### Scenario: Incremental refresh applies the same anchor assembly
- **WHEN** a panel row is refreshed incrementally after a sync upsert
- **THEN** its denominator SHALL be resolved by the same cross-validation rules as a full rebuild

#### Scenario: Multiple facts of one anchor resolve deterministically
- **WHEN** one anchor type carries multiple facts for the same instrument and period (e.g., express and final filings)
- **THEN** the latest-updated fact of that anchor SHALL be used and stale facts SHALL NOT create phantom disagreements

#### Scenario: Single-anchor and no-anchor rows are labelled honestly
- **WHEN** exactly one anchor is available
- **THEN** the row SHALL carry `share_validation=single_source` with `share_basis` naming it
- **AND** when no anchor is available the denominator, `eps` (when not reported), `bps`, and `ocfps` SHALL be null

#### Scenario: Quarantined share facts degrade validation transparently
- **WHEN** a share-capital fact row has been quarantined as `share_capital_suspect`
- **THEN** it SHALL be excluded from anchor assembly
- **AND** the remaining anchors SHALL determine the validation outcome without error

### Requirement: Attribution quality marking
The system SHALL treat parent-attributable (归母) as the default semantic contract for `net_income` and `equity` (consistent with the AKShare dual-source field alignment), SHALL mark each panel row's `attribution_quality` as `parent`, `mixed`, or `unverified` based on the recorded lineage semantics, SHALL keep values computable regardless of marking, and SHALL expose the distribution through coverage and cross-section statistics.

#### Scenario: Parent-attributable rows are marked parent
- **WHEN** lineage records both `net_income` and `equity` as parent-attributable semantics
- **THEN** the row SHALL be marked `parent`

#### Scenario: Unmarked or fallback lineage is flagged, not nulled
- **WHEN** a row's `net_income` has a value but lineage records no source alias, or a field fell back to a consolidated-total alias
- **THEN** the row SHALL be marked `unverified` or `mixed` respectively
- **AND** its numeric values SHALL still be computed and returned (not null)
- **AND** the marking SHALL be visible in panel rows, cross-section items, and coverage distributions

### Requirement: Null over placeholder values
The system SHALL represent missing numeric values in panel API responses as JSON null and SHALL NOT emit `0`, empty string, `-`, or `"0.00%"` placeholders for missing financial values.

#### Scenario: Missing values are null
- **WHEN** a numeric field has no computable value for a panel row
- **THEN** the API response SHALL contain `null` for that field

#### Scenario: Legitimate zero is distinguishable
- **WHEN** a financial value is genuinely zero in the source
- **THEN** the response SHALL return numeric `0` for that field without converting it to null

### Requirement: Panel raw access endpoint
The system SHALL provide a raw panel access endpoint returning panel rows with paging, optional filters by report period, instrument, and availability date, so a consumer can cache the full panel offline and assemble cross-sections client-side.

#### Scenario: Paged panel dump
- **WHEN** the endpoint is called with `limit` and `offset`
- **THEN** the system SHALL return panel rows in a stable order with rows including all availability-quality, attribution, and lineage fields
- **AND** single-page size SHALL NOT exceed 2000 rows

### Requirement: Panel changes feed endpoint
The system SHALL provide an append-only changes feed endpoint based on `data_change_log` for the financials domain, keyed by the monotonic `sequence_id` cursor, returning affected `(instrument_id, report_period)` keys with change timestamps.

#### Scenario: Cursor is monotonic and replay-safe
- **WHEN** the endpoint is called with a cursor
- **THEN** the system SHALL return change entries with `sequence_id` greater than the cursor using the existing `(domain, sequence_id)` index
- **AND** the response SHALL include `next_cursor`
- **AND** re-consuming the same cursor SHALL return the same entries (idempotent replay)

### Requirement: Panel coverage self-check
The system SHALL provide a coverage endpoint reporting, per report period, actual instrument counts, lifecycle-derived expected counts with the derivation stated, gap counts, reverse discrepancies where rows exist outside the lifecycle universe, the `available_at_quality` distribution, `attribution_quality` distribution, `revised_after_publish` row counts, derived-field non-null rates, completeness markers, and recent source-change row counts.

#### Scenario: Expected counts are lifecycle-derived and disclosed
- **WHEN** the coverage endpoint reports a bulk report period (2023-12-31 onward)
- **THEN** expected counts SHALL be derived from instrument lifecycle fields (stock instruments on SSE/SZSE/BSE listed on or before the period end and not delisted as of the period end)
- **AND** the response SHALL state this derivation explicitly

#### Scenario: Sparse early periods report actual counts only
- **WHEN** the coverage endpoint reports a report period before the first bulk period (2023-12-31) that has only sparse panel rows
- **THEN** it SHALL report the actual row count with a sparse marker
- **AND** it SHALL NOT compute lifecycle expected or gap counts for that period, because they would be meaningless against single-digit actuals

#### Scenario: Reverse discrepancies are exposed
- **WHEN** panel rows exist for instruments whose lifecycle fields exclude them from the expected universe
- **THEN** the coverage endpoint SHALL report the count as a reverse discrepancy
- **AND** the calibration task SHALL attribute these discrepancies before the M1 acceptance

#### Scenario: Completeness markers are time-based
- **WHEN** the coverage endpoint reports a report period
- **THEN** `is_complete` SHALL be true only when the evaluation time is past the statutory disclosure deadline of that period
- **AND** the response SHALL include `latest_complete_period`

#### Scenario: Coverage numbers match the panel
- **WHEN** the coverage endpoint is called for a report period
- **THEN** the reported actual counts and quality distributions SHALL equal the values obtained by querying the panel table directly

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

### Requirement: Panel query performance
The system SHALL serve panel queries from the precomputed table without request-time aggregation over the raw fact tables, within the stated latency targets.

#### Scenario: Cross-section latency target
- **WHEN** the cross-section endpoint is called for a page of up to 1000 rows
- **THEN** warm-query P95 latency SHALL be at most 1 second and cold-start at most 3 seconds

#### Scenario: Paged endpoint latency target
- **WHEN** the panel raw access, coverage, or industries as-of endpoint is called for a page of up to 2000 rows
- **THEN** the response SHALL complete within 3 seconds

#### Scenario: Full panel pull target
- **WHEN** a consumer pulls all report periods (12 periods, roughly 5,500 rows each) through the paged endpoints
- **THEN** the total sequential pull SHALL complete within 2 minutes

### Requirement: PIT Quality Filters Apply After Latest Visible Selection
The cross-section API SHALL accept optional available_at_quality whitelist, exclude_unverified and exclude_discrepancy. Quality values SHALL be validated against exact, exact_event, statutory_deadline and delayed_estimate. Exclusion flags SHALL default to false and SHALL refer respectively to attribution_quality=unverified and share_validation=discrepancy. Quality filtering SHALL follow strict latest-visible-row selection and precede paging, without changing available_at, effective_at, strict revision guard or universe semantics.

#### Scenario: The newest visible filing is unverified
- **WHEN** the newest visible row is unverified and an older visible row is verified
- **AND** exclude_unverified=true
- **THEN** the instrument SHALL be excluded rather than replaced with the older report
- **AND** no row unavailable at as_of SHALL be considered

#### Scenario: Availability and share-quality filters are combined
- **WHEN** available_at_quality=exact,exact_event and exclude_discrepancy=true are supplied
- **THEN** only selected rows satisfying both conditions SHALL remain before pagination
- **AND** an unknown quality enum SHALL produce structured 422 instead of an empty-success fallback

### Requirement: PIT Filter Statistics Describe The Whole Selected Cross-Section
Cross-section responses SHALL preserve existing page-level stats and SHALL add filter_stats with scope selected_cross_section_before_paging, before_count, after_count, excluded_count and before/after distributions for availability, attribution and share validation. Total SHALL be the filtered population count, and field projection SHALL NOT disable quality checks or statistics.

#### Scenario: Pages traverse a filtered cross-section
- **WHEN** the same as_of and quality filters are requested with different limits or offsets
- **THEN** filter_stats SHALL be identical across those pages, before_count minus after_count SHALL equal excluded_count, and total SHALL equal after_count
- **AND** existing stats SHALL continue to describe only the returned page

#### Scenario: No quality filters are requested
- **WHEN** the caller omits the new quality controls
- **THEN** before_count SHALL equal after_count with excluded_count zero
- **AND** existing selection and listed-only universe limitations SHALL remain intact

### Requirement: PIT Ratios Provide A Decimal Projection Without Changing Stored Percentages
PIT cross-section responses SHALL retain legacy percentage-valued indicators as deprecated compatibility keys, SHALL expose matching unit-bearing `<name>_pct` aliases, and SHALL expose decimal ratios for gross_margin, operating_margin, net_margin, roe, roa and asset_liability_ratio in a ratios object with machine-readable units. Multiple-valued and currency-per-share indicators SHALL retain their own units. Only requested business values and their requested aliases SHALL be serialized when fields projection is active; quality filtering and statistics SHALL use the complete selected rows internally.

#### Scenario: A legacy percentage is normalized once
- **WHEN** a selected PIT row has roe=4.687220683893516
- **THEN** its projected ratios.roe SHALL equal 0.04687220683893516 within serialization precision
- **AND** legacy roe and roe_pct SHALL remain 4.687220683893516, with legacy roe marked deprecated in the actual response schema
- **AND** neither stored panel rows nor their availability metadata SHALL be rewritten

#### Scenario: Projection omits fields needed internally for quality statistics
- **WHEN** the caller requests only revenue and a quality exclusion filter
- **THEN** all quality filtering and whole-cross-section counts SHALL still be correct
- **AND** unrelated ratio values SHALL NOT be appended merely because the internal selected row contains them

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

