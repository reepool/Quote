## Context

核对任务的当前链路是：

```text
FinancialDisclosureIncrementalSyncService.sync(reconciliation=True)
  ├─ _build_candidates
  │    └─ 每个证券×报告期重读行业、公司资料，再做一次 readiness
  ├─ apply 前对全体候选再做 readiness
  ├─ 写状态前再做 readiness；仍未 ready 时 fresh storage 再读一次
  └─ upsert_financial_disclosure_event_state
       └─ 每个候选单独 refresh_pairs([pair])
```

2026-12-21 在 ComputeR、HEAD `594f522c` 上完成了只读和私库对照，证据位于 `data/reports/diagnostics/financial_performance_20261221/`。

已核实：

- 真实服务 dry-run，8 证券×11 报告期：当前实现 5.622 秒、1,384 次 SQL、309 次连接记录；SQL execute+fetch 占 81.2%。
- ABCCBA 对照，每种 48 次完整 readiness：原路径平均 17.39 毫秒；复用连接和证券级快照后 5.45 毫秒；再收窄官方查询后 2.52 毫秒。完整序列化答案一致。
- 一个实测目标的官方合并从 569 条宽行降到 6 条候选事实，答案仍一致。已有 canonical 索引，问题是范围内宽读、排序和解码，不是缺索引。
- 私库 25 条 panel：逐项 PIT 4.834 秒，合并刷新 2.940 秒，状态和 panel 输出一致。私库位于 QuoteBak，不能外推生产 ext4 的 fsync 成本。
- fresh storage 不初始化 schema。状态 UPSERT 本身也不是主因；其后的 PIT 加载才是隐藏成本。无财务事实的 pair 仍可能先加载完整交易日历和估值序列。

## Goals / Non-Goals

**Goals:**

- 降低单次 readiness 的连接、重复资料读取和官方宽读成本。
- 保持扫描、预检、写前复核和 fresh recheck 的业务次数与新事实可见性。
- 保持 readiness 完整答案、来源、lineage、分类原因和 accepted gap 不变。
- 让 PIT 增量刷新可合并，并在取消或崩溃后可恢复。
- 两个阶段可独立提交、验证和回退。

**Non-Goals:**

- 不延长 18,000 秒超时，不缩小股票池、报告期或候选集合。
- 不缓存最终 readiness，不删除 fresh recheck，不跳过上市前核对。
- 不恢复已移除的 `cut-financial-disclosure-read-amplification`。它的 run 级事实只读一次契约已否定，不能再作为实施依据。
- 不把状态写入推迟到任务末尾，不让 PIT 批量阻塞取消收尾。
- 不新增覆盖索引，不拆库，不建通用缓存平台，不做 W5 repository 拆分。
- 不把样本加速倍数写成全量完成时间承诺。

## Decisions

### D1 连接复用限定在 worker 和数据库路径

复用现有 pinned read connection 的模式，作用域从单次 `readiness_for_target` 提升到当前 worker 正在处理的一段只读循环。连接按实际数据库路径隔离，支持嵌套，退出时关闭。

不建全局连接池，不持有跨全任务的长读事务。SQLite autocommit 读继续看见其他连接已提交的数据。路径不匹配时回退为现有短连接，不能串库。

备选方案是进程级连接池。当前只有这条核对链路有实测收益，不满足新增共享基础设施的门槛，因此不做。

### D2 只缓存证券级输入，不缓存 readiness 答案

公司资料和行业分类在同一证券的连续报告期之间复用。缓存键包含证券、资料版本和数据库路径；版本变化、缓存未命中或作用域结束时重新读取。

不缓存 `readiness_for_target` 的结果。导入新事实、其他连接提交、正式公告出现后，后续 readiness 必须重新查询事实。

备选方案是 run 级预取并全程复用事实。它与 `cut-financial-disclosure-read-amplification` 相同，会把 fresh-read 变成快照读，否决。

### D3 官方合并使用专用窄查询

新增或复用一个只服务官方合并的查询：过滤 `instrument_id`、`report_period` 和本轮缺失的 canonical facts，同时选择来源、parser、版本、raw lineage 和冲突排序所需列。

不能用简单 `source='cninfo'` 代替现有识别。当前匹配还看 parser 和 raw 元数据。hot/history 优先级、`updated_at` 选择和空结果语义保持不变。既有宽查询的其他调用方不改。

兼容历史映射：旧合并逻辑只有在同一证券和报告期存在任意官方 canonical 时，才会移除本地 `facts` 中已有值的缺失项（例如旧血缘仍有值、但当前目录已不批准的字段）。仅在 `facts` 与 `missing_fields` 重叠且窄查询未找到官方行时，对同一证券和报告期的其余 hot/history canonical 做一次存在性探测。它只扫描来源判定所需的列并使用同一个解析后的判定规则，命中立即结束；未命中时可能扫描该目标的剩余行，但不返回宽行、不解码 dimensions、不添加无关事实。正常路径没有这次探测，不调整批准规则或诊断语义。

已有索引足够定位。只有窄查询上线后、同谓词 EXPLAIN 和中等范围计时仍证明索引是瓶颈，才另立索引 change。

### D4 PIT 分两步，不与只读优化捆绑

第一步只改变单 pair 刷新顺序：先判断 financial facts 是否存在；不存在时直接执行原来的 DELETE、commit 和异常语义，不为此单独加载日历与估值。sibling facts 和 indicator 改为同 owner 内的一次批量读取，保持缺行、排序和选择结果。当前 `refresh_pairs` 已能在一次调用内共享日历和估值，但调用方每次只传一个 pair，所以共享必须发生在调用边界，不能靠函数内部实现假装已经跨候选复用。

第二步才评估 25 到 50 个 pair 的小批刷新。批量大小是待测参数。状态写入与 dirty pair 标记必须处于可恢复边界；PIT 成功后才清除标记。dirty 记录不得改变三张既有表的结构，也不得改写披露状态、分类、原因或缺失字段。取消时先完成当前 pair 的状态收尾，不为了刷完一批推迟 `CancelledError`。PIT 失败仍不得回滚已提交的披露状态。

合并默认关闭；仅测试或另行授权的进程可通过 `QUOTE_ENABLE_DISCLOSURE_PIT_BATCH=1` 启用。关闭时，新披露状态和启动时遗留意图仍逐 pair 持久化并刷新，不绕过恢复边界。启用前须在 ext4 私有 fixture 上验证同步写入成本和端到端表现；QuoteBak NFS 测时不能解除此门槛。不修改调度配置。

披露写入、启动水位和分页读取使用相同的可取消发布锁等待；仅重试 advisory lock 竞争，不吞掉真实 SQLite 或持久化错误。披露写入获得锁后必须先落盘意图再提交状态。

队列发布在 generation fence 内先取得 financials 写事务，再按解析后的唯一路径顺序对所需外部 SQLite 数据库用 `mode=rw`、零 busy timeout 执行 `BEGIN IMMEDIATE`，不写入外部表。与 financials 相同的数据库由现有写事务保护；同一外部文件的符号链接不重复保留。保留成功后在原读取连接校验 SQLite 版本，并把外部保留持有到 panel 提交和标记确认完成；校验不通过或无法保留则不发布、不确认。文件缺失、硬链接（WAL/journal 名称可能不同）或不能取得写保留均保留待恢复意图。该协议保护正常 SQLite 写事务，不授权在打开的数据库下替换文件，部署方须保持数据库路径稳定和 SQLite 文件锁有效。普通 `refresh_pairs` 和 `build_full` 保留可选表 SQL 失败时的历史降级输出，不使用队列发布协议。

启动恢复使用单调 generation 的启动水位和分页游标，每个起始 generation 最多尝试一次；失败、新写入或替换后的 generation 仍可在后续恢复。每一页及 pair 之间允许取消，无需等整批完成。

备选方案是任务结束时统一刷新。它会扩大取消和崩溃后的漏刷窗口，否决。

### D5 验收用同一目标清单，不用样本倍数

阶段一只要求：固定样本的完整 readiness 答案一致，连接数、返回行数和解码字节下降，且 fresh-read 测试继续通过。全量分钟数在中等范围 A/B 后单独立项，不作为本 change 的合入门槛。

阶段二要求 panel 全字段一致，以及取消、崩溃、刷新失败和并发读恢复测试通过。QuoteBak 私库耗时只作为相对证据。

阶段二修复复验（ComputeR，`06fc2f92` 集成工作区；仅 QuoteBak 私有 fixture）：真实发布锁超 250 ms、等待时取消、独立日历/估值提交与抢先发布、无候选时恢复 28 个意图（含持续失败与启动后新意图）均先复现失败再通过。25 pair（18 个有事实）对照的所有落盘 panel 字段一致；逐项恢复 22.156 s，启用合并 19.251 s（分别另计意图入队 12.710 s / 10.910 s）；不含意图的普通单 pair 参考 10.909 s。此结果不是 ext4 或生产核对全链路计时；合并仍默认关闭。

第二轮复验以 `QuoteBak/financial-reconciliation-pit-cycle2/` 下的 `cycle2.patch`、`integration-final.patch`、RED/GREEN 日志和 JUnit 回执为准。真实 SQLite 写者在 panel `COMMIT` 与外部保留仍有效的 ack 边界均被挡住；覆盖 DELETE/WAL、同文件符号链接、无法取得保留后保持 dirty，以及零候选的 28 pair 恢复在第二页等待、释放与取消。普通写入用实际缺列 SQL 失败验证降级行。未执行 ext4 性能验收；合并不得默认开启。

## Risks / Trade-offs

- [连接复用隐藏新提交] → 禁止长读事务；用另一连接提交新事实的回归测试证明后续查询可见。
- [证券级快照在长任务中变旧] → 键入版本并设置作用域失效；无版本可证明时不缓存，回退原读取。
- [窄查询漏掉来源字段导致错误合并] → 比较完整序列化答案，不只比较 ready 标志；保留 raw lineage。
- [无事实短路漏删旧 panel] → 短路只跳过输入加载，不跳过原 DELETE 和 commit。
- [小批 PIT 在取消或崩溃后漏刷] → dirty 标记先持久化，恢复任务继续刷新；未完成前不得报告 panel 已更新。
- [dirty 标记改写披露状态] → 不改三张表结构，不把恢复标记写入状态、分类、原因或缺失字段。
- [无事实短路与批次共享读取冲突] → 无事实 pair 不得单独触发日历或估值读取；批次内有事实 pair 所需的一次共享读取允许保留。
- [30 秒 PIT 上限被误用到周度积压] → 该上限只约束常规财务报表同步批次，不要求周度披露状态积压在 30 秒内刷完。
- [样本收益不能外推全量] → 文档和验收都写明限制，不修改超时配置。

## Migration Plan

1. 先提交并验证阶段一。回退只恢复旧读取路径，不影响已提交的取消收尾。
2. 阶段一通过后，再提交阶段二的单 pair 短路和 sibling 批量读取。
3. 小批 PIT 最后单独提交。若恢复测试失败，回退到逐 pair 刷新，保留阶段一。
4. 不在本 change 中重启服务或运行全市场核对。部署窗口由后续运维授权单独执行。

## Open Questions

- 公司与行业资料是否已有足够稳定的版本或更新时间作为缓存键。若没有，阶段一必须退化为短作用域复用，不能使用进程级永久缓存。
- 中等范围 A/B 的目标清单和执行窗口需要另行授权。本 change 只定义比较口径，不授权生产重跑。
