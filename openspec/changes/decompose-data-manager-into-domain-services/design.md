## Context

经 Stage 1B 与 Stage 2A 拆出两大核心区块后，`data_manager.py` 中剩余逻辑主要分为两类：① 占原类体 ~19.3% 的研究只读封装（大多只是向 `research/query_service.py` 或仓储做二次包装）；② 散落的 9 个研究/市场域同步与计算编排（财务、估值/DCF、行业、股东、券商风控、期货、外汇、特殊商品、公告资产）。继续把它们留在 `DataManager` 中会阻断 `ApiRuntime` 真正实现轻量化与 Stage 4A 路由/调度薄适配拆分。

## Goals / Non-Goals

**Goals:**
- 迁出全部研究只读封装，使只读查询经 `ApiRuntime` 直连 `ResearchQueryService` 与各域 `ReadService`；
- 按域迁出剩余 9 个研究/市场域同步与 DCF 编排至独立轻量服务模块，且不让任何既有超 4,000 行垂直文件进一步膨胀；
- 使 `data_manager.py` 较 `b9365521`（38,776 行）净业务行数缩减 ≥80%，收敛为单方法 ≤15 行的纯兼容转发门面并登记退场清单；
- 全域读写等价、零业务口径变化。

**Non-Goals:**
- 不拆分 `research/storage.py`（15,300 行）或 `database/operations.py`（10,239 行）（归属 Stage 2C）；
- 不拆分 6 个超 4,000 行垂直域单文件本身（归属 Stage 3A）；
- 不改写 `api/routes.py` 与 `scheduler/tasks.py` 文件结构，仅将调用点切换至 `runtime` 注入的新领域服务；
- 不在本变更删除所有兼容转发壳（保留至 Stage 4B 零引用确认后退场）。

## Decisions

1. **按“只读先清、同步分域”双批推进，杜绝将编排塞进既有巨石**：
   - *方案选择*：
     - Batch 1（只读查询清零）：所有 `get_research_*` 与市场读查询直接归口 `research/query_service.py`（按子域拆轻量只读服务模块，避免 `query_service.py` 突破 1,500 行硬线）；
     - Batch 2（按域迁出同步编排）：为尚未独立的编排新建窄服务模块（如 `research/financial_orchestration_service.py`、`research/dcf_orchestration_service.py`、`research/market_data_orchestration.py`、`research/governance_orchestration.py` 等，单文件 ≤800 行），明确**不向** `futures_market_data.py`、`special_commodity_market_data.py`、`fx_market_data.py`、`professional_dcf.py`、`announcement_assets/repository.py` 追加任何新行（为 Stage 3A 拆分子包留出干净接口）。
2. **`runtime/bootstrap.py` 提供领域服务注册表（Service Registry）**：
   - *方案选择*：`ApiRuntime` 仅装配只读 `ReadService` 集合，`SchedulerRuntime`/`CliRuntime` 按需懒装配领域 `CommandService`；过渡期内 `DataManager` 持有一个对 `AppRuntime` 服务注册表的引用，把旧调用转发给对应权威服务，从而保证 `DataManager` 不再拥有任何业务状态（含将 `_dcf_run_cache` 移入 `DcfOrchestrationService`）。
3. **兼容退场清单文档化 + AST 门禁防回流**：
   - *方案选择*：在 `tests/architecture/test_architecture_fitness.py` 增加对 `data_manager.py` 的薄门面断言（除初始化/关闭胶水外，单个方法体不得超过 30 行且禁止新增业务循环），彻底锁死回弹通道。

## Risks / Trade-offs

- `[大量历史单元测试直接 monkeypatch data_manager.<method> 或访问 data_manager 内部私有属性]` → 先盘点并迁移受影响的测试到对应领域服务，过渡期在 `DataManager` 薄壳保留最小属性委托（登记 Stage 4B 退场），确保零破坏测试套件。
- `[部分域编排内部仍调用 data_manager 的其它跨域方法（如估值调用财务只读或行情读）]` → 在搬迁时显式改由构造函数注入目标域 `ReadService`，把隐式跨域耦合彻底显性化。

## Migration Plan

1. **Pre-Flight**：确认 Stage 2A 已归档且 `data_manager.py` 写锁空闲；盘点 `data_manager.py` 剩余全部方法并映射至目标领域服务。
2. **分批纵切**：
   - Slice 1：研究只读查询全部直连 `ResearchQueryService`/各域 `ReadService`，删净 `DataManager` 只读实现；
   - Slice 2：迁出财务、股东、行业、券商风控编排；
   - Slice 3：迁出估值/DCF（含 `_dcf_run_cache` 与 `_resolve_business_profile_context` 适配）及公告资产装配；
   - Slice 4：迁出期货、外汇、特殊商品同步编排；
   - Slice 5：锁定 `data_manager.py` 薄门面断言与大幅下调 CI 棘轮（确认净业务行数缩减 ≥80%）。
3. **生产切换 SOP（§6.2）**：验证全量只读 API 契约测试、DCF 黄金数值回归与全部 87 个调度 job 无写解析；非高峰窗口重启并观测 1 个完整自然日调度周期，出现回归立即原子 `git revert`。

## Open Questions

- 无阻塞性待决项；`DataManager` 剩余转发壳统一登记至 Stage 4B 兼容退场清单。
