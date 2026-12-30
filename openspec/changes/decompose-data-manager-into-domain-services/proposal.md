## Why

在 Stage 1B 迁出行情维护/缺口（~16.8%）及 Stage 2A 迁出公司行为与复权（48.9%）之后，`data_manager.py` 仍残留约 **13,000+ 行**跨研究只读查询（19.3%）与全研究域同步编排（财务、估值/DCF、行业、股东、券商风控、期货、外汇、特殊商品、公告资产装配），仍是 API、调度器与多域服务之间的全局耦合垃圾桶。本变更（Stage 2B）完成 **`ARCH-10`** 剩余全部业务搬迁，使 `data_manager.py` 净业务行数缩减 **≥80%**，彻底退化为极薄过渡兼容门面，打破“新增业务必须挂靠 `DataManager`”的历史惯性。

## What Changes

- **研究只读查询彻底直连 `ResearchQueryService` 与各域 `ReadService`**（`ARCH-10`）：
  - 搬空 `DataManager` 中全部 `get_research_*` / `query_*` 只读封装方法（占原类体 19.3%），将 `api/routes.py` 及内部研究消费者直接连接至 `research/query_service.py` 与各领域只读 `ReadService`（严格只读、零隐式联网、零写库）。
- **逐域搬出剩余全部同步与计算编排至对应领域应用服务**（`ARCH-10`）：
  - 按域迁出财务同步/披露/对账/维护修复编排、估值与专业 DCF 运行编排（含 `_dcf_run_cache` 归位至 DCF 服务，为 Stage 4B 有界缓存铺路）、行业标准/指数同步编排、股东增量/对账编排、券商风控编排、期货/外汇/特殊商品同步编排、公告与共享年报资产装配；
  - 所有新迁出的领域应用服务通过 `runtime/bootstrap.py` 显式注入依赖，彻底切断对全局 `data_manager` 的反向依赖。
- **`DataManager` 收敛为极薄兼容门面并登记退场清单**（`ARCH-10`）：
  - `data_manager.py` 删除全部已迁出业务实现，净业务行数较 `HEAD=b9365521`（38,776 行）缩减 **≥80%**（目标总长收敛至 ≤6,000 行纯薄转发过渡壳，且单转发方法 ≤15 行）；
  - 为每个保留兼容转发方法在文档与代码元数据中记录“替代服务、当前调用方、最晚清理阶段（Stage 4B）”，同步永久大幅锁低 `tests/architecture/ratchet_baseline.json` 中 `data_manager.py` 上限。

## Capabilities

### New Capabilities

- `data-manager-domain-decomposition`: 定义 `DataManager` 剩余研究只读与全研究域同步编排向各领域权威 `ReadService`/`Service` 迁移、净业务行数缩减 ≥80%、薄转发兼容契约登记与禁止回流的硬标准。

### Modified Capabilities

<!-- 既有财务 PIT、专业 DCF、行业、股东、估值、期货、外汇、特殊商品、公告资产与回测读语义 100% 保持不变。 -->

## Impact

- **总纲绑定**：完成 **`ARCH-10`** 全部剩余范围（合 Stage 2A 完成 `ARCH-10` 100% 闭环），对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 2B。
- **前置依赖**：`extract-corporate-actions-domain-and-state-flow`（Stage 2A，串行释放 `data_manager.py` 单写者锁）。
- **单巨石写锁影响**：独占 `data_manager.py` 写锁，是 `DataManager` 减重最终主体战役；不重构 `research/storage.py`/`database/operations.py` 仓储（归属 Stage 2C），不拆 `api/routes.py`/`scheduler/tasks.py` 文件结构（归属 Stage 4A，本变更仅做服务引用转发切换）。
- **受影响文件**：`data_manager.py`、`runtime/bootstrap.py`、`research/query_service.py`、`research/` 各域应用服务（财务/估值/DCF/行业/股东/券商风控/期货/外汇/特殊商品/公告资产）、`api/routes.py`（只读查询切换直连）、`scheduler/tasks.py`（任务调用目标切换至领域服务）、`tests/architecture/ratchet_baseline.json`。
- **生产不变量**：全部对外 API 读响应、DCF 数值结果（含 `_resolve_business_profile_context` 兼容结构）、定时任务 `job_id`/调度/报告与数据库写入 100% 等价；禁止双写。
- **非目标**：不合并或拆分底层 SQLite 仓储（Stage 2C）；不拆分 6 个超 4,000 行垂直域文件体（Stage 3A，本变更不向其堆加新膨胀，新增编排采用轻量伴生 `*_orchestration_service.py`）；不删除尚有未迁完调用方的薄转发壳（Stage 4B 归零清理）。
