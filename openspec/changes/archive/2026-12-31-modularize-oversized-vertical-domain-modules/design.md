## Context

完成 Stage 2 对五大核心巨石的拆解后，代码库中仍存在两批超重保留型单文件：
- **业务垂直域 6 个超 4,000 行单文件 + `source_factory.py`**：`special_commodity_market_data.py`（10,969L）、`futures_market_data.py`（10,098L）、`announcement_assets/repository.py`（5,329L）、`official_futures.py`（4,499L）、`professional_dcf.py`（4,142L）、`fx_market_data.py`（4,011L）及 `source_factory.py`（2,652L）；
- **公司画像 6 个超 1,500 行保留模块**：`work_infra.py`（3,170L）、`workpaper_review.py`（2,724L）、`reads.py`（2,679L）、`workpaper.py`（2,268L）、`batch_service.py`（2,263L）、`operations.py`（1,743L）。
本变更完全不触碰五大核心巨石，按领域逐批模块化拆解，为后续 Stage 3B 强类型配置与公司画像 Phase 2 年度更新提供轻量清晰的代码边界。

## Goals / Non-Goals

**Goals:**
- 全部 6 个超 4,000 行垂直域文件、`source_factory.py` 与公司画像 6 个超 1,500 行保留文件全部拆分为 ≤1,500 行（目标 ≤800 行）的高内聚子模块；
- 通过包级 `__init__.py` 保持平滑兼容导入，避免调用方大面积断链；
- 固化公司画像 Phase 2 架构防回弹护栏，确保 5,275 家 Phase 1 成果、只读索引与官方 PDF 零触碰；
- 收紧 `tests/architecture/ratchet_baseline.json` 中的既有超 1,500 行白名单。

**Non-Goals:**
- 不改变任何垂直域数据库表结构（`futures.db`、`fx.db`、`research.db`、`valuation.db`、`company_profile_read_index.sqlite3`）、API 契约或金融计算公式；
- 不在本变更中开发公司画像 Phase 2 业务功能（独立业务 change 立项）；
- 不做为了凑行数而产生的“单函数薄文件碎片化”。

## Decisions

1. **逐域独立拆分子包，按统一 §3.2 角色划分**：
   - `special_commodity_market_data.py`（10,969L）→ `research/special_commodity/`（`models.py`、`policies.py`、`repository.py`、`series_catalog.py`、`policy_discovery.py`、`price_sync.py`、`calendar_governance.py`、`read_service.py`、`service.py`），原文件路径保留薄兼容 re-export 模块；
   - `futures_market_data.py`（10,098L）与 `official_futures.py`（4,499L）→ 按交易所协议解析（SHFE/DCE/CZCE/CFFEX/GFEX/INE）、日历治理、主数据、仓储、查询与编排拆为 `research/futures/` 与 `research/providers/official_futures/`；
   - `announcement_assets/repository.py`（5,329L）→ 按 `asset_store.py`、`request_queue_store.py`、`delivery_audit_store.py`、`readiness_queries.py` 拆分，`AnnouncementAssetRepository` 转为薄组合代理；
   - `professional_dcf.py`（4,142L）→ 拆为 `research/dcf/`（`models.py`、`assumptions.py`、`valuation_engine.py`、`sensitivity.py`、`projection.py`），数学公式原样迁移零改写；
   - `fx_market_data.py`（4,011L）→ 拆为 `research/fx/`（`models.py`、`repository.py`、`providers.py`、`read_service.py`、`service.py`）；
   - `source_factory.py`（2,652L）→ 抽离 `source_registry.py`（懒加载规格与健康探活缓存）、`source_router.py`（路由与复权路由决策）、`source_circuit_breaker.py`（过期/传输错误熔断与诊断）；
   - `research/company_profile/` 6 文件 → `work_infra.py` 拆 `work_repository.py`/`stage_queue.py`/`asset_registry.py`；`reads.py` 拆 `read_index.py`/`read_projections.py`/`read_plans.py`；其余 4 文件按“输入构装/LLM 审核/批次编排/CLI 操作分发”拆窄。
2. **禁止制造无内聚微碎片**：
   - 每个拆出模块必须拥有明确数据或能力所有权（建议 250～1,000 行），单文件不低于有意义的内聚边界，避免拆分出几十个 30 行文件。

## Risks / Trade-offs

- `[测试代码或外部脚本直接 import 内部私有辅助函数（如 _normalize_xxx）]` → 拆分前执行全仓 AST 引用扫描，所有跨文件引用的符号在原路径兼容模块中显式 re-export（并登记 Stage 4B 清理）。
- `[DCF 或期货/大宗商品拆分时意外改变默认参数顺序或隐式模块全局缓存]` → 保持原函数/类签名 100% 不变，并在拆分前后执行全量离线单测与黄金数值快照对比（0 漂移）。

## Migration Plan

1. **Pre-Flight**：确认 Stage 2C 已归档；逐域运行现存单测建立绿灯基线（特殊商品、期货、公告资产、DCF、外汇、数据源工厂、公司画像全套）。
2. **按独立域串行拆批（每批独立验证、独立可回滚）**：
   - Slice 1：`research/company_profile/` 6 个保留超标文件拆分 + Phase 2 护栏测试；
   - Slice 2：`special_commodity_market_data.py`（10,969L）拆分；
   - Slice 3：`futures_market_data.py`（10,098L）+ `official_futures.py`（4,499L）拆分；
   - Slice 4：`announcement_assets/repository.py`（5,329L）拆分；
   - Slice 5：`professional_dcf.py`（4,142L）+ `fx_market_data.py`（4,011L）+ `source_factory.py`（2,652L）拆分；
   - Slice 6：收紧 `tests/architecture/ratchet_baseline.json` 中所有已拆分文件的白名单。
3. **生产切换 SOP（§6.2）**：验证 100% 活跃/手工 job 无写解析与 `run_company_profile_annual_batch(dry_run=True)`；非高峰窗口切换后观测期货、外汇、特殊商品、公告资产与公司画像只读 API 一个自然调度周期，遇异常立即按切片 `git revert`。

## Open Questions

- 无阻塞性待决项；各原路径兼容 re-export 壳计入 Stage 4B 退场核查清单。
