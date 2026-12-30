## Context

`data_manager.py` 当前达 38,776 行，其中仅公司行为与复权相关逻辑就占 **18,896 行（48.9%）**，叠加 `data_sources/cninfo_*.py` 12 个文件（14,037 行，含 `cninfo_corporate_action_llm.py` 3,699 行），构成了整个代码库中体积最大、金融正确性最敏感的复杂度集群。刚于 2026-12-30 合入的官方参考价复权因子与股东收益回测模式（`13e0d6bb`、`13e1d833`）及已归档的 `a-share-announcement-xdxr-triage` 已将业务语义稳定冻结，现正是以绞杀者模式将其剥离出 `DataManager`、显式化五阶段状态流的理想窗口。

## Goals / Non-Goals

**Goals:**
- 新建 `corporate_actions/` 领域子包，显式建模 `Observation → Resolution(LLM/Rule) → Review → Canonical Selection/Promotion → Factor Rebuild/Read` 五阶段状态流；
- 将 `data_sources/cninfo_corporate_action_llm.py`（3,699 行）及 `cninfo_*` 中的编排逻辑拆分轻量化至 ≤1,500 行硬线以下，收紧 Provider 仅做协议与抽取；
- 搬空并删除 `data_manager.py` 中 ~18,896 行公司行为与复权代码，将 `data_manager.py` 缩减近半并永久下调 CI 棘轮；
- 100% 保持 TDX/CNInfo/HKEX/Canonical 表结构、XD/XR 分流、官方参考价复权因子与股东收益回测模式零数值漂移。

**Non-Goals:**
- 不改变任何公司行为/复权 SQLite 表结构、字段名或历史数据行；
- 不改变 `config/05_scheduler.json` 中 15+ 个公司行为相关 `job_id` 与触发计划；
- 不拆分 `database/operations.py` 底层复权表 SQL（本变更通过接口注入调用，由 Stage 2C 拆分为 `CorporateActionQuoteRepository`）；
- 不改变 `utils/llm/` 双池路由策略与任何 LLM 付费调用授权边界。

## Decisions

1. **按五阶段状态流而非按数据源拆分 `corporate_actions/`**：
   - *方案选择*：
     ```text
     corporate_actions/
       ├── models.py              # 候选、决议、复核、Canonical 记录、因子束 DTO
       ├── state_machine.py       # 显式阶段枚举、合法转移表与前置不变量校验
       ├── policies.py            # TDX/CNInfo/HKEX 权威裁决、XD/XR 分流、参考价/股东收益口径策略
       ├── observation_service.py # TDX/CNInfo/HKEX 观测采集与日频输入完整性校验
       ├── resolution_service.py  # 规则 + LLM 决议编排（消费拆分后的 CNInfo LLM 适配器）
       ├── review_service.py      # 人工复核、批量复核与非对称覆盖
       ├── promotion_service.py   # Canonical 权威晋升与冲突阻断
       ├── factor_service.py      # 复权因子重建（含官方参考价/股东收益）与缓存失效钩子
       └── read_service.py        # 本地只读查询（因子查询、审计视图、回测读口径）
     ```
   - *备选对比*：按 TDX/CNInfo/HKEX 源切分会导致权威裁决、冲突晋升和因子重建继续散落跨源耦合；按五阶段切分与业务心智模型完全一致，且单文件自然落在 400～900 行内聚区间。
2. **冻结黄金样本快照做逐阶段等价比对**：
   - *方案选择*：在迁出任何一段代码前，先用离线 fixture 构建覆盖除息、送转、配股、停牌除权、公告仅 XD/XR 分流、非对称覆盖、官方参考价模式、股东收益模式与港股复权的黄金对比集；每迁出一个阶段立即跑新旧双路径字节级/浮点容差 0 等价断言。
3. **`_factor_cache` 随 `factor_service.py` 迁出并预留有界边界接口**：
   - *方案选择*：将 `data_manager.py:189` 的 `_factor_cache` 及 10+ 处 `invalidate_factor_cache()` 收拢到 `FactorService` 内部统一失效（消除外部漏失效风险），并在接口上预留 `max_entries`/`ttl` 注入位，供 Stage 4B（`ARCH-21`）无缝切入统一有界 LRU/TTL 缓存。
4. **`cninfo_corporate_action_llm.py`（3,699 行）按四责拆分**：
   - 拆分为 `cninfo_llm_schemas.py`（Prompt/Schema/输出模型）、`cninfo_llm_gateway.py`（`utils/llm/` 双池适配与配额/重试）、`cninfo_llm_parser.py`（结构化抽取与硬约束校验）、`corporate_actions/resolution_service.py`（决议状态编排）；原路径保留薄兼容 re-export 供过渡期单测，于 Stage 4B 归零清理。

## Risks / Trade-offs

- `[复权因子计算涉及极细微浮点精度、除权日时点与官方参考价回退顺序]` → 严禁重写既有 `AdjustmentEngine` 核心数学公式；只做所有权搬迁与状态流显式封装，并对历史样本执行 1e-12 级严格数值等价比对。
- `[公司行为与日常 A 股同步任务、回测读接口交叉引用多]` → 按五阶段自底向上逐段绞杀（Read/Factor → Promotion → Review → Resolution → Observation），每阶段落地即可单独跑通全量公司行为 + 回测 + 黄金契约测试。
- `[单次变更涉及 ~18.9K 行代码迁移，Review 负担高]` → 在 `tasks.md` 中严格按 5 个阶段切片提交与验证，每个切片先验证等价再删除 `DataManager` 对应区块，清晰可审。

## Migration Plan

1. **Pre-Flight**：确认 Stage 1B 已归档、`data_manager.py` 单写者锁空闲；固化黄金公司行为与复权契约基准（覆盖 `a-share-announcement-xdxr-triage`、`13e0d6bb`/`13e1d833`、`hkex-adjustment-factors`）。
2. **五阶段纵切迁移**：
   - Slice 1：`models.py` + `state_machine.py` + `policies.py` + `read_service.py` + `factor_service.py`（迁出因子重建与只读）；
   - Slice 2：`review_service.py` + `promotion_service.py`（迁出复核与 Canonical 晋升）；
   - Slice 3：拆分 `cninfo_corporate_action_llm.py` + 迁出 `resolution_service.py`；
   - Slice 4：迁出 `observation_service.py`（TDX/CNInfo/HKEX 观测与每日输入校验）；
   - Slice 5：`DataManager` 公司行为区块全部收敛为 ≤15 行转发壳，净删旧实现并大幅锁低 `data_manager.py` 棘轮。
3. **生产切换 SOP（§6.2）**：验证全部 15+ 公司行为定时/手工 job 无写解析；非高峰窗口切换后观测首个自然日 `a_share_cninfo_corporate_action_daily_sync` 与首个周度 `a_share_tdx_corporate_action_weekly_full_refresh` 零差异；若出现因子偏差或晋升异常，按红线立即 `git revert` 回退。

## Open Questions

- 无阻塞性待决项；`DataManager` 公司行为转发壳登记至 Stage 4B 退场清单。
