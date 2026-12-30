## Why

公司行为与复权治理是 Quote 最复杂且最敏感的核心金融域之一，目前占据 `data_manager.py` 整整 **48.9%（18,896 行）**的类体代码，并伴随 `data_sources/cninfo_*.py` 12 个文件（14,037 行，其中 `cninfo_corporate_action_llm.py` 单文件达 3,699 行）和 15+ 个调度 job。五个核心阶段（公告/TDX 观测采集 → LLM/规则决议 → 人工复核 → Canonical 权威晋升 → 复权因子重建与查询）隐式散落在巨石方法和任务命名中，边界难以审计且任何修改都伴随极高耦合风险。本变更（Stage 2A，实现 `ARCH-11` 与 `ARCH-10` 首块减重）将公司行为与复权整体抽出为独立领域子包与显式状态机，严格以 `triage-announcement-only-xdxr-candidates` 及 2026-12-30 落地的官方参考价复权因子 / 股东收益回测模式（`13e0d6bb`、`13e1d833`）为双重黄金等价基线，一步将 `data_manager.py` 体积减半。

## What Changes

- **新建公司行为与复权领域子包（§3.2 标准骨架）**（`ARCH-11`、`ARCH-10` 第一大块）：
  - 在独立领域子包（如 `corporate_actions/`）下建立显式五阶段状态流与单一职责模块：
    - `state_machine.py`：显式定义 `Observation → Resolution(LLM/Rule) → Review → Canonical Selection/Promotion → Factor Rebuild/Read` 合法状态转移与不变量校验；
    - `models.py` / `policies.py`：领域值对象、TDX/CNInfo/HKEX 权威裁决策略、XD/XR 分流与非对称覆盖规则；
    - `observation_service.py`、`resolution_service.py`、`review_service.py`、`promotion_service.py`、`factor_service.py` & `read_service.py`：分阶段应用服务与只读查询服务（每文件 ≤800 行，硬线 ≤1,500 行），零反向依赖全局 `data_manager`。
- **拆分 `data_sources/cninfo_corporate_action_llm.py`（3,699 行）与划清 Provider 边界**（`ARCH-11`）：
  - `data_sources/cninfo_*.py`（12 文件 / 14,037 行）仅保留上游 CNInfo 公告拉取、文档解析与协议适配职责，不再承载跨阶段编排或 canonical 写入所有权；
  - 将 `cninfo_corporate_action_llm.py`（3,699 行）按“Prompt/Schema 契约、双池网关调用适配器（复用 `utils/llm/`）、结果解析与结构化验证、决议编排”拆为轻量模块，完全保留既有双池路由与预算约束。
- **搬空 `DataManager` 中 18,896 行公司行为与复权代码**（`ARCH-10` 第一大块）：
  - 删除 `data_manager.py` 中全部公司行为/复权实现循环，仅保留 ≤15 行薄转发方法指向新领域服务，并登记兼容退场清单；
  - 同步大幅下调 `tests/architecture/ratchet_baseline.json` 中 `data_manager.py` 的行数棘轮水位（预期从 ~32K 降至 ~14K 左右）；
  - 将公司行为相关调度任务与复核 API 端点逐步直连新应用服务。
- **双重金融黄金等价验证护航**（`ARCH-11`）：
  - 以已归档 `a-share-announcement-xdxr-triage`（XD/XR 分流）与 `13e0d6bb`/`13e1d833`（官方参考价复权因子及股东收益回测模式）以及港股 `hkex-adjustment-factors` 为刚性基线，在 `data/QuoteBak` 临时库证明新旧链路产出 100% 数值与状态等价。

## Capabilities

### New Capabilities

- `corporate-actions-domain-state-flow`: 定义公司行为与复权独立领域子包的五阶段显式状态流（`Observation → Resolution → Review → Canonical Selection/Promotion → Factor Rebuild/Read`）、Provider/Service 职责边界、`cninfo_corporate_action_llm.py` 拆分边界以及官方参考价/股东收益/XD-XR 分流双重等价不变量。

### Modified Capabilities

<!-- 既有 `a-share-announcement-xdxr-triage`、`a-share-corporate-action-daily-input-integrity`、`cninfo-corporate-action-dual-pool-routing`、`hkex-adjustment-factors` 业务规则与数据语义 100% 不变。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-11`** 及 **`ARCH-10`** 第一大块（占 `DataManager` 48.9%），对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 2A。
- **前置依赖**：`unify-quote-maintenance-chain-and-decouple-scripts`（Stage 1B，确保 `data_manager.py` 单写者锁串行释放）。
- **单巨石写锁影响**：独占 `data_manager.py` 写锁，净删 ~18,000+ 行实现并大幅锁低 CI 棘轮；不触碰 `research/storage.py` 与 `database/operations.py` 仓储拆分（分别由 Stage 2C 承接）。
- **受影响文件**：`corporate_actions/`（新建领域子包）、`data_manager.py`、`data_sources/cninfo_corporate_action_llm.py` 及 `data_sources/cninfo_*.py`、`scheduler/tasks.py`（仅转发目标切换，不拆分结构）、`api/routes.py`（公司行为查询/复核端点转发对齐）、`tests/architecture/ratchet_baseline.json`。
- **生产不变量**：TDX/CNInfo/HKEX/Canonical 表结构与历史数据 0 变更；复权因子（前复权/后复权/官方参考价/股东收益）数值误差为 0；双池 LLM 路由、配额与手动触发边界 0 变更；不改变任何调度 `job_id` 与计划时间。
- **非目标**：不搬出 `DataManager` 的研究只读及其他研究域同步（归属 Stage 2B）；不拆 `database/operations.py` 底层复权表 SQL（归属 Stage 2C）；不拆 `scheduler/tasks.py` 文件体（归属 Stage 4A）。
