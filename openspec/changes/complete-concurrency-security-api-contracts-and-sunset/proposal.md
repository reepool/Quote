## Why

作为系统重构需求总纲的收官终期闭环（Stage 4B），当前仍需完成五项高价值生产加固与历史退场，使全部 12 项系统质量硬标准达到终态：① **全链路并发隔离未闭环**（`ARCH-20`）：30 个自动调度任务中仅 4 个切入 worker 事件循环（`shareholder_reconciliation_sync`、`shareholder_incremental_sync`、`financial_disclosure_incremental_sync`、`financial_disclosure_reconciliation_sync`，另含手工 `company_profile_annual_batch_sync`），剩余 **26 个自动任务**仍在主循环执行，且 `api/routes.py` 仍有 **5 处直调长任务端点**（特殊商品同步 4 处、期货官方日历回填 1 处）运行在 FastAPI 上下文；② **进程内状态无界与轻查询内存冗余**（`ARCH-21`）：`_factor_cache`、`_dcf_run_cache`、`RateLimitMiddleware.request_counts` 等缺少统一容量上限与 LRU+TTL 主动清扫，部分轻列表查询仍不必要构造 `pandas.DataFrame`；③ **写面裸奔与假健康探针**（`ARCH-22`）：`AnnualReportTrustedIdentityMiddleware` 与 `QUOTE_COMPANY_PROFILE_TASK_TOKEN` 两套鉴权割裂，而 `api/routes.py` 中 **15 个真实写/审核/触发 POST 端点零认证裸奔**，`cors_origins` 默认 `["*"]`，`GET /health` 永远静态返回 `"healthy"`；④ **API 元数据与错误信封碎片**（`ARCH-27`）：3 套错误格式并存、`api/app.py` 声明 `version="1.2.0"` 而 `/` 与 `/health` 硬编码 `"1.0.0"`、`POST /data/validate` 为静默返回假结果的空壳桩；⑤ **过渡兼容门面退场与总纲结项**（`ARCH-24` 终期）：经前面各阶段迁完调用方后，彻底清理全部调用归零的过渡兼容壳与一次性验证脚本，完成整个重构项目结项验收。

## What Changes

- **全链路长任务并发隔离闭环**（`ARCH-20`）：
  - 将 API 侧 5 处生产触发长任务端点（`/research/commodities/series-catalog-sync`、`/research/commodities/policy-discovery`、`/research/commodities/price-sync`、`/research/commodities/calendar-governance`、`/research/futures/calendar/official-backfill`）全部收敛至统一调度/异步作业提交通道（支持 run_id 查询、防并发冲突与 `/stop` 取消）；
  - 按“任务 × 数据库写入冲突矩阵”分批审计剩余 26 个自动调度任务，逐批切入 worker loop（`run_on_main_loop=false`）并为长循环落地共享 `worker_context.yield_checkpoint` 取消检查点；确立“轻量 I/O 主循环 / 同步重任务 worker loop / 原生重型库受控子进程（`NativeRuntimeSupervisor`）”三层统一执行模型；监控长任务期间 API 读接口 P95 `<500ms`。
- **有界内存缓存与热点资源效率治理**（`ARCH-21`）：
  - 为全部进程内缓存（因子缓存、DCF 运行缓存、`RateLimitMiddleware.request_counts`、数据源诊断/日历缓存等）统一施加显式配置化最大条目/字节上限与 TTL+LRU 淘汰策略，消除无界内存增长；
  - 对高频轻量 API 列表查询移除无必要 `pandas.DataFrame` 构造与拷贝，改用直接字典/记录流式投影；
  - 落实单任务成功即清理 `data/QuoteBak` 临时产物与统一连接关闭断言。
- **统一声明式认证/Scope 鉴权（灰度加固）、CORS 白名单、SQL 白名单审计与真实探针**（`ARCH-22`）：
  - 建立统一 FastAPI 声明式认证与 Scope 鉴权依赖，整合既有年报受信任身份与公司画像任务令牌机制（保留历史环境变量/头兼容），**通过可配置灰度开关（`auth_enforcement_mode`: `audit_log` → `enforce`）与过渡公告期**覆盖全部 15 个真实写/审核/触发 POST 端点（`/instruments/hkex/master/manual-review`、`/research/valuation/dcf/assumptions/refresh`、2 个特殊商品候选审核、4 个特殊商品同步、`/research/futures/calendar/official-backfill`、3 个公司行为复核、`/data/update`、`/data/download/historical`、`/gaps/fill`）及敏感资产端点，保持全部存量只读查询端点零影响；
  - 将 `cors_origins` 纳入环境可配置白名单（默认不再盲目对生产开放不受控通配）；
  - 执行全仓动态 SQL 表名/列名标识符静态白名单审计并加门禁保护；
  - 拆分真实探针：`GET /health/live`（进程存活）与 `GET /health/ready`（核心 SQLite 可读、`data/QuoteBak` 挂载可写、调度器存活），保留 `GET /health` 向后兼容聚合；验证 `SIGTERM` 优雅停机与任务中断幂等重跑。
- **API 错误信封收敛、单一版本号与空壳 `POST /data/validate` 合规处置**（`ARCH-27`）：
  - `api/app.py`、`/`、`/health`、`/health/live`、`/health/ready` 统一读取单一应用版本常量（消除 `1.2.0` vs `1.0.0` 漂移）；
  - 完整保留 `annual_report_error.v1` 兼容契约，将其余普通与新增路由收口至单一标准错误信封与错误码枚举；
  - 盘点 `POST /data/validate`（原 `api/routes.py:5043`）真实消费方：若有消费方则接入真实 `DataValidator` 服务，若无消费方则经标准弃用头与公告期后下线，杜绝静默返回虚假 0 结果。
- **过渡兼容门面归零退场与重构总纲结项**（`ARCH-24` 终期）：
  - 全仓 AST 零引用核验后，经完整观测周期删除 Stage 1～4 遗留的过渡兼容转发壳（`DataManager` 旧转发、`ResearchStorageManager`/`DatabaseOperations` 过渡聚合壳、已归零的 `scripts/dev_validation` 一次性验证脚本）；
  - 完成两个完整周调度周期生产稳定性终审，将 `docs/development/system_architecture_refactoring_requirements.md` §9.1 全部 28 项置为 `archived` 结项，交由 `project_development_governance.md` + CI 适应度门禁长期守护。

## Capabilities

### New Capabilities

- `api-security-and-contract-convergence`: 定义统一声明式 FastAPI 认证与 Scope 鉴权（含 15 个写/审核/触发 POST 端点灰度加固开关）、CORS 环境白名单、动态 SQL 标识符白名单审计、真实 `live`/`ready` 健康探针、单一应用版本号、兼容 `annual_report_error.v1` 的统一错误信封与 `POST /data/validate` 处置契约。
- `full-worker-isolation-bounded-caches-and-sunset`: 定义剩余 26 个自动调度任务分批 worker 隔离放量、API 5 处长任务入口收敛、全进程有界 LRU/TTL 缓存、轻查询去 `pandas`、优雅停机验证以及全部调用归零兼容门面的终期退场契约。

### Modified Capabilities

<!-- 既有只读 REST API 路径与字段、`annual_report_error.v1`、所有启用调度 `job_id` 及全部金融计算语义保持 100% 向后兼容；写端点认证与空壳端点下线均采用可配置灰度开关与过渡公告期平滑落地。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-20`**、**`ARCH-21`**、**`ARCH-22`**、**`ARCH-27`** 及 **`ARCH-24`** 终期清理，标志 `ARCH-01` ～ `ARCH-28` 全部闭环，对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 4B。
- **前置依赖**：`harden-native-runtime-dependencies-and-storage-lifecycle`（Stage 3C）、`decompose-scheduler-telegram-and-api-adapters`（Stage 4A）。
- **单巨石写锁影响**：在 Stage 4A 拆分后的独立路由/适配器子模块上实施，最后归零清理过渡兼容壳。
- **受影响文件**：`api/app.py`、`api/middleware.py`、`api/security.py`（新增统一声明式认证/Scope 依赖）、`api/routers/*`、`api/errors.py`（新增统一错误信封与版本常量）、`config/05_scheduler.json`（逐批放量 `run_on_main_loop=false`）、`config/07_api.json`（鉴权灰度模式与 CORS 白名单）、`utils/bounded_cache.py`（新增有界 LRU/TTL 缓存原语）、各领域服务检查点与缓存接入点、归零过渡兼容文件、`scripts/dev_validation/` 一次性脚本清理、`docs/development/system_architecture_refactoring_requirements.md`。
- **生产不变量**：存量只读消费方零中断；写端点鉴权先以 `audit_log` 灰度观测确认所有合法内部/运维调用方已带凭据后再切 `enforce`；同库写任务通过写冲突矩阵保持单一写者串行；连续 2 个完整周调度周期零回归告警方可结项归档。
- **非目标**：不新增与总纲无关的新业务功能或外部网关/IAM 服务；不改变金融时间语义与历史数据库内容。
