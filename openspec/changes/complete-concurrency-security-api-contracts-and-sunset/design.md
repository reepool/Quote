## Context

经过 Stage 0～4A 的系统化改造，Quote 已完成五层架构清晰分层、冷启动毫秒/秒级化、权威执行链收口、巨石与超重垂直域拆解、强类型配置去特判及原生运行时治理。Stage 4B 作为整个系统架构重构的收官变更，把最后五类面向生产安全、稳态资源、并发隔离与契约一致性的“最后一公里”彻底闭环，并在确认零调用与生产稳定后完成全部过渡兼容门面的体面退场。

## Goals / Non-Goals

**Goals:**
- 收敛 API 侧 5 处长任务入口并按写冲突矩阵分批将剩余 26 个自动调度任务放量至 worker loop，确保重任务期间 API 读 P95 `<500ms` 且支持 `/stop` 与 `SIGTERM` 优雅停机幂等重跑；
- 消除全部无界进程内缓存（统一有界 LRU+TTL），轻量 API 查询去除不必要 `pandas.DataFrame` 开销；
- 落地统一 FastAPI 声明式认证与 Scope 鉴权，以 `audit_log → enforce` 灰度开关加固全部 15 个写/审核/触发 POST 端点；配置化 CORS 白名单；完成动态 SQL 标识符白名单静态审计；拆分真实 `/health/live` 与 `/health/ready` 探针；
- 统一单一应用版本号与标准 API 错误信封（完整保留 `annual_report_error.v1`），合规处置空壳 `POST /data/validate`；
- 零引用核验后彻底删除所有过渡兼容壳与已废弃验证脚本，经连续 2 个完整周调度周期观测后完成 `ARCH-01` ～ `ARCH-28` 结项归档。

**Non-Goals:**
- 不破坏任何既有只读 API 消费方；
- 不在未经过 `audit_log` 过渡窗口核验调用方凭据的情况下直接对写端点硬切 `401`；
- 不引入 Redis/外部认证中心等重型基础设施（全部用本地轻量配置与内存有界结构实现）。

## Decisions

1. **写端点鉴权采用“两阶段无中断灰度”**：
   - *方案选择*：新建 `api/security.py` 提供声明式 `require_scopes(*scopes)` 依赖，复用并兼容既有年报受信任身份与 `QUOTE_COMPANY_PROFILE_TASK_TOKEN` / 统一 `QUOTE_API_AUTH_TOKENS` 配置；`api_config.auth_enforcement_mode` 支持 `audit_log`（记录缺失凭据的调用方来源与路径但不阻断）与 `enforce`（强制返回 `401`/`403`）。上线先跑 `audit_log` 至少 1 个自然周，核实所有合法内部/运维脚本均已携带令牌后，通过配置切换至 `enforce`。
   - *备选对比*：直接强制 401 存在突发打断未登记内部自动化脚本的风险，违背总纲 §2.2 & §6.1 #3 平滑切换要求。
2. **剩余 26 个自动任务按“只读/独立库 → 轻写任务 → 高频重任务”三批放量 worker loop**：
   - *方案选择*：先产出精确的 `26 任务 × 7 SQLite 库` 写入冲突矩阵；
     - Batch 1（低风险独立库/只读健康/备份类：如 `system_health_check`、`market_dependency_version_check`、`cache_warm_up`、`fx_rate_sync`、`risk_free_rate_sync`、`database_backup`）；
     - Batch 2（研究与垂直市场域：`industry_*`、`valuation_*`、`futures_market_data_sync`、`special_commodity_*`、`annual_report_asset_daily_update`、`trading_calendar_update`）；
     - Batch 3（核心高频行情与公司行为：`daily_data_update`、`hk_daily_data_update`、`find_gap_and_repair`、`weekly_data_maintenance`、`monthly_data_integrity_check`、`a_share_cninfo_corporate_action_daily_sync`、`a_share_tdx_corporate_action_weekly_full_refresh`）；
     每批均落地 `yield_checkpoint` 并观测至少 1 个自然调度周期再推下一批，始终保留 per-job escape hatch。
3. **统一有界缓存原语 `utils/bounded_cache.py`**：
   - *方案选择*：实现极简线程安全 `BoundedTTLCache(max_entries, ttl_seconds, max_bytes=None)`（基于 `OrderedDict` LRU + 惰性/周期清扫），统一替换 `_factor_cache`、`_dcf_run_cache`、`RateLimitMiddleware.request_counts`（按 key 数封顶防内存 DoS）及数据源日历缓存。
4. **`POST /data/validate` 处置决策门禁**：
   - *方案选择*：实施前先全仓搜索并核对生产 `access.log` 历史记录——若近 30 天 0 消费方且无业务需求，先返回 `Deprecation`/`Sunset` 响应头经历过渡期后正式移除；若确认存在真实消费方，则接入实际 `DataValidator` 服务返回真实校验统计，绝不允许空壳假 0 结果继续留在生产路由。
5. **兼容门面退场遵循 `ARCH-17` 已验证的“AST 零引用 → 断导出 → 删除 → 全套回归”四步法**：
   - 确保删除每一个兼容转发壳前全仓生产代码、脚本与有效单测均已达到 0 引用，且经过完整生产观测周期。

## Risks / Trade-offs

- `[将 26 个自动任务切入 worker loop 后，真实多线程并行可能暴露先前隐藏的同库 SQLITE_BUSY 或 loop-bound 对象误用]` → 严格按 3 批放量 + 写冲突矩阵串行写门 + 复用 Stage 2C 双连接池/NullPool 回归测试；如任何单任务出现异常，单行配置切回 `run_on_main_loop=true` 秒级回退。
- `[收紧 CORS 白名单可能影响本地前端调试或既有内部仪表盘]` → 配置支持本地开发预设与显式 `QUOTE_API_CORS_ORIGINS` 列表，先在过渡期核查 `access.log` 中的 `Origin` 头后再收紧生产白名单。
- `[清理 scripts/dev_validation 50 个历史脚本时误删仍有运维价值的脚本]` → 逐脚本分类为 `operator`（迁入正式运维目录/手册）或 `obsolete`（确认无文档/代码引用后删除，Git 历史保留归档），严禁按目录名盲删。

## Migration Plan

1. **Pre-Flight**：确认 Stage 3C 与 Stage 4A 均已归档且生产稳定；导出当前 `26 任务 × 7 库` 写冲突矩阵、`access.log` 中 `POST /data/validate` 与 `Origin` 统计。
2. **分批实施**：
   - Slice 1：`utils/bounded_cache.py` 接入全部进程内缓存 + 轻查询去 `pandas` + `QuoteBak` 任务退出自动清理；
   - Slice 2：API 5 处长任务入口收敛 + 剩余 26 个自动任务分 3 批放量 worker loop 与 `yield_checkpoint` + `SIGTERM` 停机幂等验证；
   - Slice 3：`api/security.py` 统一声明式鉴权（先 `audit_log` 模式覆盖 15 POST 端点）+ CORS 白名单 + 动态 SQL 标识符白名单审计 + `/health/live` & `/health/ready` + 单一版本常量 + 统一错误信封 + `POST /data/validate` 处置；
   - Slice 4：1 周 `audit_log` 观测确认后切 `enforce` 模式；
   - Slice 5：AST 零引用核验后删除所有过渡兼容壳与已废弃一次性脚本。
3. **结项验收 SOP（§6.2 & §7 Stage 4 退出门槛）**：连续观测 **2 个完整周调度周期**确认全部自动/手工任务、API P95 `<500ms`、认证审计日志、磁盘/内存水位零回归告警；若任何切片触发红线，独立按切片或配置开关秒级回退。

## Open Questions

- `POST /data/validate` 的最终去留（接入真实校验 vs 公告后下线）在 Task 3.4 根据 `access.log` 与调用方盘点结果按明确规则自动拍板。
