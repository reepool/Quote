## Context

Quote 在实际生产运行中同时调用多类重型原生运行时（PDFium/pypdf 原生 worker、`nodriver` Headed Chrome、`pyvirtualdisplay`/Xvfb、GPU `PaddleOCR`），承载 7 个持续增长的 SQLite + WAL 数据库（其中 `financials.db` 已达 ~77GB）与 4.44 GB JSON/年报 PDF 资产，并在 `requirements.txt` 中将所有重型包与 3 个零引用幽灵依赖捆绑在一起。本变更（Stage 3C）基于 12/29 已验证的 `pdf/native_worker.py` 与 `nodriver_session.py`，把原生进程生命周期、部署拓扑边界、分层依赖与磁盘容量治理收口为可靠的生产底座。

## Goals / Non-Goals

**Goals:**
- 提炼共享 `NativeRuntimeSupervisor`，复用 `pdf/native_worker.py` 与 `nodriver_session.py` 双底座，统一管控 Chrome/Xvfb/PDFium/GPU OCR 的并发信号量、超时强杀、僵尸回收与 `data/QuoteBak` 临时 profile 自动清理；
- 确立单进程 `full` 与双进程分离（只读 `api` + 独立 `scheduler`）两种官方部署模式，启动强制禁止 `full`/`scheduler` 模式 `workers > 1`；
- 将依赖按 `core`/`ocr`/`browser`/`dev` 分层并删除 3 个零引用幽灵依赖（`redis`、`prometheus-client`、`asyncio-throttle`）；
- 彻底清零 `performance_monitoring` / `utils/performance_utils.py` 死配置状态；
- 落地生产磁盘容量巡检、非阻塞 WAL checkpoint 治理与过期 `checkpoints/`/`runtime/`/`QuoteBak` 自动清理闭环。

**Non-Goals:**
- 不重写 `research/document_processing/pdf/native_worker.py` 已经过验证的 `PR_SET_PDEATHSIG` 协议，仅做上层并发/配额协同；
- 不对运行中的大库自动执行在线阻塞式 `VACUUM`（仅发离线维护窗口建议告警）；
- 不引入 Docker Swarm/K8s/Prometheus/Redis 等重型外部运维设施；
- 不触碰任何权威业务数据、V3 JSON 资产或官方年报 PDF。

## Decisions

1. **`NativeRuntimeSupervisor` 采用按资源池分类的有界信号量 + 进程组 (`start_new_session=True`) 管控**：
   - *方案选择*：新建 `utils/native_runtime_supervisor.py` 定义三类可配置资源槽：`browser`（默认并发 1～2）、`pdf_native`（委托 `native_worker` 池大小配置）、`gpu_ocr`（默认并发 1，防止显存 OOM）；每个浏览器/Xvfb 会话通过 `os.killpg` 保证超时或异常时连同所有 Chrome renderer 子进程整组回收，临时 profile 目录通过 `tempfile.TemporaryDirectory(dir=quote_bak_dir)` 严格绑定上下文退出销毁。
   - *备选对比*：继续由各调用方（CNInfo、DCE、年报资产）各自维护局部超时和 `try/finally` 容易遗漏 Xvfb 或 Chrome 子进程导致长期运行后内存与 fd 泄漏。
2. **双进程部署拓扑与多 Worker 硬校验**：
   - *方案选择*：在 `AppRuntime` 启动前置校验中，检查 `(mode in {FULL, SCHEDULER}) and api_settings.workers > 1`，命中直接抛出 `ConfigurationError` 终止启动；双进程模式下 `api` 使用独立 `api_server.pid`（以 `ApiRuntime` 纯只读模式启动，零调度、零外网），`scheduler` 使用 `scheduler.pid`（独占写与调度），并补充 `docs/operations/deployment_topology_runbook.md`。
3. **依赖分层采用标准 `requirements/*.txt` 分组 + `pyproject.toml` optional-dependencies 对齐**：
   - *方案选择*：保留顶层 `requirements.txt` 引用核心依赖（或清晰分层 `-r requirements/core.txt` 等，确保现有 `pip install -r requirements.txt` 开发者习惯不中断），同时提供 `requirements/core.txt`、`requirements/ocr.txt`、`requirements/browser.txt`、`requirements/dev.txt` 供 CI 与纯只读 API 按需安装；实施前先核查 `git diff requirements.txt` 确认无未提交冲突，严格移除静态扫描证实 0 引用的 `redis`、`prometheus-client`、`asyncio-throttle`。
4. **`performance_monitoring` 死配置决策**：
   - *方案选择*：静态核查 `utils/performance_utils.py` 当前全仓引用情况——若完全注释未启用，则直接删除 `01_log.json` 中的死字段 `performance_monitoring` 与零调用的 `utils/performance_utils.py`（遵守总纲 §2.2 不维护无用观测框架），以明确消除“配了看似生效实则不生效”的误导；若仍有真实活跃调用方则保留最小活跃能力并删去死字段。
5. **存储生命周期清理严格执行“白名单临时目录 + 绝对黑名单权威目录”**：
   - 仅允许清理 `data/checkpoints/`、`data/runtime/` 与 `data/QuoteBak/` 中明确带 TTL 的临时任务目录（严禁触碰 `QuoteBak/cache`、`.cache`、`logs` 与任何 `data/*.db`、`data/research/`、`data/filings/`）。

## Risks / Trade-offs

- `[os.killpg 误杀主进程风险]` → 仅对通过 `start_new_session=True` 独立新建进程组的原生子进程执行 `killpg`，严格断言 `pgid != os.getpgrp()`，配单元测试验证。
- `[修改 requirements.txt 时与用户先前本地版本升级改动冲突]` → 实施前先核对 `git status` 与既有 `akshare`/`curl_cffi` 版本基线，在干净基线上操作，绝不擅自降级核心库版本。
- `[WAL checkpoint 在长查询期间可能返回 busy]` → 日常巡检默认采用非阻塞 `PRAGMA wal_checkpoint(PASSIVE)`，仅记录剩余未 checkpoint 页数并在超阈值时告警，避免打断在线只读查询。

## Migration Plan

1. **Pre-Flight**：确认 Stage 0B 与 Stage 3B 已归档；静态扫描确认 `redis`/`prometheus-client`/`asyncio-throttle` 与 `utils/performance_utils.py` 零生产引用；确认 `nodriver` 24 处调用全部可经 `nodriver_session.py` 汇聚。
2. **分批实施**：
   - Slice 1：`utils/native_runtime_supervisor.py` + `nodriver_session.py` 与 PDF/OCR 监管接入 + 僵尸回收/超时强杀离线测试；
   - Slice 2：`main.py`/`AppRuntime` 单/双进程拓扑校验与 `workers > 1` 拒绝测试 + 双进程部署 Runbook；
   - Slice 3：分层依赖清单整理 + 移除 3 个幽灵依赖 + 清理 `performance_monitoring` 死配置 + 纯 `core` 环境只读 API 烟测；
   - Slice 4：磁盘空间警戒、WAL 非阻塞巡检与过期 `checkpoints/`/`runtime/`/`QuoteBak` 清理服务及临时目录测试。
3. **生产切换 SOP（§6.2）**：在非高峰窗口切换后验证单进程 `full` 与独立 `api` 干跑均正常、`/health` 正常、1 个完整自然日内零僵尸 Chrome/Xvfb 进程且磁盘/WAL 巡检报告正常；异常按红线原子 `git revert`。

## Open Questions

- 无阻塞性待决项；双进程分离部署的正式切换时机由运维按负载情况决定（Stage 4B 完成后亦可随时无缝启用）。
