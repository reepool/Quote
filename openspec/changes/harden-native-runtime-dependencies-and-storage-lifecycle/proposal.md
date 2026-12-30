## Why

除代码结构外，Quote 长期稳定运行面临三类容易被忽视的系统级运维与资源隐患：① 原生重型运行时管控不统一：虽然 2026-12-29 沉淀的 `research/document_processing/pdf/native_worker.py`（530 行）已为 5 条业务线提供 PDF 原生进程隔离，但浏览器侧 `nodriver`（24 处）+ `pyvirtualdisplay`/Xvfb（5 处，集中于 `research/providers/nodriver_session.py` 及 CNInfo/DCE 采集）与 GPU `PaddleOCR` 仍缺少全局统一的并发上限、超时强杀、僵尸进程回收与 `data/QuoteBak` 临时 profile 清理机制；② 部署与多进程边界未明：`config/07_api.json` 为 `workers: 1`、`config/00_sys.json` 含 `single_instance` / `persistent_pids`，若运维误增 `workers > 1` 启动 `full` 或 `scheduler` 模式将导致重复调度与内存状态分裂，且缺少官方“单进程 `full` vs 双进程（只读 `api` + 独立 `scheduler`）”分离部署规范与启动校验；③ 依赖与磁盘治理欠账：`requirements.txt` 混装核心、GB 级 `paddlepaddle`/`paddleocr`、浏览器及测试工具，并残留 3 个零引用幽灵依赖（`redis==5.2.1`、`prometheus-client==0.21.1`、`asyncio-throttle==1.0.2`）；`config/01_log.json` 中的 `performance_monitoring` 因 `utils/performance_utils.py` 失效而成为死配置；7 个 SQLite WAL 膨胀、4.44 GB JSON/PDF 资产、`data/checkpoints/`、`data/runtime/` 与备份盘余量缺少自动化容量巡检与回收闭环。本变更（Stage 3C，实现 `ARCH-26` 与 `ARCH-28` 余项收口）补齐这三块关键生产基础设施。

## What Changes

- **统一原生重型运行时监管原语 `NativeRuntimeSupervisor`**（`ARCH-26`）：
  - 直接复用并协同既有 `research/document_processing/pdf/native_worker.py`（保留 `PR_SET_PDEATHSIG` 与进程所有权绑定底座，不重复造轮子）与 `research/providers/nodriver_session.py`；
  - 抽象共享 `utils/native_runtime_supervisor.py`，为 Headed Chrome（`nodriver`）、Xvfb（`pyvirtualdisplay`）、PDFium Worker 与 GPU `PaddleOCR` 提供受配置驱动的全局并发信号量、执行超时强杀、进程组僵尸回收，以及强制落 `data/QuoteBak` 并在退出时自动清理的临时 Chrome profile / 工作目录；
  - 将 CNInfo、DCE 期货与公司画像 OCR/浏览器路径统一接入该监管原语。
- **官方单/双进程部署拓扑契约与多 Worker 启动硬校验**（`ARCH-26`）：
  - 明确支持两种官方部署模式：① 单进程 `main.py full`；② 双进程分离（只读 `main.py api` + 独立 `main.py scheduler`），完善 `config/00_sys.json` PID/锁分离管理；
  - 启动器增加拓扑硬校验：**强制拒绝** `full` 或 `scheduler` 模式以 `workers > 1` 启动（阻断重复调度与状态分裂），仅允许纯无状态只读 `api` 模式在显式配置下使用多 worker；
  - 产出/更新官方双进程分离运维 Runbook。
- **依赖按角色分层与清零 3 个幽灵依赖**（`ARCH-28` 余项）：
  - 在 `pyproject.toml`（或配套分组清单 `requirements-core.txt` / `requirements-ocr.txt` / `requirements-browser.txt` / `requirements-dev.txt`，保持主 `requirements.txt` 清晰对齐兼容）中将依赖按 `core`、`ocr`、`browser`、`dev` 分层，使纯只读 API 与 CI 离线门禁无需安装 GB 级 `paddlepaddle`/`paddleocr` 与浏览器栈；
  - 静态核验零引用后移除 3 个幽灵依赖：`redis`、`prometheus-client`、`asyncio-throttle`。
- **死监控配置收口与磁盘全生命周期容量治理**（`ARCH-28` 余项）：
  - 评估 `utils/performance_utils.py`（383 行）与 `01_log.json` 中 `performance_monitoring` 死配置：无真实生产消费需求则干净下线配置项与冗余未启用模块（如保留慢操作日志则接入真实轻量化实现，彻底消除虚假配置）；
  - 建立周期性生产磁盘与 SQLite 存储容量治理任务/运维能力：对 7 个 SQLite 库执行安全的 WAL `PRAGMA wal_checkpoint(PASSIVE/TRUNCATE)` 监控与受控离线维护提示、自动清理过期 `data/checkpoints/` 与 `data/runtime/` 临时态（绝不触碰权威数据、5,275 家 V3 JSON 与官方年报 PDF）、在在线备份前及日常巡检中校验磁盘剩余空间警戒线并触发 Telegram/日志告警。

## Capabilities

### New Capabilities

- `native-runtime-supervision-and-deployment-topology`: 定义复用于 `pdf/native_worker.py` 与 `nodriver_session.py` 之上的 `NativeRuntimeSupervisor`（Chrome/Xvfb/PDFium/OCR 并发上限、超时强杀、僵尸回收、`QuoteBak` 临时目录自动回收）及单/双进程部署拓扑与多 worker 启动校验契约。
- `layered-dependencies-and-storage-lifecycle`: 定义 `core`/`ocr`/`browser`/`dev` 分层依赖与零幽灵依赖契约、死监控配置清零以及 SQLite WAL/过期运行态目录/备份盘空间警戒全生命周期治理契约。

### Modified Capabilities

<!-- 既有 `shared-pdf-processing` 原生 PDF worker 隔离与 `logging-separation` 保持不变，本变更在此基础上扩展跨浏览器/OCR 的统一监管、部署拓扑保护与依赖/磁盘生命周期治理。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-26`** 与 **`ARCH-28`** 剩余全部范围（连同 Stage 0A/0B 完成 `ARCH-28` 100% 闭环），对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 3C。
- **前置依赖**：`optimize-cold-startup-and-runtime-bootstrap`（Stage 0B）、`introduce-typed-config-and-remove-hardcoded-special-cases`（Stage 3B，通过强类型配置驱动并发上限、磁盘警戒阈值与部署拓扑参数）。
- **单巨石写锁影响**：无（不触碰五大传统核心巨石）。
- **受影响文件**：`utils/native_runtime_supervisor.py`（新增）、`research/providers/nodriver_session.py`、`research/document_processing/pdf/native_worker.py`（接口协同）、`research/document_processing/annual_report_pdf_artifacts.py`、`main.py`（拓扑/worker 校验）、`pyproject.toml` / 分层依赖清单、`requirements.txt`（需核对任务开始前用户既有改动 `akshare`/`curl_cffi` 并严守隔离原则！）、`utils/performance_utils.py`、`config/01_log.json`、`scheduler/database_backup.py`、新增磁盘与 WAL 巡检服务、运维文档 `docs/operations/`。
- **生产不变量**：绝不删除官方年报 PDF、5,275 家 V3 JSON、`company_profile_read_index.sqlite3`、7 个 SQLite 权威业务数据及受保护证据；绝不对运行中的大库（如 77GB `financials.db`）在线自动执行阻塞式 `VACUUM`；保留 `requirements.txt` 中既有核心版本约束。
- **非目标**：不引入外部容器编排（K8s）或分布式监控栈（Prometheus/Grafana）；不重构 API 路由或调度适配器拆分（归属 Stage 4A）。
