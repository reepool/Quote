## Why

当前 Quote 架构治理仍停留在文档软约束：`.github/workflows/test.yml` 仍监听历史分支 `main`/`develop` 而非当前主干 `master`，单测基线存在既有红灯/挂起，且缺少自动化架构适应度门禁，导致仅 2026-12-29 至 12-30 两天合法业务合入中 `database/operations.py` 即无例外登记净增 +441 行并突破 10,000 行大关（10,239 行）。同时仓库仍残留 5 处生产代码 `/tmp` 硬编码、1 处 `utils/tgbot.py:324` 裸 `except:`、根目录 6 个现场 `test_*.py`、空 `CLAUDE.md`、5 个历史 `.worktrees/`，以及 `config/01_log.json` 中 3 个已被 `ARCH-17` 物理删除的 `research.business_profile_*` 悬空 `DEBUG` 配置和 4 个生产模块过度 `DEBUG` 噪音。随着公司画像 Phase 2 年度滚动更新与后续系统重构即将展开，必须第一时间落地 Stage 0A（`ARCH-23` + Stage 0 卫生与日志去噪），在零业务口径变更前提下建立自动化防回弹地基。

## What Changes

- **CI 通道修复与离线快速门禁**（`ARCH-23`）：
  - 将 `.github/workflows/test.yml` 的 `push`/`pull_request` 触发分支与条件由 `main`/`develop` 修正为 `master`，并新增快速离线架构门禁 Job 与 `Makefile` 对应目标（`make check-arch`、`make test-golden`）。
- **当日即全绿的前置缺陷清零**（`ARCH-23` / `ARCH-18` / `ARCH-22` 前置项）：
  - 清零生产代码现存全部 5 处 `/tmp` 硬编码：`data_sources/yfinance_source.py:71`（改为基于 `TMPDIR` / `data/QuoteBak/cache/py-yfinance` 的统一临时缓存路径）及 `research/financial_source_field_mapping.py:230,266,479,502`（消除源码内 `/tmp/quote_*.json` 历史审计路径字面量）；
  - 修复 `utils/tgbot.py:324` 唯一生产裸 `except:` 为显式受控异常捕获。
- **5 项自动化架构适应度门禁（Architecture Fitness Tests）**（`ARCH-23`）：
  - 门禁 1（禁止新增生产→`scripts/` 反向依赖）：静态 AST 扫描全仓生产目录，锁定当前 8 处存量白名单（`data_manager.py:5647,5657,5660,5907`、`research/financial_disclosure_incremental_sync.py:59`、`research/financial_statement_maintenance_repair.py:114,115,456`）只减不增，禁止任何新增 `scripts/`、`tests/`、`openspec/` 导入；
  - 门禁 2（五层依赖方向校验）：禁止领域/仓储/共享原语层反向导入 `api/`、`scheduler/`、`utils/task_manager/`、`main.py`；
  - 门禁 3（核心巨石行数棘轮）：以 `HEAD=b9365521` 水位锁高五大受控文件（`data_manager.py` ≤38,776、`research/storage.py` ≤15,300、`scheduler/tasks.py` ≤14,136、`database/operations.py` ≤10,239、`api/routes.py` ≤5,061），并校验新增生产文件不超过硬线 1,500 行（允许通过显式登记的 §9.2 例外清单按期核销）；
  - 门禁 4（零 `/tmp` 硬编码与零裸 `except:`）：生产代码 AST/正则全仓扫描强制为 0；
  - 门禁 5（冷启动导入预算框架）：引入 `main.py --help` 耗时与重型库导入集合断言测试（Stage 0A 先建立基线测量模式，Stage 0B 达标后切换硬预算拦截）。
- **既有测试基线修复与金融黄金不变量测试集固化**（`ARCH-23`）：
  - 修复既有离线单测基线红灯/挂起（`test_models`、`test_operations`、`test_change_watermarks` 及期货基线 7 项）；
  - 聚合离线金融黄金契约测试集（复权因子含官方参考价与股东收益口径、财务 PIT `available_at`、交易日历三态准入、退市/停牌时点过滤、证券代码规范化），供后续全部重构切片回归复用。
- **Stage 0 仓库卫生与悬空日志清理**（`ARCH-24` Stage 0 部分、`ARCH-28` 日志部分）：
  - 清理根目录 6 个临时测试文件（`test_akshare.py`、`test_data_api.py`、`test_db.py`、`test_db2.py`、`test_env.py`、`test_requests_v8.py`）、0 字节空 `CLAUDE.md` 及已完成的 5 个历史 `.worktrees/` 目录（逐项核查无未合入改动后清理）；
  - 清理 `config/01_log.json` 中 3 个已物理删除模块的悬空配置（`research.business_profile_semantic_extraction`、`research.business_profile_semantic_runtime`、`research.business_profile_async_production`），并将 `Scheduler`、`TaskManager`、`TelegramBot`、`Report` 生产默认日志级别由 `DEBUG` 调整为 `INFO`。

## Capabilities

### New Capabilities

- `architecture-fitness-gates`: 定义 5 项自动化 CI/本地架构适应度门禁（反向依赖拦截、层间依赖校验、受控大文件行数棘轮与 §9.2 例外核销、零 `/tmp` 与零裸 `except:`、冷启动导入预算）及金融黄金不变量离线契约测试集。
- `repository-hygiene-and-logging-baseline`: 定义 Stage 0 仓库根卫生基线（清理根目录现场测试脚本、空 `CLAUDE.md` 与已合并历史 worktree）及 `config/01_log.json` 无悬空死模块、生产默认 `INFO` 级别契约。

### Modified Capabilities

<!-- 无既有 spec 业务需求变更；本变更仅建立自动化质量门禁、修复测试/CI 通道并清理仓库卫生与悬空日志配置。 -->

## Impact

- **总纲绑定**：完整实现 **`ARCH-23`**，以及 **`ARCH-24`**（Stage 0 卫生清理部分）与 **`ARCH-28`**（`config/01_log.json` 悬空 `DEBUG` 与生产降噪部分），对应 `docs/development/system_architecture_refactoring_requirements.md` Stage 0A。
- **前置依赖**：无（全部 12 个重构 OpenSpec 的首个入口变更，建议先于公司画像 Phase 2 编码大规模启动落地）。
- **单巨石写锁影响**：无（不向五大受控核心文件新增任何业务逻辑；仅以只读方式在门禁中锁定其 `HEAD=b9365521` 水位）。
- **受影响文件**：`.github/workflows/test.yml`、`Makefile`、`tests/architecture/`（新增架构门禁测试）、`data_sources/yfinance_source.py`、`research/financial_source_field_mapping.py`、`utils/tgbot.py`、`config/01_log.json`、根目录 6 个 `test_*.py` / `CLAUDE.md` / `.worktrees/*`、既有红灯单测文件。
- **生产不变量**：零调度契约变化、零对外 API 变化、零数据库结构与数据变化、零金融口径变化；保留他人未提交工作区改动（如 `requirements.txt`）。
- **非目标**：不在本变更中改造冷启动装配、拆解核心大文件、拆分依赖清单或修改 `scheduler/monitor.py` 启动 sleep（分别由 Stage 0B 及后续变更承接）。
