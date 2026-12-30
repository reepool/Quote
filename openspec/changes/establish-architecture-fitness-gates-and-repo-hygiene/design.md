## Context

截至 `HEAD=b9365521`（2026-12-30），`ARCH-17` 双代退场使纯生产代码缩减近 10 万行，但五大传统受控巨石仍未拆解，且缺乏自动化门禁导致 `database/operations.py` 在两天业务迭代中无例外登记净增 +441 行并突破 10,000 行。同时 `.github/workflows/test.yml` 仍监听旧分支 `main`/`develop`，根目录残留 6 个 ad-hoc `test_*.py`、空 `CLAUDE.md` 与 5 个已完成 `.worktrees/`，生产代码仍留有 5 处 `/tmp` 硬编码与 1 处 `utils/tgbot.py:324` 裸 `except:`，`config/01_log.json` 仍配置 3 个已删模块的悬空 `DEBUG` 日志。在公司画像 Phase 2 编码与 Stage 0B～Stage 4 重构全面推进前，必须先筑牢零业务风险的自动化防线。

## Goals / Non-Goals

**Goals:**
- 修复 `.github/workflows/test.yml` 监听 `master` 并建立快速离线架构门禁与 `Makefile` 本地入口；
- 清零现存 5 处生产 `/tmp` 硬编码与 1 处 `utils/tgbot.py:324` 裸 `except:`，确保静态门禁上线当日 100% 绿灯；
- 上线 5 项自动化架构适应度测试（反向依赖白名单只减不增、层间依赖方向、五大文件 `b9365521` 行数棘轮 + 新文件 1,500 行硬线、零 `/tmp` & 零裸 `except:`、冷启动测量夹具）；
- 修复既有离线单测基线红灯/挂起并固化金融黄金不变量契约测试集；
- 清理根目录 6 个 `test_*.py`、空 `CLAUDE.md`、5 个历史 `.worktrees/` 及 `config/01_log.json` 3 个悬空 `DEBUG` 配置与生产 `DEBUG` 噪音。

**Non-Goals:**
- 不改造 `main.py`/`DataManager`/`DataSourceFactory`/`ResearchStorageManager` 启动链（归属 Stage 0B `optimize-cold-startup-and-runtime-bootstrap`）；
- 不迁出现存 8 处生产→`scripts/` 导入（本变更仅白名单锁死只减不增，实际迁出归属 Stage 1B `unify-quote-maintenance-chain-and-decouple-scripts`）；
- 不拆分依赖清单或改动 `scheduler/monitor.py`（分别归属 Stage 0B 与 Stage 3C）；
- 不改动任何业务表结构、调度任务或金融口径。

## Decisions

1. **棘轮基准配置采用机器可读 JSON 清单（`tests/architecture/ratchet_baseline.json`）并与 §9.2 同步**：
   - *方案选择*：将五大受控文件水位、8 处 `scripts/` 历史白名单、现存超 1,500 行文件白名单及登记例外收敛至 `tests/architecture/ratchet_baseline.json`，而非散落硬编码在多个测试函数中。
   - *备选对比*：直接解析 Markdown 表格容易因排版波动误报；采用结构化 JSON + 单元测试校验每条例外均包含 `reason`、`owner`、`target_change`、`max_lines`、`sunset_stage`，简洁稳定且易于在后续重构切片完成时单行调低水位。
2. **冷启动门禁采用“两阶段生效”**：
   - *方案选择*：Stage 0A 先落地测量夹具（通过独立子进程采集 `main.py --help` 耗时与 `sys.modules` 重型库集合，输出指标并仅做合理上限烟测），待 Stage 0B 完成后切换为严格硬预算（`<0.5s`、零重型库级联导入）。
   - *备选对比*：在 Stage 0A 直接启用 `<0.5s` 强失败会导致在 Stage 0B 合入前 CI 持续红灯，违背绿灯门禁原则。
3. **`/tmp` 硬编码清零严格遵守 `AGENTS.md` §2.3**：
   - `data_sources/yfinance_source.py:71` 改由 `os.environ.get("TMPDIR")` / 统一 `QuoteBak/cache/py-yfinance` 解析并确保目录存在；
   - `research/financial_source_field_mapping.py:230,266,479,502` 中的 4 处历史审计文件 `/tmp/quote_*.json` 溯源字面量改为相对逻辑标识或注释/文档元信息，不保留可执行 `/tmp/` 路径字符串。
4. **`.worktrees/` 清理前逐一执行 Git 可达性与未提交状态核查**：
   - 逐目录运行 `git -C .worktrees/<name> status --short` 及 `git log master..HEAD` 确认零未合入提交与零未提交改动，再通过 `git worktree remove` + `git worktree prune` 安全移除。

## Risks / Trade-offs

- `[既有红灯单测背后隐藏真实生产边界行为]` → 逐项定位根因（区分测试过期 fixture vs 真实代码缺陷），严禁通过 `@pytest.mark.skip` 或删断言掩盖红灯；如发现真实生产行为问题先记录并确认口径再修复。
- `[CI 依赖安装过重导致 GitHub Actions 跑不完]` → 将 `.github/workflows/test.yml` 拆分为轻量离线 `architecture-gate` job（仅需 core + pytest，分钟级反馈）与既有完整测试矩阵，避免被 GB 级 OCR 依赖拖死门禁。
- `[调低 01_log.json 四个核心模块级别为 INFO 影响排障]` → 保留单模块临时通过配置覆盖切回 `DEBUG` 的能力，并确认现有异常与任务进度日志均在 `INFO`/`WARNING`/`ERROR` 级别完整记录。

## Migration Plan

1. **Pre-Flight**：记录基线 `git status`，核查 `data/QuoteBak` 可写；核查 5 个 `.worktrees/` 无未合入改动。
2. **分批落地**：先修 `/tmp` 与裸 `except:` 及 `01_log.json` → 落地 5 项架构适应度测试与 `ratchet_baseline.json` → 修复既有红灯单测并固化金融黄金契约测试集 → 更新 `.github/workflows/test.yml` 与 `Makefile` → 执行根目录与 `.worktrees/` 卫生清理。
3. **验证与切换**：通过 `scripts/quote_dev_env.sh` 离线运行 `make check-arch` 与 `make test-golden` 确认 100% 绿灯；本变更不涉及生产数据库或核心运行逻辑变动，仅 `01_log.json` 调整于下次平滑重启生效。
4. **回滚策略**：单个原子 `git revert` 即可 `<1 分钟` 完整回退所有配置、测试与 CI 文件改动（已删除的 6 个 ad-hoc 根脚本与空 `CLAUDE.md` 可经 Git 历史完整恢复）。

## Open Questions

- 无阻塞性待决项；`tests/unit/` 既有红灯单测（`test_models`、`test_operations`、`test_change_watermarks`、期货 7 项）的具体报错将在实施 Task 4.1 时按当前 `HEAD` 实测逐一归因修复。
