# 部署拓扑与多 Worker 运维手册 (Deployment Topology Runbook)

本手册定义 Quote 系统的两种官方部署拓扑、多 Worker 安全红线、PID/锁隔离规则以及安全升级、静默窗口重启与回滚步骤。

相关配置入口：
- 进程与锁配置：`config/00_sys.json`
- API 与 worker 配置：`config/07_api.json`（环境变量覆盖：`QUOTE_API_WORKERS`，兼容旧名 `API_WORKERS`）
- 启动校验入口：`runtime/bootstrap.py` 中的 `validate_deployment_topology(...)`

---

## 1. 官方支持的两种部署拓扑

### 模式一：单进程完整模式 (`single_process_full`)

适用场景：本地开发、单机低并发研究环境，无需水平扩展只读 API。

- 启动命令：
  ```bash
  python main.py full --host 0.0.0.0 --port 8000
  ```
- 硬性约束：
  - **`workers` 必须为 `1`**（启动校验会拦截 `workers > 1` 并立即退出）。
  - 同一进程内运行 APScheduler 调度器、数据写入服务与 FastAPI 服务。
- PID 与锁文件：
  - `log/process.pid`
  - `log/process.lock`
- 互斥关系：
  - 与另一个 `full` 实例互斥；
  - 与双进程模式下的 `scheduler`、`api_server` 互斥，防止意外启动双调度器。

### 模式二：双进程分离模式 (`dual_process_api` + `dual_process_scheduler`)

适用场景：需要稳定后台调度与并发只读 API 查询的生产或准生产环境。

1. **只读 API 进程（无状态，可多 Worker）**：
   ```bash
   # 如需多 worker，仅在此模式开启
   QUOTE_API_WORKERS=2 python main.py api --host 0.0.0.0 --port 8000
   ```
   - 运行模式：`RuntimeMode.API_READONLY`（跳过写入初始化、种子数据与数据源工厂，禁止调度器）。
   - PID 与锁文件：`log/api_server.pid` + `log/api_server.lock`。
   - 允许 `workers >= 1`。

2. **后台调度/写入进程（单 Worker 唯一写入 owner）**：
   ```bash
   QUOTE_API_WORKERS=1 python main.py scheduler
   ```
   - 运行模式：`RuntimeMode.SCHEDULER`（唯一调度器与数据库写入 owner）。
   - PID 与锁文件：`log/scheduler.pid` + `log/scheduler.lock`。
   - **`workers` 必须为 `1`**。

- 互斥关系：
  - `api_server` 与 `scheduler` 使用独立 PID/锁文件，**允许并行运行**；
  - 两个 `scheduler` 实例互斥；
  - 两个 `api_server` 实例互斥；
  - 任一双进程角色与 `full` 模式互斥。

> **注意**：在双进程模式下，如果将 `config/07_api.json` 的 `workers` 改为 `> 1`，启动 `scheduler` 时务必显式传入 `QUOTE_API_WORKERS=1`，否则 `scheduler` 会按安全护栏 fail-fast 拒绝启动。

---

## 2. 多 Worker 硬安全红线（Fail-Fast Guard）

为什么 `full` 与 `scheduler` **严禁** `workers > 1`：

1. **重复调度风险（Duplicate Scheduler）**：每个 worker 进程都会各自初始化 APScheduler，导致同一批定时抓取、日线更新、复权与研究任务并发重复执行，触发限流、重复写入或 SQLite 锁竞争。
2. **内存状态分裂（Split In-Memory State）**：进程内任务锁、监控历史、缓存、`AppRuntime` 注册表、限流计数与 Telegram 会话状态无法跨 worker 共享。
3. **Fail-Fast 行为**：当 `full` 或 `scheduler` 检测到有效 `workers > 1`（无论是来自 `config/07_api.json`、`QUOTE_API_WORKERS` 还是兼容别名 `API_WORKERS`）时，`validate_deployment_topology` 会立即抛出 `ConfigurationError`（`CONFIG_INVALID_TOPOLOGY`），在获取 PID 锁或拉起 Uvicorn/APScheduler 之前中止启动。

**正确做法**：将系统切换为**模式二（双进程分离）**，仅在只读 `python main.py api` 进程中启用 `workers > 1`，保持 `python main.py scheduler` 始终为 `workers=1`。

---

## 3. 安全升级与静默窗口重启流程

1. **预检配置与拓扑**：
   ```bash
   python main.py config-check
   ```
   确认当前 `workers` 设置符合目标模式（`full`/`scheduler` 为 `1`）。
2. **确认静默窗口（Quiet Window）**：
   - 确认当前无关键日终更新、年报批处理或长耗时数据回补任务正在写入数据库。
   - 检查运行中 PID：
     - 单进程：`log/process.pid`
     - 双进程：`log/scheduler.pid`、`log/api_server.pid`
3. **按顺序优雅停止**：
   - 先发 `SIGTERM` 停止 `api_server`（等待连接排空），再发 `SIGTERM` 停止 `scheduler`（或直接停止 `full`）。
   - 等待进程退出并确认对应 `.pid` / `.lock` 文件已释放；如遇异常残留死 PID，下次启动会自动清理陈旧 PID/锁文件。
4. **拉取代码并执行离线校验**：
   - 完成代码更新与依赖核对后，先执行 `python main.py config-check --json`。
5. **按顺序启动**：
   - 先启动 `scheduler`（单 worker 唯一写入 owner），确认健康后再启动 `api`（只读多 worker）；或启动单进程 `full`。

---

## 4. 健康检查 (Health Checks)

- **配置校验**：`python main.py config-check` 返回退出码 `0`。
- **进程与锁核对**：
  - 单进程模式：`log/process.pid` 与 `log/process.lock` 存在且对应 PID 存活；不应同时存在活跃的 `scheduler.pid` / `api_server.pid`。
  - 双进程模式：`log/scheduler.pid` + `log/scheduler.lock` 与 `log/api_server.pid` + `log/api_server.lock` 均对应各自存活 PID；不应同时存在活跃的 `process.pid`。
- **API 存活探针**：`curl -fsS http://127.0.0.1:8000/health`（按实际监听端口调整）。
- **负向自检（可选）**：在维护窗口前验证 `QUOTE_API_WORKERS=2 python main.py scheduler` 会立即以非零退出码拒绝启动并输出本手册路径。

---

## 5. 回滚步骤 (Rollback)

1. 向新版本进程发送 `SIGTERM`，确认 `api_server` 与 `scheduler`（或 `full`）完全退出且无残留 lock/PID 占用。
2. 将代码/配置回退到上一个已知稳定提交与配置快照（确保 `config/07_api.json` 与环境变量中的 `workers` 恢复一致）。
3. 若从双进程回退至单进程 `full`，务必确认 `scheduler.pid`/`scheduler.lock` 与 `api_server.pid`/`api_server.lock` 均无活跃进程且 `workers=1`。
4. 执行 `python main.py config-check` 后重新启动目标拓扑，并复核 §4 健康检查项。
