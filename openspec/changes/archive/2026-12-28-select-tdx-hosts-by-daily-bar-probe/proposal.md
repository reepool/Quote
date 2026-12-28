## Why

A 股日更把 `pytdx` 当作股票日线首选源，但 `TdxIPManager` 只按「TCP 能连 + 品种列表非空 + 延迟最低」选站。2026-09-09 实测：大量 7709 主站握手和 `get_security_list` 都成功，却对 `get_security_bars` / 五档返回空包；Quote 当前短名单里最快的上海电信节点正是这类空日线站。日更因此在每只股票上先空耗通达信，再 fallback 到 BaoStock。问题出在选站标准，不是 pytdx 这个 Python 包本身。需要立刻改选站，否则只要空日线节点仍然延迟最低，已上线的 per-source 熔断也只能跳过 pytdx，无法把它用起来。

## What Changes

- 把 pytdx 主站是否可选的判定从「列表非空」改为「对流动性 A 股日线探针返回至少一根日期和 OHLC 均可解析的 K 线」。同一套判据用于刷新探针、初始化验证和 `health_check`；上海探针空或不可解析时必须尝试深圳备用符号，且不得在深圳已成功后再用上海空结果把节点判死。
- 候选 IP 改为当前 `DEFAULT_HQ_HOSTS` 与已安装 `pytdx.config.hosts.hq_hosts` 按 `ip:port` 去重并集（注意两边数据结构不同：项目名单是 dict，内置名单是 `(name, ip, port)` 元组）。不引入 mootdx / xmtdx / eltdx 云主机名单，不更换行情库。
- 刷新改为并发探测，用单调时钟卡住 **refresh 自身** 的 8 秒硬上限；截止清理计入这 8 秒，不得另加一段操作宽限。截止后取消未启动任务，迟到结果不得写入排名，不得因线程池 `shutdown(wait=True)` 再等完全部探针。每个探针 socket 独立 best-effort 关闭（`shutdown` 失败仍 `close`），清理异常不得覆盖探针结果或阻断 refresh 返回。8 秒不含后续正式连接和 `_sync_test_connection`。
- 只把日线探针成功的节点标为可选；合法空响应、不可解析响应、传输失败、截止未完成必须分开计数。默认 `TdxHq_API(raise_exception=False)` 把异常变成 `None`，探针不得把传输失败记成空日线。
- `needs_refresh()` 必须有生产触发链。刷新互斥锁与排名状态锁分开：网络扫描只占刷新互斥，状态锁只做短暂读写发布。初始化、`_reconnect()`、到期 `get_connection` 都走同一刷新互斥，禁止并行扫描互相覆盖；现有不可重入 `_lock` 不得包住 `refresh()`。线程本地旧连接在下次使用前若已不在最新可选集合中必须淘汰。
- 取消 `180.153.18.170` 硬编码成功兜底。零可选节点时 pytdx 初始化 / 取连接抛出内置 `ConnectionError`（文案含 `无法连接任何服务器`），factory 跳过该源，BaoStock 按现有路由接管。
- 退市股在健康连接上的合法空日线仍不拉黑整站。

## Capabilities

### New Capabilities

- `tdx-daily-host-selection`: pytdx A 股日线主站候选集合、日线探针与分类、并发刷新预算、排名与连接淘汰、健康检查一致性，以及零可选节点时的 `ConnectionError` 失败语义。

### Modified Capabilities

- None. `data-source-routing` 的 `pytdx -> baostock -> akshare` 顺序不变；本 change 只改变 pytdx 内部选哪台 7709 主站。

## Impact

- 代码：`data_sources/tdx_source.py`（`TdxIPManager`、连接池线程本地连接、初始化/健康检查）、`data_sources/source_factory.py`（仅传入既有 pytdx 配置项）、`tests/unit/test_data_sources/test_tdx_source.py`（及必要的 factory 无网络测试）、`docs/configuration/config_file.md`。
- 不改路由表、canonical 水位、BaoStock 配额、数据库 schema、调度 job、对外 API。
- 不新增 Python 依赖，不切换到 mootdx / tdxpy / xmtdx / eltdx。
- 已运行进程需重启后才加载新选站逻辑。
- 单个基准股探针成功不保证全市场每只股票都有日线；逐证券 fallback 和 per-source 熔断保持现状。

### 日线探针耗时评估

耗时不在「日线比列表慢」，而在「串行 × 超时 × 扩大名单」，以及把 socket timeout 误当成整段探针 deadline。

已安装 pytdx 1.72 的 `connect(time_out=0.7)` 只约束 **单次 socket 阻塞**（TCP connect 以及之后每次 send/recv）。一次探针通常还包括三次 `setup` 和最多两次 `get_security_bars`。因此 `ceil(110/16)*0.7 ≈ 4.9s` **不是** refresh 最坏墙钟，也不能用来证明 8 秒够用。8 秒是 refresh 的硬截止，不是从「每探针 0.7 秒」推出来的保证。

| 步骤 | 含义 |
|---|---|
| 空日线站握手 + 一根日线（今晚活站） | 约 60–110 ms，和列表探针同量级 |
| TCP 不可达 | 单次 connect 打满 0.7 s |
| TCP 通但协议读挂起 | 每个后续 recv 都可以再打满 socket timeout；若不做总截止，16 worker 扫约 110 个候选可以远超 8 秒 |
| 当前串行列表探针 | 约 36 候选，不可达为主时约 20–25 s |
| 本 change 的 refresh | 单调时钟 8 秒硬上限，含截止清理；测试允许小幅调度容差，不另加操作宽限 |
| `TdxSource` 初始化 | refresh（≤8 s）+ 连接池正式连接（`connection_timeout_sec`，默认 10 s）+ 验证探针；**初始化总时长允许大于 8 秒** |
| 日更主循环连错空日线站 | 每只股票切节点约 30 s；这才是今晚被拖死的成本 |

结论：必须用 refresh 级单调截止，而不是假设 socket timeout 等于探针总超时。候选限制在 pytdx 自带 HQ 并集（约百级）。refresh 发生在初始化和到期后的明确入口，不是每只股票扫一遍。
