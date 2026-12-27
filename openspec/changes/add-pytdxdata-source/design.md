## Context

Quote 当前 A 股股票日线路由为 `pytdx → tencent → baostock → akshare`（`BSE` 无 `baostock`），除权除息参考与审计链路依赖 `pytdx`（`TdxSource` 与解耦后的 `TdxXdxrClient`），研究侧 F10/财务快照亦存在 `pytdx` Provider。虽然 `CompatibleTdxHqAPI` 已通过跳过被服务端毒化的 `SetupCmd3` 恢复了 `pytdx 1.72` 的 68 台可用节点，但 `pytdx` 上游已于 2020 年归档停更。

2026-12-27 针对 Quote 运行环境（Linux x86_64、Python 3.11.15、`asyncio` 事件循环）对主流通达信 Python 生态进行了源码审计与实盘基准测试，结论如下：
- `pytdxdata 1.0.1`（`openbot-coder/pytdxdata`，MIT）采用纯 `asyncio` + 内置 Rust `abi3` 核心，零 Python 三方运行依赖，维护活跃（2026-12-22 两天内定位并修复 `SETUP_CMD3` 毒化），支持三套通道（Standard 7709 / MAC 7709 / EX 7727）与跨市场（A 股、港股、美股、国内期货/期权）。
- 实盘基准（50 只覆盖沪/深/科创/创业/北交所的 A 股）：初始化 0.465s；50 只×10 根日线批量流水线 0.486s（102.9 只/s）；10 只×1000 根并发分页 0.442s；20 只 XDXR 并发 0.049s；同时实测 `hk00700`、`usAAPL`、`get_f10`、`get_block_parsed` 均可用。
- 同时确认了两项与 `pytdx` 不同的金融语义口径（`vol` 已为精确股数、`XdxrRecord.fenhong` 已为每股）以及上游年轻仓库的观察期风险。

本设计遵循 `docs/development/project_development_governance.md`：
- 不修改 `data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`api/routes.py`；
- 保持单写入 owner，新增模块仅作为 Provider 与共享运行时边界；
- 按垂直切片首期交付与 `pytdx` 对齐的 A 股日线 + XDXR 审计闭环，同时通过最小且清晰的运行时分层，为后续按需开发港股/美股、分钟/逐笔、研究侧 `gpcw`/F10/板块/行业等能力做好接口与资源复用准备，不提前建设无调用方的平台代码。

## Goals / Non-Goals

**Goals:**
1. 新增独立数据源 `pytdxdata`（`PytdxDataSource(BaseDataSource)`），在 A 股（`SSE`/`SZSE`/`BSE`）非复权日线、最新日线、批量日线、辅助品种列表、XDXR 除权事件与 `TdxFactorEngine` 复权因子审计上与 `pytdx`（`TdxSource`）达到合同对齐。
2. 抽取薄运行时层 `PytdxDataRuntime`（`data_sources/pytdxdata_client.py`），统一管理单一 `TdxData` 实例生命周期、受控缓存/测速目录、跨市场符号映射、上游已知缺陷防护与错误分级，作为未来所有 `pytdxdata` 业务扩展的唯一共享入口。
3. 以默认关闭（`enabled: false`）的方式与现有 `pytdx` 无侵入并存，支持通过配置平滑开启影子对账或备源路由，零成本回滚。
4. 通过离线单元测试与受控实盘交叉对账验证所有金融单位口径，严防成交量 100 倍或分红 10 倍偏差。

**Non-Goals:**
- 不替换、不改动、不下线现有 `pytdx`（`TdxSource` / `TdxXdxrClient` / `research/providers/pytdx_*.py`）。
- 不在本 change 中实现港股/美股入库、分钟/逐笔表结构、研究侧 `gpcw`/F10/板块/行业 Provider 或新调度任务（仅提供共享运行时复用边界与扩展蓝图，待独立业务 change 落地）。
- 不把 `pytdxdata` 的 MAC 服务端复权（QFQ/HFQ）结果或内置技术指标写入 Quote 生产表。
- 不启用 `pytdxdata` 的 `[pandas]` / `[polars]` / `[uvloop]` 可选依赖。

## Decisions

### Decision 1: 两层拆分——共享运行时 `PytdxDataRuntime` 与业务适配器 `PytdxDataSource`
- **选择**：拆为 `data_sources/pytdxdata_client.py`（`PytdxDataRuntime` + 符号映射 + 单位/记录清洗原语）和 `data_sources/pytdxdata_source.py`（`PytdxDataSource(BaseDataSource)`）。
- **原因**：`pytdxdata.TdxData` 内部维护 Standard/MAC/EX 三个异步连接池、测速缓存和并发信号量。未来若研究侧（F10/`gpcw`/行业/板块）、港股/美股日线、分钟/逐笔各自直接 `TdxData()`，会造成连接池重复、缓存路径失控、符号与单位口径分裂。将生命周期、缓存隔离、符号编解码与错误分类收口在极薄的 `PytdxDataRuntime` 中，未来任何新域 Provider 只需注入或从工厂获取同一运行时（`source.runtime` / `runtime.get_client()`）即可复用连接池，而无需修改 `PytdxDataSource` 的日线逻辑。
- **替代方案**：把全部逻辑直接写死在 `PytdxDataSource` 单文件里。放弃原因：后续研究侧（`research/providers/`）若要复用 `pytdxdata` 的 F10、`gpcw` 或 `tdxhy.cfg`，会重演当前 `pytdx_support.py` 与 `tdx_source.py` 分散建连的问题。

### Decision 2: 跨市场符号映射注册表与首期市场门控
- **选择**：在 `pytdxdata_client.py` 中集中维护 Quote canonical `instrument_id` ↔ `pytdxdata` 字符串标的的映射（严格对齐 `pytdxdata.symbols` 源码别名表）：
  - Phase 1 默认启用的市场：`SSE`（`.SH` → `sh`）、`SZSE`（`.SZ` → `sz`）、`BSE`（`.BJ` → `bj`）；
  - 预留且可测试的扩展映射规则（以 `pytdxdata.symbols._EX_ALIASES` 为准）：
    - `HKEX` 主板（`.HK` → `hk`，5 位左侧补零，如 `0700.HK` / `00700.HK` → `hk00700`；未来若覆盖港股创业板需显式路由到 `hk_gem:`）；
    - 美股（`.US` / `.NASDAQ` / `.NYSE` → `us`，如 `AAPL.US` → `usAAPL`）；
    - 国内期货按 `pytdxdata` 实际前缀映射：`cffex:`（中金所）、`shf:`（上期所）、`dl` / `dl_futures:`（大商所）、`zz` / `zz_futures:`（郑商所）、`gz` / `gz_futures:`（广期所）。
  - `PytdxDataSource` 显式维护 `supported_exchanges = ['SSE', 'SZSE', 'BSE']`（按配置受控），Phase 1 拒绝未授权扩展市场进入日线入库链路，防止未核对口径的港美股数据意外落库。
- **原因**：既保证 Phase 1 边界清晰安全，又避免未来扩展港股/美股/期货时各处散落字符串拼接逻辑或写错上游前缀。

### Decision 3: 日线强制不复权、精确股数 `vol×1` 与换手率缺失语义
- **选择**：
  - `get_bars()` 强制传 `adjust=Adjust.NONE`，输出 `factor=1.0`、`adjustment_type="none"`；并在 `data_sources/adjustment_config.py` 新增 `DataSourceAdjustment.PYTDXDATA`。
  - **成交量口径**：2026-12-27 实测证实 `pytdxdata` `KlinePeriod.DAY` 返回的 `bar.vol` 已是精确到零股的**股数**（如 `600000.SH` 为 `40113772.0`、`688981.SH` 为 `34668432.0`、`920002.BJ` 为 `1424316.0`），因此映射为 `volume = int(round(float(bar.vol)))`，**严禁再乘 100**。与 `pytdx`（手级截断 `×100`）跨源对账允许 `< 100` 股的零股余数差，与 `baostock` / `tencent` 科创板精确一致。
  - **换手率与停牌**：`turnover = None`（并将 `"pytdxdata"` 加入 `research/quote_read_semantics.py` 的 `MISSING_TURNOVER_SOURCES`）；`tradestatus = 1 if volume > 0 else 0`。
- **替代方案**：按 100 股向下取整以强行和 `pytdx` 逐股一致。放弃原因：人为截断会丢失真实的零股成交精度，反而偏离交易所与 `baostock` 权威口径。

### Decision 4: `count=` 有界拉取 + 节假日容忍 `pre_close` 回看（规避上游 Issue `#18`）
- **选择**：
  - 不使用 `pytdxdata` 的 `get_bars(..., start_date=..., end_date=...)` 日期区间模式（上游公开 Issue `#18`：遇到 `year=0` 占位记录会抛 `ValueError`）；
  - 统一采用 `count=` 倒推拉取（按 `(end_date - start_date)` 日历天数折算交易日并额外加至少 15 根回看缓冲，遇更早窗口按步长放大或分批拉取，带安全上限），解析时显式丢弃 `year <= 1990` 或非有限 OHLC 的脏记录，按日期去重升序后推导 `pre_close` / `change` / `pct_change`，最后截断回 `[start_date, end_date]`；IPO 首日无更早 bar 时 `pre_close = None`。
- **原因**：`count=` 路径已实测稳定（且走 `pytdxdata` 原生多连接并发分页与批量流水线），同时彻底免疫 `year=0` 占位记录与春节/国庆 11 天长假导致的 `pre_close` 缺失。

### Decision 5: `get_daily_data_batch` 短期流水线加速与单只错误隔离
- **选择**：当批量请求的窗口跨度较短（如日更场景估算 `count <= 60`）且标的数 `>= 2` 时，按 `batch_size` 分块调用 `await td.get_bars(symbol_batch, KlinePeriod.DAY, count=N, adjust=Adjust.NONE)` 利用 `pytdxdata` 多连接 TCP 流水线加速。由于 `td.get_bars(list[str], ...)` 返回的是**扁平 `list[SecurityBar]`**（每条记录携带 `.symbol`），适配层须按 `bar.symbol` 分组回映射至各请求 `instrument_id` 再分别转换；若批量调用抛出异常或请求超长历史窗口，自动降级为逐只调用并捕获单只异常，确保个别退市/异常代码不中断整批。
- **原因**：既兑现 `pytdxdata` 50 只×10 根日线 0.48s 的核心性能优势，又维持与 `BaseDataSource` / `TdxSource` 一致的容错语义。

### Decision 6: XDXR 单位精确归一化并复用 `TdxFactorEngine`
- **选择**：
  - 经源码审计 `pytdxdata/protocol/commands/xdxr.py`（v1.0.1）与 2026-12-27 实盘抓包核实，上游解析规则为：
    - `category == 1`（除权除息）：`fenhong = raw / 10.0`（每股元）、`songzhuangu = raw / 10.0`（每股股）、`peigu = raw / 10.0`（每股股）、`peigujia = raw`（每股元，未缩放）；
    - `category in (11, 12)`（扩缩股）：`suogu = raw`（未除以 10，且 `category == 1` 时恒为 `0.0`）。
  - Quote 的 `TdxSource.get_xdxr_events()` 与 `TdxFactorEngine.calculate_day_factor()` 契约约定 `fenhong`/`songzhuangu`/`peigu` 为**每 10 股**（内部 `÷10`），`peigujia` 为**每股元**。因此在 `pytdxdata_client.py` 中集中实现 `normalize_xdxr_record()`：对 `category == 1` 记录执行 `fenhong * 10.0`、`songzhuangu * 10.0`、`peigu * 10.0`，保持 `peigujia` 与 `suogu` 原值不缩放。
  - `PytdxDataSource.get_adjustment_factors()` 通过薄 `SimpleNamespace` 适配器向现有 `TdxFactorEngine.compute_factors()` 注入归一化后的 XDXR 事件与按需日线收盘价（优先使用 `pre_close_overrides`），不复制复权因子公式，也不修改 `TdxFactorEngine` 对 `pytdx` 的默认 `"tdx_xdxr"` 行为；返回前在 `PytdxDataSource` 侧将每条记录的 `source` 显式改写为 `"pytdxdata_xdxr"` 以区分审计来源。
- **原因**：避免重复维护金融公式，杜绝分红/送转/配股 10 倍偏差，同时不误缩放 `peigujia`/`suogu` 且清晰区分来源。

### Decision 7: 受控缓存/测速目录治理、离线测试隔离与 `source_factory` 前缀防碰撞
- **选择**：
  - `PytdxDataRuntime` 初始化时按配置设置 `PYPYTDX_DATA_CACHE_DIR`（默认生产 `data/runtime/pytdxdata`，开发/测试通过 `scripts/quote_dev_env.sh` 统一指向 `data/QuoteBak/cache/pytdxdata`），绝不写默认 `~/.cache/pytdxdata`；离线单元测试同时支持通过 `PYPYTDX_DATA_DISABLE_PROBE=1` 与 `PYPYTDX_DATA_DISABLE_DECIMAL_SYNC=1` 阻止后台网络探测。
  - 默认 `enable_disk_cache = false`（构造 `TdxData(cache_dir=None, ...)`），仅保留当日主机测速缓存（`hosts-today.json`）加速启动，**不在日线采集链路使用跨请求磁盘 TTL 缓存**，避免盘中未收盘 bar 缓存在磁盘上遮蔽收盘后最终 bar。
  - **修复 `DataSourceFactory._find_source_by_base_name` 前缀碰撞**：当前 `source_factory.py` 使用 `name.startswith(base_name)`，会导致 `"pytdxdata_a_stock".startswith("pytdx")` 为 `True`，一旦 `pytdxdata` 注册而 `pytdx` 未初始化或遍历在后，会错误劫持所有按 `'pytdx'` 查找的调用方（如 `data_manager.py` 的审计/XDXR 回填）。须改为精确基名匹配 `self._source_base_name(source) == base_name`（或 `name == base_name or name.startswith(f"{base_name}_")`）。
- **原因**：符合 `AGENTS.md` §2.3 与 §7 缓存治理规则，保障盘后日更数据新鲜度，并根除新旧两个 TDX 数据源并存时的静默路由劫持风险。

### Decision 8: 面向未来扩展的复用蓝图（预留准备、不提前过度实现）
通过 `PytdxDataRuntime.get_client()` 与集中符号映射，后续各类 `pytdxdata` 能力按需另立独立 change 接入，架构路径统一如下：

| 未来扩展域（独立 change） | 复用的 `PytdxDataRuntime` 能力 | 底层通道 | 独立 change 需新增的业务适配 |
|---|---|---|---|
| **港股（`HKEX`）日线备源** | `get_client()` + `.HK → hk` 5 位补零映射 + `count=` 回看逻辑 | EX (7727) | 核对港股成交量（股 vs 手）、停牌与港股交易日历，更新 `routing.daily.HKEX.stock` |
| **美股日线源** | `get_client()` + `.US → us` 映射 | EX (7727) | 核对美股时区/夏令时与收盘日切 |
| **研究侧 F10 / 财务快照 / `gpcw` 专业财报** | `get_client()` 共享标准池 | Standard (7709) | 在 `research/providers/` 新增 `pytdxdata_*` Provider，复用 `get_f10` / `get_finance` / `get_financial_records_parsed` 并对齐 PIT 公告日语义 |
| **板块 / 行业分类映射** | `get_client()` 共享 Standard + MAC 池 | Standard / MAC | 消费 `get_industry_map()`（`tdxhy.cfg`）、`get_block_parsed()`、`get_boards()` 作为行业/概念辅助映射源 |
| **分钟 K 线 / 逐笔 / 竞价 / 资金流** | `get_client()` 共享 MAC 池 + 并发控制 | MAC (7709) | 独立设计高频表结构、存储策略与盘中增量调度，不污染日线表 |
| **国内期货 / 期权行情补充** | `get_client()` 共享 EX 池 | EX (7727) | 对齐 `11_futures.json` 合约代码与结算价/持仓量字段 |

## Risks / Trade-offs

- **[上游仓库较年轻（2026-08 起步），未来可能调整 API 或停止维护]** → 通过默认关闭并存、严格锁版本（`pytdxdata==1.0.1`）、只依赖稳定统一接口（`get_bars`/`get_xdxr`/`get_universe`）且保留已修复的 `pytdx` 作为当前主源，观察 4–8 周后再决定去留。
- **[内置 Rust 二进制扩展 `_core.abi3.so` 在不同环境或长期运行中可能出现兼容/句柄泄漏]** → 仅在已验证的 Linux x86_64 + Python 3.11 环境锁版部署；`close()` 严格释放连接池与缓存；观察期监控进程 RSS 与打开 socket 数（`lsof` / 健康检查）。
- **[`pytdx` 与 `pytdxdata` 并存时发生名称前缀碰撞]** → 在本 change 同步修复 `DataSourceFactory._find_source_by_base_name()` 为精确基名匹配，并补回归单测；另核实 `database/operations.py:1222` 中 `'pytdx' in source_text` 属于非官方源退市保护，对 `pytdxdata` 同样安全适用。
- **[磁盘缓存开启可能遮蔽收盘后修正数据]** → 默认禁用磁盘数据缓存（`cache_dir=None`），仅在明确只读离线研究场景才允许按配置开启。
- **[上游自动依赖升级误升未验证版本]** → `utils/market_dependency_versions.py` 仅将 `pytdxdata` 列入只读版本巡检列表，观察期内不加入 `auto_upgrade_packages`。

## Migration Plan

1. **阶段 1（合入代码，默认静默）**：合入本 change，在 `config/03_data.json` 中保持 `pytdxdata.enabled = false`，不改变 `routing.daily` 与 `routing.factor`；通过离线单测与受控实盘对账脚本验证口径完全一致。
2. **阶段 2（受控灰度 / 备源观察 4–8 周）**：用户按需将 `pytdxdata.enabled` 设为 `true`，先作为 `routing.daily` 中 `pytdx` 之后的备源或独立对账脚本运行，记录可用率、延迟、内存/FD 稳定性及与 `pytdx`/`baostock` 的日线/XDXR 一致率。
3. **阶段 3（演进决策）**：观察期达标后，可另立 change 将 `pytdxdata` 提为主源并退役 `pytdx`，或按需开启港股/研究/高频扩展；若观察期出现不稳定，只需把 `config/03_data.json` 中 `pytdxdata.enabled` 改回 `false` 即可瞬间零代码回滚。

## Open Questions

1. **灰度启用后的默认路由顺序**：当前 change 默认 `enabled: false` 不改 `routing.daily`；后续实际开启灰度时，是由运维手工在 `03_data.json` 将其插入 `pytdx → pytdxdata → tencent`，还是优先仅跑影子对账脚本，由运维按观察阶段决定。
