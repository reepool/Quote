## Why

Quote 的 A 股高速日线主源与 `tdx_xdxr` 审计链路长期依赖 `pytdx 1.72`，但 `pytdx` 上游已于 2020 年归档停更。2026-12-20 通达信服务端降级 `SetupCmd3` 握手导致 `pytdx` 全线中断；虽然方案 A 已通过在 Quote 侧子类化 `CompatibleTdxHqAPI` 临时恢复 68 台节点，但若未来通达信再次调整底层命令族或向 MAC/EX 协议迁移，仅依赖归档库仍存在持续自维护风险。

2026-12-27 实测评估显示，`pytdxdata 1.0.1`（`openbot-coder/pytdxdata`，MIT，Python `>=3.11`，Rust `abi3` wheel，零 Python 三方运行依赖）是目前综合工程质量最高、维护最活跃的现代通达信客户端：
- 2 天内响应修复了 2026-12 `SETUP_CMD3` 毒化问题（v1.0.1），具备 626 条单元测试与字段级核对基线；
- 纯 `asyncio` + 动态连接池 + 多连接并发分页 + 单连接 TCP 流水线（实测 50 只×10 根日线批量 0.486s、20 只 XDXR 并发 0.049s、10 只×1000 根日线 0.442s）；
- 除完整覆盖 A 股（沪/深/北）日线、XDXR、F10、财务快照与板块外，还内置 MAC/EX 通道，覆盖港股、美股、国内期货/期权、分钟/逐笔、板块资金流、专业历史财报包（`gpcw*.zip` 解析）及 `tdxhy.cfg` 行业映射等高价值增量能力。

由于 `pytdxdata` 属于较新的开源项目（2026-08 起步），其长期可持续性仍需通过生产观察期验证。因此本变更按方案 B 将 `pytdxdata` 接入为**独立的新数据源（与已修复的 `pytdx` 中短期并存）**：首期参照 `pytdx` 标准落地 A 股日线与 XDXR 审计闭环，同时在底层划分清晰的共享运行时与符号/口径边界，为后续按需扩展港股/美股、研究侧财务/板块及分钟/逐笔能力做好架构准备，避免日后各模块重复建池或分散耦合上游细节。

## What Changes

- 新增依赖与运行环境适配：
  - `requirements.txt` 锁定 `pytdxdata==1.0.1`（不安装 `pandas`/`polars`/`uvloop` 等可选 extras）；
  - `utils/market_dependency_versions.py` 的 `DEFAULT_MARKET_DEPENDENCIES` 登记 `pytdxdata`（仅只读版本检查，观察期内不加入自动升级列表）；
  - `scripts/dependency_smoke.py` 新增 `pytdxdata` 冒烟用例。
- 新增共享运行时与协议边界层 `data_sources/pytdxdata_client.py`（`PytdxDataRuntime`）：
  - 统一管理 `pytdxdata.TdxData` 的生命周期（`start` / `close` / `health_check` / `reconnect`）、连接池上限、受控缓存目录（`PYPYTDX_DATA_CACHE_DIR`）与日线盘后磁盘缓存开关；
  - 统一维护 Quote canonical `instrument_id` 与 `pytdxdata` 字符串标的的映射规则（首期启用 `SSE`/`SZSE`/`BSE`，预留 `HKEX`/美股/期货等市场前缀扩展点）；
  - 统一封装协议层口径与异常边界（日线精确股数转换、XDXR 单位核验归一化、非法 `year=0` 记录过滤、传输故障与合法空返回分类），并对外暴露受控客户端访问接口，供未来研究侧 Provider 或扩展市场适配器复用同一连接池。
- 新增数据源适配器 `data_sources/pytdxdata_source.py`（`PytdxDataSource(BaseDataSource)`），参照 `TdxSource`（`pytdx`）标准实现首期业务闭环：
  - `get_daily_data` / `get_latest_daily_data` / `get_daily_data_batch`：覆盖 `SSE` / `SZSE` / `BSE` 股票非复权日线（强制 `Adjust.NONE`、`count=` 有界拉取规避日期区间 `year=0` 已知问题、节假日容忍的 `pre_close` 回看、`vol` 按精确股数 `×1` 落库、`turnover=None`）；
  - `get_xdxr_events` / `get_adjustment_factors`：获取 `category=1` 除权除息事件，完成单位归一化后复用既有 `TdxFactorEngine` 进行复权因子审计；
  - `get_instrument_list`：辅助用途（沪/深经 `get_universe` 过滤股票前缀，北交所按协议限制返回 `[]`，不进入主数据权威路由）。
- 工厂、配置与口径登记接线：
  - `data_sources/source_factory.py` 增加 `pytdxdata` 实例创建支持，并修复 `_find_source_by_base_name()` 的前缀碰撞 Bug（避免 `"pytdxdata_a_stock".startswith("pytdx")` 误把 `pytdxdata` 当作 `pytdx` 返回）；
  - `data_sources/__init__.py` 导出 `pytdxdata_client`、`pytdxdata_source`；
  - `data_sources/adjustment_config.py` 新增 `DataSourceAdjustment.PYTDXDATA` 非复权声明；
  - `research/quote_read_semantics.py` 将 `"pytdxdata"` 加入 `MISSING_TURNOVER_SOURCES`；
  - `config/03_data.json` 新增 `data_sources_config.pytdxdata`（默认 `enabled: false`，不改动既有 `pytdx` 主路由与配置）；
  - `docs/configuration/config_file.md` 补充 `pytdxdata` 配置说明。
- **Non-goals（本次不做）**：
  - 不删除、不替换、不修改现有 `pytdx`（`TdxSource`）与 `TdxXdxrClient` 的默认生产主链路；
  - 不在本变更内实现港股/美股日线入库、分钟/逐笔存储表、研究侧 `gpcw`/F10/板块 Provider 或新调度任务（仅通过 `PytdxDataRuntime` 预留清晰扩展边界，后续按垂直切片另立 change 实现）；
  - 不使用 `pytdxdata` 服务端前/后复权（MAC QFQ/HFQ）结果直接入库，也不启用其内建技术指标引擎。

## Capabilities

### New Capabilities

- `pytdxdata-market-data-source`: 定义 `pytdxdata` 作为 Quote 新数据源的业务契约（参照 `pytdx` 标准）——A 股（沪/深/北）非复权日线字段与精确股数口径、`count=` 有界翻页与节假日容忍 `pre_close` 推算、批量流水线隔离、XDXR 除权事件单位归一化与 `TdxFactorEngine` 审计兼容、与现有日更熔断机制对齐的失败诊断语义，以及默认安全并存的配置与工厂接线规则。
- `pytdxdata-client-runtime`: 定义 `pytdxdata` 共享运行时与扩展边界契约——`TdxData` 连接池与受控缓存/测速目录隔离（禁止写入未受控主目录，日线默认禁用过期磁盘缓存）、跨市场标的符号映射框架、已知上游协议缺陷防护（`year=0` 占位记录与北交所清单快速返空）、异常分级语义，以及面向未来港股/美股、分钟/逐笔与研究侧 Provider（F10/`gpcw`/板块/行业）的受控复用接口。

### Modified Capabilities

- None. 现有 `data-source-routing`、`a-share-daily-quote-failure-classification` 与 `pytdx` 相关规范要求不变；`pytdxdata` 作为独立新源以默认关闭的可配置形态并存。

## Impact

- 代码：`data_sources/pytdxdata_client.py`（新增）、`data_sources/pytdxdata_source.py`（新增）、`data_sources/source_factory.py`、`data_sources/__init__.py`、`data_sources/adjustment_config.py`、`research/quote_read_semantics.py`、`utils/market_dependency_versions.py`、`config/03_data.json`、`requirements.txt`、`scripts/dependency_smoke.py`、`docs/configuration/config_file.md`。
- 测试：新增离线单元测试 `tests/unit/test_data_sources/test_pytdxdata_source.py`（覆盖符号映射、精确股数 `vol×1`、XDXR 单位归一化、`pre_close` 回看、`year=0` 过滤、批量隔离、缓存目录隔离、异常分级与工厂注册/禁用）；实盘验收使用受控联网环境交叉对账 `pytdx` / `tencent` / `baostock` 样本并运行 `dependency_smoke.py --package pytdxdata`。
- 架构治理合规：遵循 `docs/development/project_development_governance.md`——`PytdxDataSource` 与 `PytdxDataRuntime` 仅拥有上游协议与源字段语义，canonical 写入 owner 仍归 `DataManager → database/operations.py`；不修改 `data_manager.py`、`research/storage.py`、`scheduler/tasks.py`、`api/routes.py`；不为未来能力提前建设未使用的数据表或平台框架，仅保留轻量的运行时复用边界。
