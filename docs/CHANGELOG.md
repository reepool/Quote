# 更新日志

所有重要的项目更改都将记录在此文件中。

格式基于 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.0.0/)，
并且本项目遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

## [Unreleased] - 2026-11-10 — API 消费语义修复（info 1.2.0，未部署）

- 行情 OHLC/前收/涨跌额复权口径一致，保留原始参考值；`volume` 改为 `volume_raw` 的弃用别名，复权股数使用 `volume_adj`；新增单位、小数收益率及 EOD 时间说明。
- TDX/Tencent 未知换手率返回 null，未知评分保守为 0；停牌/质量过滤实际执行，限定只读接口拒绝未知参数并提供结构化错误。
- 单期财务默认 `view=summary`，完整数据显式 `view=full`；新增稀疏 fields 投影，保留分层 fallback 值，多期默认行为不变。
- HTTP 利率默认最新 100 条倒序，支持稳定分页与日期边界；区分观察日期和真实抓取时间，历史无证据时间保持未知，内部 DCF 读取不截断。
- 相对估值使用一致有效样本集、可选 max_pe/max_pb 和 raw 对照，非有限响应值安全表达；PIT 新增最新可知期之后的质量过滤及分页前 filter_stats。
- 实现 `504ede5d`、复审补修 `523e8c36`；[change 已归档](../openspec/changes/archive/2026-11-10-fix-market-data-api-consumption-semantics/proposal.md)，5 份主规范已同步。详见[迁移文档](api/restful_api.md)与[反馈回复](后端数据问题与改造需求_20261109_回复.md)。本次不代表线上已升级。

## [Unreleased] - 2026-07-12 ⭐ Quote System API 数据能力改进（面向量化平台）

> 对照《Quote System API 数据能力改进需求》落地一批需求，API 版本 `1.0.0 → 1.1.0`；OpenSpec change：`add-quote-api-data-capability-improvements`。

### 新增
- **REQ-04 日 K 契约**：`/quotes/daily` 补全 OpenAPI 200 响应 Schema（`DailyQuotesEnvelopeResponse`，此前为空对象），文档化复权因子公式、停牌行、`pre_close`、单位与 Asia/Shanghai 时区、`adjust` 取值语义。
- **REQ-11.1 分页**：`/quotes/daily` 落实 `limit`/`offset`（稳定 `time` 升序切片，`limit=None` 保持全量），响应新增 `pagination` 元数据。
- **REQ-01.1 退市可得性**：`/quotes/daily` 新增可选 `include_delisted`（默认 false，行为不变）；`/instruments` 透出 `delisted_after`/`delisted_before` 过滤。
- **REQ-01.3 覆盖率**：新增只读端点 `GET /quotes/coverage`（按交易日返回上市证券数 vs 有行情证券数）。
- **REQ-12 交易规格**：`instruments` 新增 `lot_size`/`tick_size` 列（migration 003）；A 股填 `100`/`0.01`，港股 `lot_size` 从官方 board lot 回填、`tick_size` 暂 null。
- **REQ-07.2 行业时点化**：新增只读端点 `GET /research/company/{id}/industry/as-of`（基于 `industry_classification_history` 推导 `effective_date`/`expiry_date` 区间），既有当前态查询不变。
- **REQ-13 无风险利率序列**：新增利率产品专用库 `data/interests.db`（`risk_free_rate_series`/`risk_free_rate_observations`，沿用 financial/valuation 库隔离机制）；新增 `risk_free_rate_sync` 日更任务（周一至周五 `17:30`，中国 10Y 国债收益率，akshare 全量拉取+幂等 upsert，Telegram `/run` 可手工触发，含富文本完成报告）与只读端点 `GET /research/risk-free-rate(/series)`。
- **REQ-03.1 / 07.1 / 09.1 / 09.3 / 06.3 契约澄清**：文档化财务披露口径（单版本 + `data_available_date`，重述覆盖）、行业当前态、估值 as_of 点 PIT 计算与重述 caveat、`batch_id`/`updated_at` 语义。

### 修复
- 港股 `lot_size` 回填曾全部为空：`DataManager._filter_hkex_safe_write_rows` 的字段白名单未放行 `lot_size/tick_size`，即便解析层已产出也在写库前被丢弃；已修复并透传。
- `risk_free_rate_sync` 日志曾误落 `sys.log`：改为在 `utils/logging_manager.py` 的 task 域路由表登记 `research.risk_free_rate_sync`，正确落 `task.log`；进度日志按框架规范输出。

### 暂缓（Non-goals，评估后未纳入本批）
- REQ-02 公司行为明细（生产因子表未存现金分红/送转/配股拆解，需新增采集单独立项）、REQ-05 ST 状态历史、REQ-08 宽基指数历史成分、REQ-10 涨跌停字段、REQ-03.2 财务 vintage（历史修订回溯不可行）、REQ-09.2 前瞻指标 vintage、REQ-01.2 退市股大规模回补、REQ-06.2 全库变更日志、REQ-11.2 Parquet 批量导出。

## [Unreleased] - 2026-04-30

### 新增
- 研究域股东摘要已完成全量本地快照导入和 `paid_high_availability` API gate 开放；全量刷新改为 Telegram 手工触发，常驻调度由每日 `06:30` 的公告驱动增量检查和周六 `12:30` 的 changed-only 周期复核承担。
- 调整非行情日更任务错峰时间：周六数据库备份提前到 `03:30`，申万指数分析后移到工作日 `10:45`，月度完整性检查改为每月 2 日 `11:00`，季度清理改为季度最后一天 `14:30`，以降低同源任务和写库任务重叠风险。
- REST API 文档新增股东快照读取与 readiness 接口说明。

### 变更
- 更新研究域执行文档、实现计划、scheduler 文档和 Telegram 文档，将 `shareholders` 从“默认禁用/待 rollout”调整为“已完成并进入周更维护”。
- `/reload_config` 现在会刷新同进程内 `DataManager` 缓存的 research 配置引用；独立 API 进程仍需重启加载配置。

## [2.4.3] - 2026-04-17 ⭐ 港股复权因子直连化与周维护收口

### 新增
- 🧮 **港股 AkShare 直连因子路径**
  - `AkShareSource` 改用新浪 `stock_hk_daily(adjust="qfq-factor")` 稀疏因子接口构建 HKEX 累积复权因子
  - 新增 `data_sources_config.akshare.hk_adjustment_factors` 配置段，统一管理 `factor_adjust`、`base_date`、`fallback_on_invalid_response` 等算法参数
  - 明确 `None` / `[]` 的主源语义：`None` 允许 fallback，`[]` 表示主源确认无事件

### 变更
- 🔄 **港股因子调度策略**
  - `routing.factor.HKEX.maintenance_sync_enabled` 默认开启，港股因子改由周末 `weekly_data_maintenance` 同步
  - `routing.factor.HKEX.daily_sync_enabled` 继续保持关闭，避免交易日日更被 3000+ 港股扫描拖慢
- 🗓️ **周维护任务配置化增强**
  - `weekly_data_maintenance.parameters` 新增 `sync_adjustment_factors`、`factor_sync_exchanges`、`factor_sync_days_back`
  - 周维护超时预算调整为 `18000` 秒，以覆盖港股因子扫描、数据校验和数据库优化
- 🧹 **周维护执行顺序调整**
  - 改为“前置备份 -> 日志清理 -> 周度因子同步 -> 数据校验 -> 数据库优化”
  - 通用“幽灵/僵尸标的清理”不再作为自动周维护步骤，生命周期写入统一交由交易所主数据治理

### 修复
- 🐛 **港股伪因子生成路径移除**
  - 删除生产路径对原始价/后复权价双下载、OHLC 中位数反推和平台跳跃检测的依赖
  - 港股累积因子不再受东财价格四舍五入噪声影响

## [2.4.0] - 2026-03-30 ⭐ 复权架构迁移

### 新增
- 🧮 **动态复权计算引擎** (`utils/adjustment.py`)
  - `AdjustmentEngine` 纯静态引擎，支持前复权(qfq)和后复权(hfq)
  - `adjust_quotes()` 统一入口，支持日线/周线/月线等多频率数据
  - `AdjustmentFactorProvider` 协议，标准化各数据源因子接口
  - 期货连续合约调整（预留扩展）

- 📦 **复权因子数据表** (`adjustment_factors`)
  - 存储所有品种的除权除息事件和累积因子
  - 57,866 条因子记录覆盖 5,196 只股票（94.5%）
  - 支持 BaoStock / AkShare 双数据源因子获取

- 🔧 **复权因子补全工具** (`scripts/backfill_factors.py`)
  - 断点可恢复的批量因子回填脚本
  - 主源/辅源自动降级机制

- 🛠️ **数据迁移工具** (`scripts/migrate_to_raw.py`)
  - 全量历史数据重下载为非复权原始数据
  - 断点续传支持

### 变更
- 🗄️ **存储模型变更**: 所有 K 线数据统一存储非复权原始价格 (`adjustment_type='none'`)
- 🔀 **复权计算前移**: 从"下载时复权"改为"查询时动态计算"
- 📡 **API 行为变更**: `/quotes/daily` 新增 `adjust` 参数（`qfq`/`hfq`/`none`），默认前复权
- 🔧 **数据源配置**: `AdjustmentConfig` 强制所有数据源使用不复权模式
- 🔄 **缺口修复增强**: `_fill_single_gap()` 补 K 线时同步复权因子

### 修复
- 🐛 **`save_adjustment_factors` Session 错误**: `self.db.get_session()` → `self.get_async_session()`
- 🐛 **`get_adjustment_factors` Session 错误**: 同上，导致 API 复权因子加载静默失败
- 🐛 **`get_latest_cumulative_factor` Session 错误**: 同上
- 🐛 **累积因子查找缺陷**: 非除权日默认返回 1.0 导致复权计算无效，新增 `_lookup_cumulative_factor()` 修复

## [2.3.2] - 2026-03-28

### 新增
- 📥 **指定日期数据补充功能**
  - CLI: `python3 main.py update --target-date 2026-03-27`
  - Telegram: `/backfill 2026-03-27 [交易所...]` 专用补数据命令
  - Telegram: `/run daily_data_update 2026-03-27` 通过 /run 追加日期参数
  - 补数据模式自动跳过等待收盘和交易日检查
  - `/backfill` 支持指定交易所（如 `/backfill 2026-03-27 SSE`）

### 修复
- 🐛 **备用数据源回退失败**
  - 修复 `close_all()` 后全局单例未重置，导致后续任务无法重新初始化数据源工厂
  - 修复 `close_all()` 未清理 `region_to_sources`，导致残留失效的 backup 引用
  - 修复 `data_manager.py` 中 `instrument_type` 未传递，导致指数被当作股票查询
  - 增强 `get_daily_data` 的诊断日志，当 backup 不可用时记录详细原因

## [2.4.2] - 2026-04-09 ⭐ 港股全面深度支持与死股治理

### 新增
- 🌐 **港股 (HKEX) 数据源全面支持**
  - 使用 `AkShare` 获取港股实时与历史日线行情
  - `YFinance` 作为高并发备用数据源，智能处理 `.HK` 后缀映射
  - 支持前复权 (qfq)、后复权 (hfq) 及动态因子计算，自动过滤 0.03 阈值以内的浮点误差

- 🧹 **长效“幽灵股”自动封禁与清理机制**
  - 新增 `cleanup_ghost_instruments` 智能鉴别系统（位于 `database/operations.py`）
  - 每周数据维护任务 (`weekly_data_maintenance`) 将基于配置参数自动隔离超过 14 天毫无交易记录的“退市/停牌死股”
  - 数据存储层实装“防线 C”，免受数据源上游盲目唤醒信号的污染

### 变更
- ⚡ **日更因子同步极其轻量化**
  - 在日更流程中通过 `_batch_sync_adjustment_factors(skip_filter=False)`，仅针对当日产生 `ex_dividend` 的少数品种进行同步更新，大幅缩减查询耗时
- 📅 **交易日历优化**
  - 针对 `holidays` 库的不足，手动注入复活节 (Easter Saturday/Good Friday) 假期的精确补偿计算

### 修复
- 🐛 修复了因请求被雅虎拦截导致的死锁重试无限回退问题，大幅优化全量跑批速度

## [2.4.1] - 2026-04-01

### 新增
- 🔔 **定时任务启动前 Telegram 通知**
  - 调度器自动触发的任务在执行前发送通知
  - 每个任务可通过 `pre_run_notify` 配置开关（`system_health_check` 和 `cache_warm_up` 默认关闭）
  - 通知失败不影响任务正常执行

### 变更
- ⚡ **复权因子同步性能优化**
  - 每日更新 (`update_daily_data`) 和全量下载 (`_download_batch_precise`) 中，复权因子从逐品种串行获取改为日线完成后**批量阶段**同步
  - 新增 `_batch_sync_adjustment_factors()` 统一批量方法，带进度日志
  - 日线循环的 API 调用量从 ~12000 次降至 ~6500 次，避免与日线数据竞争限流窗口
- 📈 **BaoStock 限流提升**: `max_requests_per_hour: 3000 → 6000`
- ⏱️ **每日更新超时放宽**: `max_runtime_seconds: 10800 → 14400`（3h → 4h）

### 修复
- 🐛 **daily_data_update 超时失败**: 复权因子逐品种同步导致 API 调用量翻倍（6468→11666），撞上 3000/h 限流致超时

## [2.3.1] - 2025-01-25

### 新增
- 📄 完整的项目文档体系
  - 创建全面的 CHANGELOG.md 记录版本变更
  - 更新主要 README.md 文档，反映最新功能
  - 完善API文档、配置文档、开发者文档
  - 新增架构文档和故障排除指南

### 变更
- 📊 项目统计更新
  - 代码行数：25,499 → 25,681 (+1,182行)
  - 文件数量：77个文件
  - 修改文件数：29个
  - 项目质量评分：7.3/10 → 8.9/10

### 修复
- 🐛 代码质量修复
  - 修复22个类型标注问题
  - 解决循环依赖问题
  - 修正变量名称错误
  - 优化硬编码值和导入路径
  - 改进性能瓶颈

## [2.3.0] - 2025-01-18 ⭐ 重大更新

### 新增
- ✨ **Telegram任务管理系统**
  - 完整的Telegram机器人界面
  - 智能时间显示（相对时间 + 绝对时间）
  - 任务实时控制（启用/禁用/暂停/恢复）
  - 配置热重载功能
  - 权限管理和访问控制
  - 消息格式化和键盘布局
  - 任务执行历史记录

- 🎯 **时间处理优化**
  - 新增 `utils/date_utils.py` 智能时间格式化
  - 多时区支持（A股、港股、美股）
  - 智能时间显示策略（1小时内、24小时内、7天内、超过7天）
  - 交易日历深度集成
  - 相对时间和绝对时间智能切换

- 🚀 **调度器增强**
  - 完全配置化的任务调度系统
  - 8种内置定时任务
  - 运行时任务状态管理
  - 任务执行历史记录
  - 动态任务配置更新

- 📊 **报告生成系统**
  - 新增 `utils/report/` 模块
  - 支持多种输出格式（控制台、Telegram、API）
  - 智能格式适配器
  - 报告模板和样式管理
  - 数据驱动的报告生成

### 变更
- 🛠️ **架构优化**
  - 模块化设计改进
  - 异步性能提升
  - 错误处理机制完善
  - 依赖注入模式实现
  - 清晰的职责分离

- 🏗️ **项目结构优化**
  - 更清晰的模块组织
  - 统一的配置管理机制
  - 改进的日志系统
  - 标准化的错误处理

### 修复
- 🔧 **代码质量提升**
  - 修复类型标注问题
  - 解决循环依赖
  - 优化导入路径
  - 改进变量命名
  - 添加返回类型标注

## [2.2.0] - 2025-01-14

### 新增
- ✨ **数据库自动备份任务** (`database_backup`)
  - 每周六06:00自动执行
  - 支持自定义备份路径和保留策略
  - Telegram通知集成
  - 智能备份文件清理
  - 备份完整性验证

- 🎯 **数据缺口检测功能**
  - 自动识别数据缺失
  - 智能缺口修复策略
  - 详细缺口报告生成
  - 支持多种严重程度级别
  - 批量修复功能

- 📱 **交互式下载模式**
  - 命令行交互式选择
  - 智能选项推荐
  - 实时进度反馈
  - 错误处理和恢复

- 🌐 **市场预设组合**
  - a_shares: 中国A股市场 (SSE, SZSE, BSE)
  - hk_stocks: 香港股市 (HKEX)
  - us_stocks: 美国股市 (NASDAQ, NYSE)
  - mainland: 中国大陆市场
  - overseas: 海外市场
  - chinese: 中文市场（含港股）
  - global: 全球市场

### 变更
- 🎯 **核心改进**
  - 统一的配置管理机制
  - 增强的调度器任务系统
  - 改进的错误处理和通知
  - 优化的数据库操作
  - 更好的内存管理

- 📊 **数据质量提升**
  - 实时数据质量评分
  - 完整性检查机制
  - 异常数据检测
  - 自动数据验证

### 修复
- 🔧 **稳定性改进**
  - 修复内存泄漏问题
  - 改进异常捕获
  - 优化数据库连接管理
  - 增强错误恢复机制

## [2.1.0] - 2024-12-11

### 新增
- ✨ **指定日期范围下载**
  - 支持精确的开始日期和结束日期
  - 灵活的部分范围指定（仅开始日期或仅结束日期）
  - 标准YYYY-MM-DD日期格式
  - 优先级处理（直接指定日期范围 > 年份参数）

- 🎯 **智能交易日历选择策略**
  - 根据下载场景自动选择合适的交易日历获取方式
  - 优化交易日判断逻辑
  - 优先使用交易日历表
  - 支持多市场交易日历

### 变更
- 🛠️ **续传逻辑优化**
  - 修复续传逻辑中的批次计算错误
  - 改进断点续传机制
  - 优化进度跟踪
  - 增强错误恢复

- 📊 **性能优化**
  - 优化数据库查询
  - 改进批量处理逻辑
  - 减少重复计算
  - 提升下载效率

### 修复
- 🐛 **关键bug修复**
  - 修复日期范围计算错误
  - 解决续传模式下的逻辑问题
  - 修复交易日历判断错误
  - 改进错误处理机制

## [2.0.0] - 2024-12-10

### 新增
- 🎉 **统一限流机制**
  - BaoStock 和 AkShare 统一限流策略
  - 多维度限流（分钟/小时/日）
  - 自适应限流控制
  - 智能错误恢复

- 📈 **数据库结构优化**
  - 现代化SQLAlchemy 2.0 ORM
  - 优化表结构和索引
  - 提升查询性能
  - 支持异步操作

- 🛡️ **增强的错误处理**
  - 智能重试机制
  - 故障自愈能力
  - 详细的错误日志
  - 分级错误处理

- 📊 **数据质量评分系统**
  - 实时数据质量评估
  - 完整性检查机制
  - 异常数据标识
  - 质量趋势分析

- 🚀 **一次性下载模式**
  - 支持 `download_chunk_days=0` 一次性下载
  - 灵活的分块策略
  - 智能内存管理
  - 进度跟踪

### 变更
- 🗑️ **代码清理**
  - 移除冗余的 `_download_exchange_continuous` 方法
  - 统一代码风格
  - 优化函数结构
  - 改进命名规范

### 修复
- 🔧 **稳定性改进**
  - 修复内存泄漏
  - 改进异常处理
  - 优化资源管理
  - 增强系统稳定性

## [1.0.0] - 2024-11-01

### 新增
- 🎯 **初始版本发布**
  - 多数据源支持（BaoStock、AkShare、Tushare、YFinance）
  - 断点续传功能
  - RESTful API服务
  - 基础任务调度
  - 数据库管理
  - 配置管理
  - 日志系统

- 📊 **基础功能**
  - 金融数据下载
  - 数据存储和管理
  - 基础API接口
  - 简单的任务调度
  - 基本的错误处理

---

## 版本说明

### 版本号格式
本项目使用语义化版本号：`主版本号.次版本号.修订号`

- **主版本号**：不兼容的API修改
- **次版本号**：向下兼容的功能性新增
- **修订号**：向下兼容的问题修正

### 更新类型标识
- ✨ **新增** - 全新功能
- 🎯 **变更** - 现有功能的改进
- 🐛 **修复** - 问题修复
- 🗑️ **移除** - 功能移除
- 🛠️ **重构** - 代码重构
- 📊 **性能** - 性能优化
- 📄 **文档** - 文档更新
- 🔧 **配置** - 配置相关变更

### 重要里程碑
- **v1.0.0** (2024-11-01) - 初始版本发布
- **v2.0.0** (2024-12-10) - 重大架构更新，统一限流
- **v2.1.0** (2024-12-11) - 智能日期范围下载
- **v2.2.0** (2025-01-14) - 备份系统和缺口检测
- **v2.3.0** (2025-01-18) - Telegram管理系统（⭐ 重大更新）

### 技术债务和改进计划
- [ ] 配置文件模块化（config.json 拆分）
- [ ] 更多数据源支持
- [ ] 实时数据流处理
- [ ] 机器学习集成
- [ ] 分布式部署支持
- [ ] 微服务架构迁移

### 贡献指南
贡献代码可参考[开发指南](development/README.md)，问题可在仓库的 [Issues](https://github.com/reepool/Quote/issues) 提交。


---

*最后更新：2026-04-30*
