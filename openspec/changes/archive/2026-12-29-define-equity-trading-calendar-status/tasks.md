## 1. 日历证据与三态

- [x] 1.1 盘点本任务相关临时产物和现有日历路由；只读核对四个市场的有效日历范围、缺项和可用来源。采集显式休市、半日、截断清单及历史周末样本作为固定测试证据，不提高 BaoStock 请求频率。（只读审计见 `evidence/calendar-readiness-audit-20261228.md`）
- [x] 1.2 在既有日历 owner 实现批量三态解析和来源/原因传递；加入读失败、缺项、来源冲突、时区边界及可靠回退测试，不更改物理表结构。（见 `utils/equity_trading_calendar.py`、`database/operations.py`、`data_sources/source_factory.py`、`tests/unit/test_equity_trading_calendar_status.py`）
- [x] 1.3 在测试库验证显式日期、半日属性及权威更正写入，覆盖主源部分命中后仅补必需缺口、弱来源不能覆盖旧证据、未决冲突跨运行/重启仍被阻断及适用缓存失效。（见 `database/operations.py`、`data_sources/akshare_source.py`、`data_sources/source_factory.py`、`tests/unit/test_equity_trading_calendar_status.py`）

## 2. 日线准入与结果语义

- [x] 2.1 接入定时日更、主备源、历史区间和补缺共用的日期校验；在已有写入 owner 覆盖绕过源工厂的正常采集入口，保留源回退及原有日线质量检查。（见 `data_sources/source_factory.py`、`data_manager.py`、`database/operations.py`）
- [x] 2.2 复用现有日更报告区分休市、未知与开市缺行情；在开市过滤前保留业务目标，并验证未知必要日期不推进适用水位、仅附带未知日期不误阻断、其他市场可独立处理，以及关闭预检也不能放行未知日线。（见 `data_manager.py`、`scheduler/tasks.py`、`tests/unit/test_equity_trading_calendar_status.py`、`tests/unit/test_scheduler_daily_update_integrity.py`）

## 3. 验证与交接

- [x] 3.1 用隔离 SQLite 回放港股 2026-12-24 半日、12-25 休市、缺日历、读取失败、冲突、早期历史缺项和跨市场日期；核对落库日期、原有行、CDC、刷新后的幂等重试，以及半日市不跳过、不提前触发日终采集。（见 `tests/unit/test_equity_trading_calendar_status.py` 11/11 通过）
- [x] 3.2 运行受影响的日历、源路由、日更/补缺、持久化及既有 A 股日更契约回归；只读产出各市场拟启用范围、缺口和部署阻塞项，清理本轮可重建的临时产物。生产启用和历史回填另行授权。（详见 `evidence/calendar-readiness-audit-20261228.md`）
