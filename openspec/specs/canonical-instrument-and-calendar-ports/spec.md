# canonical-instrument-and-calendar-ports Specification

## Purpose
TBD - created by archiving change unify-core-domain-primitives-and-governance-contracts. Update Purpose after archive.
## Requirements
### Requirement: Canonical `InstrumentKey` SHALL be the single source of truth for instrument identity and provider alias rendering
`utils/code_utils.py` MUST expose an immutable `InstrumentKey(symbol, exchange, market)` value object, parser, and provider-specific alias renderers (database canonical key `.SH/.SZ/.BJ/.HK/.US` plus TDX, BaoStock, Tencent, AkShare, Yahoo Finance, and CNInfo codecs). All production domains (`data_sources/`, `research/`, `api/`, `scheduler/`) MUST normalize incoming external codes through this single entrypoint without modifying existing SQLite primary key formats.

#### Scenario: Multi-format inputs normalize to identical canonical database key
- **WHEN** `InstrumentKey.parse()` receives equivalent inputs such as `000001.SZSE`, `000001.SZ`, `sz.000001`, `sz000001` (or `00700.HKEX`, `0700.HK`, `00700.HK`)
- **THEN** all variants resolve to the exact same `InstrumentKey` and render identically to the existing canonical database key (`000001.SZ` / `00700.HK`) and each target provider's wire format

#### Scenario: Malformed or unknown exchange codes fail explicitly
- **WHEN** an invalid or unsupported symbol/exchange string is passed to strict `InstrumentKey.parse()`
- **THEN** the parser raises a structured validation error rather than silently producing a mismatched suffix that causes empty database queries

### Requirement: Unified `CalendarPort` SHALL standardize cross-market calendar queries and remove residual heuristic fallbacks from scheduling and write paths
A narrow `CalendarPort` protocol MUST unify calendar query shape (`get_day_status`, `is_confirmed_open`, `iter_trading_days`) across equity (`utils/equity_trading_calendar.py`), futures, FX, and special-commodity calendar owners while preserving each market's distinct business rules. All scheduling and write execution paths (specifically including `scheduler/tasks.py:5580,5608`) MUST stop falling back to `DateUtils.is_trading_day` public-holiday heuristics; heuristic helpers MAY only be invoked in non-authoritative display or explicitly flagged diagnostic contexts.

#### Scenario: Scheduler task uses `CalendarPort` instead of `DateUtils.is_trading_day`
- **WHEN** `scheduler/tasks.py` evaluates trading-day eligibility for any supported market
- **THEN** it queries the registered `CalendarPort` adapter and propagates three-state (`open`/`closed`/`unknown`) or domain-explicit refusal semantics without calling `DateUtils.is_trading_day`

#### Scenario: Market-specific calendar rules remain isolated behind shared port shape
- **WHEN** equity, futures, FX, and special-commodity services query their respective `CalendarPort` implementations
- **THEN** equity retains strict `equity-trading-calendar-status` three-state Fail-Closed admission, while futures/FX/special-commodity retain their domain-specific holiday and publication-calendar rules behind the unified interface

