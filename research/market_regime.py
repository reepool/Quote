"""PIT macro prosperity regime evaluator and A-share ST / price-limit resolver."""

from __future__ import annotations

import sqlite3
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Tuple

from pydantic import BaseModel, ConfigDict, Field

from research.backtest_data.quote_store import BacktestQuoteStore

_CHINEXT_REGISTRATION_DATE = "2020-08-24"
_GROWTH_SERIES_KEYWORDS = ("pmi", "industrial", "gdp", "output", "retail", "export")
_INFLATION_SERIES_KEYWORDS = ("cpi", "ppi", "inflation", "m1", "m2", "tsf", "credit")


class MacroObservation(BaseModel):
    """Single point-in-time macro indicator release with mandatory publication date."""

    model_config = ConfigDict(extra="allow")

    series_id: str = Field(min_length=1)
    period: str = Field(min_length=4)
    value: float
    published_at: Optional[str] = None
    source: Optional[str] = None
    unit: Optional[str] = None
    indicator_type: Optional[Literal["growth", "inflation", "credit", "rate", "other"]] = None


class MacroSeriesSnapshot(BaseModel):
    """Latest PIT value and momentum for one macro indicator series."""

    model_config = ConfigDict(extra="allow")

    series_id: str
    indicator_type: str
    latest_period: str
    latest_value: float
    published_at: Optional[str] = None
    prior_period: Optional[str] = None
    prior_value: Optional[float] = None
    momentum: Optional[float] = None
    signal_direction: Literal["rising", "falling", "flat", "unknown"] = "unknown"
    source: Optional[str] = None
    unit: Optional[str] = None


class MacroRegimeResult(BaseModel):
    """Deterministic PIT macro-regime classification and supporting evidence."""

    model_config = ConfigDict(extra="allow")

    as_of_date: str
    regime: Literal["expansion", "overheating", "stagflation", "recession", "neutral"]
    growth_score: Optional[float] = None
    inflation_score: Optional[float] = None
    excluded_future_observations: int = 0
    excluded_missing_published_at: int = 0
    data_available_cutoff: Optional[str] = None
    snapshots: Dict[str, MacroSeriesSnapshot] = Field(default_factory=dict)
    treasury_yield_10y: Optional[Dict[str, Any]] = None
    yield_curve: Optional[Dict[str, Any]] = None
    warnings: List[str] = Field(default_factory=list)


class PriceLimitResolutionResult(BaseModel):
    """Historical ST state and daily price-limit tradability resolution."""

    model_config = ConfigDict(extra="allow")

    instrument_id: str
    trade_date: str
    as_of_date: str
    status: Literal["success", "unavailable"]
    exchange: Optional[str] = None
    board: Optional[str] = None
    is_st: Optional[bool] = None
    security_state: Optional[str] = None
    pre_close: Optional[float] = None
    limit_ratio: Optional[float] = None
    limit_up: Optional[float] = None
    limit_down: Optional[float] = None
    limit_up_hit: Optional[bool] = None
    limit_down_hit: Optional[bool] = None
    limit_locked: Optional[bool] = None
    rule_id: Optional[str] = None
    availability_quality: str
    warnings: List[str] = Field(default_factory=list)
    evidence: Dict[str, Any] = Field(default_factory=dict)


def _infer_indicator_type(obs: MacroObservation) -> str:
    if obs.indicator_type:
        return obs.indicator_type
    key = obs.series_id.lower()
    if "yield" in key or "bond" in key or "rate" in key:
        return "rate"
    if any(tok in key for tok in _GROWTH_SERIES_KEYWORDS):
        return "growth"
    if "m1" in key or "m2" in key or "tsf" in key or "credit" in key:
        return "credit"
    if any(tok in key for tok in _INFLATION_SERIES_KEYWORDS):
        return "inflation"
    return "other"


def _read_latest_treasury_yield_ro(
    interests_db_path: str | Path,
    as_of_date: str,
) -> Optional[Dict[str, Any]]:
    path = Path(interests_db_path)
    if not path.exists():
        return None
    cutoff = str(as_of_date)[:10]
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        has_table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='risk_free_rate_observations'"
        ).fetchone()
        if not has_table:
            return None
        row = conn.execute(
            """
            SELECT series_id, observation_date, value, source, source_mode, data_as_of
            FROM risk_free_rate_observations
            WHERE observation_date <= ?
              AND revision_id = 'latest'
              AND (lower(series_id) LIKE '%10y%' OR lower(series_id) LIKE '%china%10%')
            ORDER BY observation_date DESC, series_id ASC
            LIMIT 1
            """,
            (cutoff,),
        ).fetchone()
        return dict(row) if row is not None else None
    finally:
        conn.close()


_YIELD_CURVE_SERIES_KEYS: Tuple[Tuple[str, str], ...] = (
    ("treasury_1y", "china_treasury_1y"),
    ("treasury_2y", "china_treasury_2y"),
    ("treasury_3y", "china_treasury_3y"),
    ("treasury_5y", "china_treasury_5y"),
    ("treasury_10y", "china_treasury_10y"),
    ("treasury_30y", "china_treasury_30y"),
    ("aaa_mtn_3y", "china_aaa_mtn_3y"),
    ("aaa_mtn_5y", "china_aaa_mtn_5y"),
)


def _read_yield_curve_ro(
    interests_db_path: str | Path,
    as_of_date: str,
) -> Optional[Dict[str, Any]]:
    path = Path(interests_db_path)
    if not path.exists():
        return None
    cutoff = str(as_of_date)[:10]
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        has_table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='risk_free_rate_observations'"
        ).fetchone()
        if not has_table:
            return None
        tenors: Dict[str, float] = {}
        latest_dates: Dict[str, str] = {}
        for label, series_id in _YIELD_CURVE_SERIES_KEYS:
            row = conn.execute(
                """
                SELECT observation_date, value
                FROM risk_free_rate_observations
                WHERE series_id = ?
                  AND observation_date <= ?
                  AND revision_id = 'latest'
                  AND value IS NOT NULL
                ORDER BY observation_date DESC
                LIMIT 1
                """,
                (series_id, cutoff),
            ).fetchone()
            if row is not None and row["value"] is not None:
                tenors[label] = float(row["value"])
                latest_dates[label] = str(row["observation_date"])[:10]
        if not tenors:
            return None
        spread_10_2 = (
            round(tenors["treasury_10y"] - tenors["treasury_2y"], 4)
            if "treasury_10y" in tenors and "treasury_2y" in tenors
            else None
        )
        spread_10_1 = (
            round(tenors["treasury_10y"] - tenors["treasury_1y"], 4)
            if "treasury_10y" in tenors and "treasury_1y" in tenors
            else None
        )
        credit_spread_5y = (
            round(tenors["aaa_mtn_5y"] - tenors["treasury_5y"], 4)
            if "aaa_mtn_5y" in tenors and "treasury_5y" in tenors
            else None
        )
        return {
            "as_of_date": cutoff,
            "tenors": tenors,
            "observation_dates": latest_dates,
            "term_spread_10y_2y": spread_10_2,
            "term_spread_10y_1y": spread_10_1,
            "credit_spread_aaa_5y": credit_spread_5y,
        }
    finally:
        conn.close()


def _read_macro_observations_ro(
    interests_db_path: str | Path,
    as_of_date: str,
) -> List[MacroObservation]:
    del as_of_date  # Cutoff filtering runs uniformly inside evaluate_macro_regime.
    path = Path(interests_db_path)
    if not path.exists():
        return []
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        has_obs = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='macro_prosperity_observations'"
        ).fetchone()
        has_series = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='macro_prosperity_series'"
        ).fetchone()
        if not has_obs or not has_series:
            return []
        rows = conn.execute(
            """
            SELECT o.series_id, o.period, o.value, o.published_at, o.source,
                   s.unit, s.indicator_type
            FROM macro_prosperity_observations o
            JOIN macro_prosperity_series s ON o.series_id = s.series_id
            WHERE o.revision_id = 'latest'
            ORDER BY o.series_id ASC, o.period ASC
            """
        ).fetchall()
        return [
            MacroObservation(
                series_id=str(row["series_id"]),
                period=str(row["period"]),
                value=float(row["value"]),
                published_at=str(row["published_at"])[:10] if row["published_at"] else None,
                source=str(row["source"]) if row["source"] else None,
                unit=str(row["unit"]) if row["unit"] else None,
                indicator_type=row["indicator_type"],
            )
            for row in rows
            if row["value"] is not None
        ]
    finally:
        conn.close()


def evaluate_macro_regime(
    observations: List[MacroObservation],
    *,
    as_of_date: str,
    research_mode: bool = False,
    interests_db_path: Optional[str | Path] = None,
) -> MacroRegimeResult:
    """Evaluate PIT macro prosperity series and classify growth/inflation quadrant."""
    cutoff = str(as_of_date)[:10]
    warnings: List[str] = []
    source_observations = list(observations or [])
    if not source_observations and interests_db_path is not None:
        try:
            source_observations = _read_macro_observations_ro(interests_db_path, cutoff)
        except sqlite3.Error as exc:
            warnings.append(f"macro_db_read_error:{exc}")

    excluded_future = 0
    excluded_missing_pub = 0
    max_pub_date: Optional[str] = None
    grouped: Dict[str, List[MacroObservation]] = {}

    for obs in source_observations:
        if not obs.published_at:
            if research_mode:
                warnings.append(f"macro_observation_missing_published_at:{obs.series_id}")
            else:
                excluded_missing_pub += 1
                continue
        else:
            pub_str = str(obs.published_at)[:10]
            if pub_str > cutoff:
                excluded_future += 1
                continue
            if max_pub_date is None or pub_str > max_pub_date:
                max_pub_date = pub_str
        grouped.setdefault(obs.series_id, []).append(obs)

    if excluded_missing_pub > 0:
        warnings.append("macro_observation_missing_published_at")
    if excluded_future > 0:
        warnings.append(f"excluded_future_observations:{excluded_future}")

    snapshots: Dict[str, MacroSeriesSnapshot] = {}
    growth_votes: List[float] = []
    inflation_votes: List[float] = []

    for series_id in sorted(grouped):
        rows = sorted(
            grouped[series_id],
            key=lambda r: (str(r.period), str(r.published_at or "")),
        )
        latest = rows[-1]
        prior = rows[-2] if len(rows) >= 2 else None
        ind_type = _infer_indicator_type(latest)
        momentum: Optional[float] = None
        direction: Literal["rising", "falling", "flat", "unknown"] = "unknown"
        if prior is not None:
            momentum = round(float(latest.value) - float(prior.value), 6)
            if momentum > 1e-9:
                direction = "rising"
            elif momentum < -1e-9:
                direction = "falling"
            else:
                direction = "flat"

        snapshots[series_id] = MacroSeriesSnapshot(
            series_id=series_id,
            indicator_type=ind_type,
            latest_period=latest.period,
            latest_value=float(latest.value),
            published_at=latest.published_at,
            prior_period=prior.period if prior is not None else None,
            prior_value=float(prior.value) if prior is not None else None,
            momentum=momentum,
            signal_direction=direction,
            source=latest.source,
            unit=latest.unit,
        )

        # Convert series snapshot to directional vote in {-1.0, 0.0, +1.0}.
        if ind_type == "growth":
            if "pmi" in series_id.lower():
                vote = 1.0 if latest.value >= 50.0 else -1.0
                if momentum is not None:
                    vote = 0.5 * vote + 0.5 * (1.0 if momentum > 0 else (-1.0 if momentum < 0 else 0.0))
                growth_votes.append(vote)
            elif momentum is not None:
                growth_votes.append(1.0 if momentum > 0 else (-1.0 if momentum < 0 else 0.0))
        elif ind_type in {"inflation", "credit"}:
            if momentum is not None:
                inflation_votes.append(1.0 if momentum > 0 else (-1.0 if momentum < 0 else 0.0))

    growth_score = (
        round(sum(growth_votes) / len(growth_votes), 4) if growth_votes else None
    )
    inflation_score = (
        round(sum(inflation_votes) / len(inflation_votes), 4) if inflation_votes else None
    )

    if growth_score is None or inflation_score is None:
        regime: Literal["expansion", "overheating", "stagflation", "recession", "neutral"] = "neutral"
    elif growth_score > 0.0 and inflation_score <= 0.0:
        regime = "expansion"
    elif growth_score > 0.0 and inflation_score > 0.0:
        regime = "overheating"
    elif growth_score <= 0.0 and inflation_score > 0.0:
        regime = "stagflation"
    elif growth_score < 0.0 and inflation_score <= 0.0:
        regime = "recession"
    else:
        regime = "neutral"

    treasury_yield = None
    yield_curve = None
    if interests_db_path is not None:
        try:
            treasury_yield = _read_latest_treasury_yield_ro(interests_db_path, cutoff)
            yield_curve = _read_yield_curve_ro(interests_db_path, cutoff)
        except sqlite3.Error as exc:
            warnings.append(f"interests_db_read_error:{exc}")

    return MacroRegimeResult(
        as_of_date=cutoff,
        regime=regime,
        growth_score=growth_score,
        inflation_score=inflation_score,
        excluded_future_observations=excluded_future,
        excluded_missing_published_at=excluded_missing_pub,
        data_available_cutoff=max_pub_date or cutoff,
        snapshots=snapshots,
        treasury_yield_10y=treasury_yield,
        yield_curve=yield_curve,
        warnings=warnings,
    )


def _normalize_exchange(exchange: Optional[str], instrument_id: str) -> str:
    ex = str(exchange or "").strip().upper()
    if ex in {"SSE", "SH"}:
        return "SSE"
    if ex in {"SZSE", "SZ"}:
        return "SZSE"
    if ex in {"BSE", "BJ"}:
        return "BSE"
    suffix = instrument_id.rsplit(".", 1)[-1].upper() if "." in instrument_id else ""
    if suffix == "SH":
        return "SSE"
    if suffix == "SZ":
        return "SZSE"
    if suffix == "BJ":
        return "BSE"
    return ex or "UNKNOWN"


def _infer_board(
    exchange: str,
    board: Optional[str],
    instrument_id: str,
) -> str:
    raw = str(board or "").strip().upper()
    if raw in {"STAR", "KCB"} or "科创" in raw:
        return "STAR"
    if raw in {"CHINEXT", "CYB"} or "创业" in raw:
        return "CHINEXT"
    if raw in {"BSE", "BEIJING"} or "北交" in raw or exchange == "BSE":
        return "BSE"
    if raw in {"MAIN", "MAIN_BOARD", "SME"} or "主板" in raw or "中小" in raw:
        return "MAIN"
    symbol = instrument_id.split(".", 1)[0]
    if exchange == "SSE" and (symbol.startswith("688") or symbol.startswith("689")):
        return "STAR"
    if exchange == "SZSE" and (symbol.startswith("300") or symbol.startswith("301")):
        return "CHINEXT"
    if symbol.startswith(("92", "83", "87", "43")):
        return "BSE"
    return "MAIN"


def _round_tick_half_up(value: Decimal) -> float:
    return float(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def compute_a_share_price_limits(
    pre_close: float,
    *,
    exchange: Optional[str] = None,
    board: Optional[str] = None,
    is_st: bool = False,
    trade_date: str,
    instrument_id: str = "",
) -> Dict[str, Any]:
    """Compute exact tick-rounded A-share daily price limits via official board rules."""
    if pre_close <= 0.0:
        raise ValueError("pre_close must be positive")
    ex = _normalize_exchange(exchange, instrument_id)
    resolved_board = _infer_board(ex, board, instrument_id)
    tdate = str(trade_date)[:10]

    if resolved_board == "BSE":
        ratio = Decimal("0.30")
        rule_id = "bse_30pct"
    elif resolved_board == "STAR":
        ratio = Decimal("0.20")
        rule_id = "star_20pct"
    elif resolved_board == "CHINEXT" and tdate >= _CHINEXT_REGISTRATION_DATE:
        ratio = Decimal("0.20")
        rule_id = "chinext_reg_20pct"
    elif is_st:
        ratio = Decimal("0.05")
        rule_id = "main_st_5pct"
    else:
        ratio = Decimal("0.10")
        rule_id = "main_10pct"

    base = Decimal(str(pre_close))
    return {
        "exchange": ex,
        "board": resolved_board,
        "is_st": bool(is_st),
        "limit_ratio": float(ratio),
        "limit_up": _round_tick_half_up(base * (Decimal("1") + ratio)),
        "limit_down": _round_tick_half_up(base * (Decimal("1") - ratio)),
        "rule_id": rule_id,
    }


def _evaluate_limit_hits(
    limit_up: Optional[float],
    limit_down: Optional[float],
    ohlc: Optional[Dict[str, Any]],
) -> Tuple[Optional[bool], Optional[bool], Optional[bool]]:
    if not ohlc or limit_up is None or limit_down is None:
        return None, None, None
    close = ohlc.get("close")
    high = ohlc.get("high")
    low = ohlc.get("low")
    if close is None:
        return None, None, None
    eps = 0.005
    close_f = float(close)
    up_hit = close_f >= float(limit_up) - eps
    down_hit = close_f <= float(limit_down) + eps
    locked = False
    if high is not None and low is not None and (up_hit or down_hit):
        locked = abs(float(high) - float(low)) <= eps
    return up_hit, down_hit, locked


def _check_ohlc_price_limit_consistency(
    limit_up: Optional[float],
    limit_down: Optional[float],
    ohlc: Optional[Dict[str, Any]],
    *,
    tolerance: float = 0.005,
) -> Optional[Dict[str, Any]]:
    """Detect realized OHLC bars that violate computed or stored price limits beyond tolerance."""
    if not ohlc or limit_up is None or limit_down is None:
        return None
    lim_up_f = float(limit_up)
    lim_down_f = float(limit_down)
    high = ohlc.get("high")
    low = ohlc.get("low")
    close = ohlc.get("close")
    violations: List[str] = []
    if high is not None and float(high) > lim_up_f * (1.0 + tolerance):
        violations.append(f"high({float(high):.4f})>limit_up({lim_up_f:.4f})")
    if close is not None and float(close) > lim_up_f * (1.0 + tolerance):
        violations.append(f"close({float(close):.4f})>limit_up({lim_up_f:.4f})")
    if low is not None and float(low) > 0 and float(low) < lim_down_f * (1.0 - tolerance):
        violations.append(f"low({float(low):.4f})<limit_down({lim_down_f:.4f})")
    if close is not None and float(close) > 0 and float(close) < lim_down_f * (1.0 - tolerance):
        violations.append(f"close({float(close):.4f})<limit_down({lim_down_f:.4f})")
    if not violations:
        return None
    return {
        "violations": violations,
        "limit_up": lim_up_f,
        "limit_down": lim_down_f,
        "high": float(high) if high is not None else None,
        "low": float(low) if low is not None else None,
        "close": float(close) if close is not None else None,
        "tolerance": tolerance,
    }


def _read_quote_store_tables_and_local_meta(
    quotes_db_path: Path,
    instrument_id: str,
    trade_date: str,
) -> Tuple[set[str], Optional[Dict[str, Any]], Optional[Dict[str, Any]], Optional[float], bool]:
    conn = sqlite3.connect(f"file:{quotes_db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        inst_row = None
        if "instruments" in tables:
            inst_cols = {
                str(r["name"])
                for r in conn.execute("PRAGMA table_info(instruments)").fetchall()
            }
            select_cols = ["instrument_id", "name", "exchange", "market", "is_st", "status"]
            for optional_col in ("updated_at", "listed_date"):
                if optional_col in inst_cols:
                    select_cols.append(optional_col)
            row = conn.execute(
                f"SELECT {', '.join(select_cols)} FROM instruments WHERE instrument_id = ? LIMIT 1",
                (instrument_id,),
            ).fetchone()
            inst_row = dict(row) if row is not None else None
        has_inst_state_intervals = False
        if "security_state_interval_revisions" in tables:
            hit = conn.execute(
                "SELECT 1 FROM security_state_interval_revisions WHERE instrument_id = ? LIMIT 1",
                (instrument_id,),
            ).fetchone()
            has_inst_state_intervals = hit is not None
        ohlc_row = None
        pre_close_val: Optional[float] = None
        if "daily_quotes" in tables:
            q_row = conn.execute(
                "SELECT substr(time, 1, 10) AS trade_date, open, high, low, close, pre_close "
                "FROM daily_quotes WHERE instrument_id = ? AND substr(time, 1, 10) = ? LIMIT 1",
                (instrument_id, trade_date),
            ).fetchone()
            if q_row is not None:
                ohlc_row = dict(q_row)
                if q_row["pre_close"] is not None:
                    pre_close_val = float(q_row["pre_close"])
            if pre_close_val is None:
                prev = conn.execute(
                    "SELECT close FROM daily_quotes "
                    "WHERE instrument_id = ? AND substr(time, 1, 10) < ? "
                    "ORDER BY time DESC LIMIT 1",
                    (instrument_id, trade_date),
                ).fetchone()
                if prev is not None and prev["close"] is not None:
                    pre_close_val = float(prev["close"])
        return tables, inst_row, ohlc_row, pre_close_val, has_inst_state_intervals
    finally:
        conn.close()


def resolve_st_and_price_limits(
    instrument_id: str,
    *,
    trade_date: str,
    as_of_date: Optional[str] = None,
    quotes_db_path: Optional[str | Path] = None,
    pre_close: Optional[float] = None,
    exchange: Optional[str] = None,
    board: Optional[str] = None,
    is_st: Optional[bool] = None,
    ohlc: Optional[Dict[str, Any]] = None,
) -> PriceLimitResolutionResult:
    """Resolve ST state and daily price limits reusing BacktestQuoteStore with rule fallback."""
    tdate = str(trade_date)[:10]
    cutoff_date = str(as_of_date or tdate)[:10]
    if tdate > cutoff_date:
        ex_norm = _normalize_exchange(exchange, instrument_id)
        return PriceLimitResolutionResult(
            instrument_id=instrument_id,
            trade_date=tdate,
            as_of_date=cutoff_date,
            status="unavailable",
            exchange=ex_norm,
            board=_infer_board(ex_norm, board, instrument_id),
            is_st=is_st,
            availability_quality="unavailable",
            warnings=["trade_date_after_as_of_date"],
            evidence={"reason": "trade_date_exceeds_as_of_date"},
        )
    known_at = f"{cutoff_date}T23:59:59+08:00"
    warnings: List[str] = []
    evidence: Dict[str, Any] = {}

    resolved_state: Optional[str] = None
    resolved_st: Optional[bool] = is_st
    resolved_ex: Optional[str] = exchange
    resolved_board: Optional[str] = board
    resolved_pre_close: Optional[float] = pre_close
    resolved_ohlc: Optional[Dict[str, Any]] = ohlc
    auth_limit: Optional[Dict[str, Any]] = None
    auth_state_hit = False
    rejected_unverified_st = False
    st_from_current_master = False
    historical_st_unknown = False
    historical_st_unverified = False

    if quotes_db_path is not None:
        db_path = Path(quotes_db_path)
        if db_path.exists():
            tables, inst_row, local_ohlc, local_pre_close, has_inst_state_intervals = (
                _read_quote_store_tables_and_local_meta(db_path, instrument_id, tdate)
            )
            store = BacktestQuoteStore(db_path)
            if "security_state_interval_revisions" in tables:
                st_res = store.resolve_security_state(
                    instrument_id, effective_date=tdate, known_at=known_at, strict=True
                )
                evidence["security_state_lookup"] = st_res
                if st_res.get("status") == "success":
                    st_state = str(st_res.get("state") or "")
                    st_ev = st_res.get("evidence") if isinstance(st_res.get("evidence"), dict) else {}
                    st_aq = str(st_ev.get("availability_quality") or st_res.get("availability_quality") or "")
                    st_avail = str(st_ev.get("decision_available_at") or st_res.get("decision_available_at") or "")[:10]
                    if (
                        "ST" in st_state.upper()
                        and st_aq in {"local_master_backfilled_not_pit_verified", "current_master_snapshot_only"}
                        and (not st_avail or tdate < st_avail)
                    ):
                        auth_state_hit = False
                        rejected_unverified_st = True
                        warnings.append("unverified_backfilled_st_rejected")
                    else:
                        auth_state_hit = True
                        resolved_state = st_state
                        if resolved_st is None:
                            resolved_st = "ST" in resolved_state.upper()
            if "daily_price_limit_revisions" in tables:
                lim_res = store.resolve_price_limit(
                    instrument_id, trade_date=tdate, known_at=known_at, strict=True
                )
                evidence["price_limit_lookup"] = lim_res
                if lim_res.get("status") == "success":
                    auth_limit = dict(lim_res.get("evidence") or {})
            if inst_row is not None:
                evidence["instrument"] = inst_row
                if resolved_ex is None:
                    resolved_ex = inst_row.get("exchange")
                if resolved_board is None:
                    resolved_board = inst_row.get("market")
                if resolved_st is None:
                    name_upper = str(inst_row.get("name") or "").upper()
                    master_is_st = bool(inst_row.get("is_st")) or ("ST" in name_upper)
                    inst_updated = str(inst_row.get("updated_at") or "")[:10]
                    is_historical_lookup = (
                        tdate < cutoff_date
                        or (bool(inst_updated) and inst_updated > tdate)
                        or has_inst_state_intervals
                        or rejected_unverified_st
                    )
                    if is_historical_lookup:
                        if master_is_st:
                            historical_st_unknown = True
                            warnings.append("historical_st_state_unavailable")
                            warnings.append("current_master_st_not_used_for_historical_date")
                        else:
                            resolved_st = False
                            historical_st_unverified = True
                            warnings.append("historical_st_unverified")
                    else:
                        resolved_st = master_is_st
                        st_from_current_master = True
            if resolved_pre_close is None and local_pre_close is not None:
                resolved_pre_close = local_pre_close
            if resolved_ohlc is None and local_ohlc is not None:
                resolved_ohlc = local_ohlc
        else:
            warnings.append("quotes_db_path_not_found")

    if not auth_state_hit and st_from_current_master:
        warnings.append("st_status_from_current_instrument_master")

    if auth_limit is not None:
        lim_up = auth_limit.get("limit_up")
        lim_down = auth_limit.get("limit_down")
        ref_px = auth_limit.get("reference_price")
        if resolved_pre_close is None and ref_px is not None:
            resolved_pre_close = float(ref_px)
        lim_ratio = auth_limit.get("limit_ratio")
        if (
            lim_ratio is None
            and lim_up is not None
            and resolved_pre_close
            and resolved_pre_close > 0
        ):
            lim_ratio = round(
                (float(lim_up) - float(resolved_pre_close)) / float(resolved_pre_close),
                6,
            )
        rule_id = str(
            auth_limit.get("rule_version")
            or auth_limit.get("rule_id")
            or "authoritative_revision"
        )
        up_hit, down_hit, locked = _evaluate_limit_hits(lim_up, lim_down, resolved_ohlc)
        availability_quality = "authoritative_revision"
        violation = _check_ohlc_price_limit_consistency(lim_up, lim_down, resolved_ohlc)
        if violation is not None:
            warnings.append("ohlc_violates_computed_price_limit")
            availability_quality = "inconsistent_with_ohlc"
            evidence["ohlc_limit_violation"] = violation
        return PriceLimitResolutionResult(
            instrument_id=instrument_id,
            trade_date=tdate,
            as_of_date=cutoff_date,
            status="success",
            exchange=_normalize_exchange(resolved_ex, instrument_id),
            board=_infer_board(
                _normalize_exchange(resolved_ex, instrument_id),
                resolved_board,
                instrument_id,
            ),
            is_st=resolved_st,
            security_state=resolved_state or ("unknown" if historical_st_unknown else ("ST" if resolved_st else "normal")),
            pre_close=resolved_pre_close,
            limit_ratio=float(lim_ratio) if lim_ratio is not None else None,
            limit_up=float(lim_up) if lim_up is not None else None,
            limit_down=float(lim_down) if lim_down is not None else None,
            limit_up_hit=up_hit,
            limit_down_hit=down_hit,
            limit_locked=locked,
            rule_id=rule_id,
            availability_quality=availability_quality,
            warnings=list(dict.fromkeys(warnings)),
            evidence=evidence,
        )

    if historical_st_unknown:
        ex_norm = _normalize_exchange(resolved_ex, instrument_id)
        return PriceLimitResolutionResult(
            instrument_id=instrument_id,
            trade_date=tdate,
            as_of_date=cutoff_date,
            status="unavailable",
            exchange=ex_norm,
            board=_infer_board(ex_norm, resolved_board, instrument_id),
            is_st=None,
            security_state="unknown",
            pre_close=resolved_pre_close,
            availability_quality="historical_st_unknown",
            warnings=list(dict.fromkeys(warnings)),
            evidence=evidence,
        )

    if resolved_pre_close is None or resolved_pre_close <= 0.0:
        warnings.append("pre_close_unavailable")
        return PriceLimitResolutionResult(
            instrument_id=instrument_id,
            trade_date=tdate,
            as_of_date=cutoff_date,
            status="unavailable",
            exchange=_normalize_exchange(resolved_ex, instrument_id),
            board=_infer_board(
                _normalize_exchange(resolved_ex, instrument_id),
                resolved_board,
                instrument_id,
            ),
            is_st=resolved_st,
            security_state=resolved_state,
            availability_quality="unavailable",
            warnings=list(dict.fromkeys(warnings)),
            evidence=evidence,
        )

    computed = compute_a_share_price_limits(
        resolved_pre_close,
        exchange=resolved_ex,
        board=resolved_board,
        is_st=bool(resolved_st),
        trade_date=tdate,
        instrument_id=instrument_id,
    )
    if not auth_state_hit:
        warnings.append("security_state_revision_missing_fallback_used")
    up_hit, down_hit, locked = _evaluate_limit_hits(
        computed["limit_up"], computed["limit_down"], resolved_ohlc
    )
    availability_quality = (
        "rule_fallback_unverified_st"
        if historical_st_unverified
        else "rule_derived_from_local_quotes"
    )
    violation = _check_ohlc_price_limit_consistency(
        computed["limit_up"], computed["limit_down"], resolved_ohlc
    )
    if violation is not None:
        warnings.append("ohlc_violates_computed_price_limit")
        availability_quality = "inconsistent_with_ohlc"
        evidence["ohlc_limit_violation"] = violation
    return PriceLimitResolutionResult(
        instrument_id=instrument_id,
        trade_date=tdate,
        as_of_date=cutoff_date,
        status="success",
        exchange=computed["exchange"],
        board=computed["board"],
        is_st=computed["is_st"],
        security_state=resolved_state or ("ST" if computed["is_st"] else "normal"),
        pre_close=resolved_pre_close,
        limit_ratio=computed["limit_ratio"],
        limit_up=computed["limit_up"],
        limit_down=computed["limit_down"],
        limit_up_hit=up_hit,
        limit_down_hit=down_hit,
        limit_locked=locked,
        rule_id=computed["rule_id"],
        availability_quality=availability_quality,
        warnings=list(dict.fromkeys(warnings)),
        evidence=evidence,
    )


__all__ = [
    "MacroObservation",
    "MacroRegimeResult",
    "MacroSeriesSnapshot",
    "PriceLimitResolutionResult",
    "compute_a_share_price_limits",
    "evaluate_macro_regime",
    "resolve_st_and_price_limits",
]
