"""Local offline backfill for historical ST intervals and derived A-share price limits."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from bisect import bisect_right
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from research.backtest_data.maintenance import BacktestDataMaintenance, _aware_existing
from research.backtest_data.quote_store import BacktestQuoteStore, semantic_hash
from research.market_regime import compute_a_share_price_limits
from utils.date_utils import get_shanghai_time

DERIVED_PRICE_LIMIT_SOURCE_PROFILE = "a_share_board_price_limit.v1"
DERIVED_PRICE_LIMIT_SOURCE = "local_daily_quotes"
DERIVED_PRICE_LIMIT_AVAILABILITY_QUALITY = "rule_derived_from_local_quotes"
SECURITY_INTERVAL_AVAILABILITY_QUALITY = "local_official_announcement_and_master"
_BLOCKED_EVENT_QUALITIES = frozenset(
    {"unresolved", "ambiguous", "conflict", "pending", "unvalidated"}
)


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table_name,),
    ).fetchone()
    return row is not None


def _iso_date_prefix(value: Any) -> Optional[str]:
    text = str(value or "").strip()[:10]
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return text
    return None


def _load_st_intervals_map(
    conn: sqlite3.Connection,
) -> Dict[str, Tuple[List[str], List[Tuple[str, Optional[str], str, str, Optional[str]]]]]:
    """Load latest confirmed security-state intervals keyed by instrument_id."""
    if not _table_exists(conn, "security_state_interval_revisions"):
        return {}
    rows = conn.execute(
        """
        WITH ranked AS (
            SELECT
                instrument_id,
                state,
                valid_from,
                valid_to_exclusive,
                availability_quality,
                decision_available_at,
                status,
                ROW_NUMBER() OVER (
                    PARTITION BY interval_key
                    ORDER BY decision_available_at DESC, interval_revision_id DESC
                ) AS revision_rank
            FROM security_state_interval_revisions
            WHERE status = 'confirmed'
        )
        SELECT instrument_id, valid_from, valid_to_exclusive, state,
               availability_quality, decision_available_at
        FROM ranked
        WHERE revision_rank = 1
        ORDER BY instrument_id, valid_from ASC
        """
    ).fetchall()
    grouped: Dict[str, List[Tuple[str, Optional[str], str, str, Optional[str]]]] = {}
    for row in rows:
        grouped.setdefault(str(row["instrument_id"]), []).append(
            (
                str(row["valid_from"]),
                str(row["valid_to_exclusive"]) if row["valid_to_exclusive"] else None,
                str(row["state"]),
                str(row["availability_quality"] or ""),
                str(row["decision_available_at"])[:10] if row["decision_available_at"] else None,
            )
        )
    return {
        inst_id: ([item[0] for item in items], items)
        for inst_id, items in grouped.items()
    }


_UNVERIFIED_ST_QUALITIES = frozenset(
    {"local_master_backfilled_not_pit_verified", "current_master_snapshot_only"}
)


def _resolve_is_st_for_date(
    instrument_id: str,
    trade_date: str,
    *,
    intervals_map: Mapping[str, Tuple[List[str], List[Tuple[str, Optional[str], str, str, Optional[str]]]]],
    current_obs: Mapping[str, str],
    inst_meta: Mapping[str, Any],
) -> Tuple[bool, str]:
    entry = intervals_map.get(instrument_id)
    if entry is not None:
        starts, items = entry
        idx = bisect_right(starts, trade_date) - 1
        if idx >= 0:
            valid_from, valid_to_excl, state, aq, avail_date = items[idx]
            if valid_from <= trade_date and (valid_to_excl is None or valid_to_excl > trade_date):
                if (
                    "ST" in state.upper()
                    and aq in _UNVERIFIED_ST_QUALITIES
                    and (not avail_date or trade_date < avail_date)
                ):
                    return False, "unverified_st_interval_rejected"
                return ("ST" in state.upper()), "security_state_interval"
    if instrument_id in current_obs:
        return ("ST" in current_obs[instrument_id].upper()), "current_observation"
    name_upper = str(inst_meta.get("name") or "").upper()
    return (bool(inst_meta.get("is_st")) or ("ST" in name_upper)), "instrument_master"


def sync_derived_price_limit_revisions(
    quotes_db_path: str | Path,
    *,
    start_date: str,
    end_date: str,
    instrument_ids: Optional[Sequence[str]] = None,
    exchanges: Sequence[str] = ("SSE", "SZSE", "BSE"),
    dry_run: bool = False,
    max_rows: Optional[int] = None,
    batch_size: int = 5000,
) -> Dict[str, Any]:
    """Compute and persist idempotent tick-rounded A-share daily price limits."""
    path = Path(quotes_db_path)
    if not path.is_file():
        return {
            "stage": "derived_daily_price_limits",
            "status": "unavailable",
            "blockers": ["quotes_database_missing"],
            "considered": 0,
            "inserted": 0,
            "unchanged": 0,
            "network_requests": 0,
        }
    start_iso = str(start_date)[:10]
    end_iso = str(end_date)[:10]
    store = BacktestQuoteStore(path)
    if not dry_run:
        store.initialize()

    conn = sqlite3.connect(str(path), timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=MEMORY")
    try:
        if not _table_exists(conn, "instruments") or not _table_exists(conn, "daily_quotes"):
            return {
                "stage": "derived_daily_price_limits",
                "status": "unavailable",
                "blockers": ["required_quote_tables_missing"],
                "considered": 0,
                "inserted": 0,
                "unchanged": 0,
                "network_requests": 0,
            }

        inst_clauses = ["LOWER(type) = 'stock'"]
        inst_params: List[Any] = []
        if exchanges:
            inst_clauses.append("exchange IN (" + ",".join("?" for _ in exchanges) + ")")
            inst_params.extend(str(ex).upper() for ex in exchanges)
        if instrument_ids:
            inst_clauses.append(
                "instrument_id IN (" + ",".join("?" for _ in instrument_ids) + ")"
            )
            inst_params.extend(str(i) for i in instrument_ids)
        inst_rows = conn.execute(
            "SELECT instrument_id, exchange, market, name, is_st FROM instruments WHERE "
            + " AND ".join(inst_clauses),
            inst_params,
        ).fetchall()
        inst_map = {str(r["instrument_id"]): dict(r) for r in inst_rows}
        if not inst_map:
            return {
                "stage": "derived_daily_price_limits",
                "status": "success",
                "considered": 0,
                "inserted": 0,
                "unchanged": 0,
                "skipped_no_ref_price": 0,
                "network_requests": 0,
            }

        intervals_map = _load_st_intervals_map(conn)
        current_obs: Dict[str, str] = {}
        if _table_exists(conn, "security_state_current_observations"):
            for obs in conn.execute(
                "SELECT instrument_id, state FROM security_state_current_observations"
            ).fetchall():
                current_obs[str(obs["instrument_id"])] = str(obs["state"])

        prior_close_map: Dict[str, float] = {}
        prior_lookup_done: set[str] = set()
        start_dt = date.fromisoformat(start_iso)
        end_exclusive_dt = date.fromisoformat(end_iso) + timedelta(days=1)
        inst_filter_sql = (
            " AND instrument_id IN (" + ",".join("?" for _ in instrument_ids) + ")"
            if instrument_ids
            else ""
        )
        inst_filter_params: List[Any] = (
            [str(i) for i in instrument_ids] if instrument_ids else []
        )

        now_iso = get_shanghai_time().isoformat()
        insert_sql = (
            "INSERT OR IGNORE INTO daily_price_limit_revisions ("
            "revision_id, instrument_id, trade_date, limit_up, limit_down, "
            "reference_price, source_mode, source, source_profile, rule_version, "
            "decision_available_at, availability_quality, inputs_json, quality, "
            "semantic_hash, created_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        considered = 0
        inserted = 0
        unchanged = 0
        skipped_no_ref = 0
        fetched_total = 0
        batch: List[Tuple[Any, ...]] = []

        def _flush() -> None:
            nonlocal inserted, unchanged
            if not batch or dry_run:
                batch.clear()
                return
            before = conn.total_changes
            conn.executemany(insert_sql, batch)
            conn.commit()
            delta = conn.total_changes - before
            inserted += delta
            unchanged += len(batch) - delta
            batch.clear()

        chunk_start = start_dt
        while chunk_start < end_exclusive_dt:
            if max_rows is not None and fetched_total >= int(max_rows):
                break
            chunk_end = min(chunk_start + timedelta(days=14), end_exclusive_dt)
            chunk_params: List[Any] = [
                chunk_start.isoformat(),
                chunk_end.isoformat(),
                *inst_filter_params,
            ]
            sql = (
                "SELECT instrument_id, time, close, pre_close "
                "FROM daily_quotes WHERE time >= ? AND time < ?"
                + inst_filter_sql
                + " ORDER BY time ASC, instrument_id ASC"
            )
            if max_rows is not None:
                sql += " LIMIT ?"
                chunk_params.append(max(0, int(max_rows) - fetched_total))
            cursor = conn.execute(sql, chunk_params)
            chunk_rows = cursor.fetchall()
            cursor.close()
            fetched_total += len(chunk_rows)
            chunk_start = chunk_end

            for row in chunk_rows:
                inst_id = str(row["instrument_id"])
                inst_meta = inst_map.get(inst_id)
                if inst_meta is None:
                    continue
                considered += 1
                trade_date = str(row["time"])[:10]
                pre_close = row["pre_close"]
                if pre_close is not None and float(pre_close) > 0:
                    ref_price = float(pre_close)
                else:
                    if inst_id not in prior_close_map and inst_id not in prior_lookup_done:
                        prior_lookup_done.add(inst_id)
                        prev = conn.execute(
                            "SELECT close FROM daily_quotes "
                            "WHERE instrument_id = ? AND time < ? "
                            "ORDER BY time DESC LIMIT 1",
                            (inst_id, start_iso),
                        ).fetchone()
                        if prev is not None and prev["close"] is not None and float(prev["close"]) > 0:
                            prior_close_map[inst_id] = float(prev["close"])
                    ref_price = prior_close_map.get(inst_id)
                close_val = row["close"]
                if close_val is not None and float(close_val) > 0:
                    prior_close_map[inst_id] = float(close_val)
                if ref_price is None or ref_price <= 0:
                    skipped_no_ref += 1
                    continue

                is_st, st_basis = _resolve_is_st_for_date(
                    inst_id,
                    trade_date,
                    intervals_map=intervals_map,
                    current_obs=current_obs,
                    inst_meta=inst_meta,
                )
                computed = compute_a_share_price_limits(
                    ref_price,
                    exchange=inst_meta.get("exchange"),
                    board=inst_meta.get("market"),
                    is_st=is_st,
                    trade_date=trade_date,
                    instrument_id=inst_id,
                )
                inputs = {
                    "reference_price_basis": "governed_exchange_prior_close",
                    "reference_price": ref_price,
                    "board": computed["board"],
                    "is_st": computed["is_st"],
                    "st_basis": st_basis,
                    "limit_ratio": computed["limit_ratio"],
                }
                available_at = f"{trade_date}T09:15:00+08:00"
                base_payload = {
                    "instrument_id": inst_id,
                    "trade_date": trade_date,
                    "limit_up": computed["limit_up"],
                    "limit_down": computed["limit_down"],
                    "reference_price": ref_price,
                    "source_mode": "derived_rule",
                    "source": DERIVED_PRICE_LIMIT_SOURCE,
                    "source_profile": DERIVED_PRICE_LIMIT_SOURCE_PROFILE,
                    "rule_version": computed["rule_id"],
                    "decision_available_at": available_at,
                    "availability_quality": DERIVED_PRICE_LIMIT_AVAILABILITY_QUALITY,
                    "inputs": inputs,
                    "quality": "derived_rule",
                }
                rev_id = "plr_" + semantic_hash(base_payload)[:24]
                full_payload = {"revision_id": rev_id, **base_payload}
                row_hash = semantic_hash(full_payload)
                batch.append(
                    (
                        rev_id,
                        inst_id,
                        trade_date,
                        computed["limit_up"],
                        computed["limit_down"],
                        ref_price,
                        "derived_rule",
                        DERIVED_PRICE_LIMIT_SOURCE,
                        DERIVED_PRICE_LIMIT_SOURCE_PROFILE,
                        computed["rule_id"],
                        available_at,
                        DERIVED_PRICE_LIMIT_AVAILABILITY_QUALITY,
                        _json(inputs),
                        "derived_rule",
                        row_hash,
                        now_iso,
                    )
                )
                if len(batch) >= max(1, int(batch_size)):
                    _flush()
            _flush()
        _flush()
        return {
            "stage": "derived_daily_price_limits",
            "status": "dry_run" if dry_run else "success",
            "start_date": start_iso,
            "end_date": end_iso,
            "considered": considered,
            "inserted": inserted,
            "unchanged": unchanged,
            "skipped_no_ref_price": skipped_no_ref,
            "would_change": considered - skipped_no_ref if dry_run else 0,
            "network_requests": 0,
        }
    finally:
        conn.close()


def _collect_lifecycle_events_from_research(
    research_db_path: Path,
    *,
    max_rows: int,
) -> List[Dict[str, Any]]:
    """Read ST/delisting/suspension announcements from announcement_audit & official_announcements."""
    if not research_db_path.is_file():
        return []
    rconn = sqlite3.connect(f"file:{research_db_path.resolve()}?mode=ro", uri=True)
    rconn.row_factory = sqlite3.Row
    events: List[Dict[str, Any]] = []
    try:
        rconn.execute("PRAGMA query_only=ON")
        title_filter = (
            "(title LIKE '%风险警示%' OR title LIKE '%终止上市%' "
            "OR title LIKE '%摘牌%' OR title LIKE '%停牌%' OR title LIKE '%复牌%')"
        )
        queries: List[Tuple[str, str, str]] = []
        if _table_exists(rconn, "announcement_audit"):
            queries.append(
                (
                    "announcement_audit",
                    "announcement_audit.lifecycle.v1",
                    "SELECT instrument_id, symbol, exchange, announcement_key, "
                    "source_announcement_id, source, title, published_at, "
                    "updated_at, created_at, raw_payload_json "
                    f"FROM announcement_audit WHERE instrument_id != '' AND published_at IS NOT NULL AND {title_filter} "
                    "ORDER BY published_at ASC LIMIT ?",
                )
            )
        if _table_exists(rconn, "official_announcements"):
            queries.append(
                (
                    "official_announcements",
                    "official_announcements.lifecycle.v1",
                    "SELECT instrument_id, '' AS symbol, exchange, announcement_id AS announcement_key, "
                    "source_announcement_id, source, title, published_at, "
                    "updated_at, created_at, metadata_json AS raw_payload_json "
                    f"FROM official_announcements WHERE instrument_id IS NOT NULL AND instrument_id != '' "
                    f"AND published_at IS NOT NULL AND {title_filter} "
                    "ORDER BY published_at ASC LIMIT ?",
                )
            )
        for table_name, source_profile, sql in queries:
            for srow in rconn.execute(sql, (int(max_rows),)).fetchall():
                row = dict(srow)
                classification = BacktestDataMaintenance._classify_security_announcement(
                    str(row.get("title") or "")
                )
                if classification is None:
                    continue
                event_type, new_state, base_quality = classification
                published_at = _aware_existing(row.get("published_at"))
                available_at = _aware_existing(
                    row.get("updated_at") or row.get("created_at") or published_at
                )
                effective_date, eff_basis = BacktestDataMaintenance._announcement_effective_date(row)
                if effective_date is None:
                    effective_date = published_at[:10]
                    eff_basis = "published_at_fallback"
                    quality = "inferred_from_official_title" if base_quality == "official" else base_quality
                else:
                    quality = base_quality
                material = "|".join(
                    str(v or "")
                    for v in (
                        table_name,
                        row.get("announcement_key"),
                        row.get("instrument_id"),
                        event_type,
                        effective_date,
                    )
                )
                event_id = "ann_" + hashlib.sha256(material.encode("utf-8")).hexdigest()[:24]
                events.append(
                    {
                        "event_id": event_id,
                        "instrument_id": str(row["instrument_id"]),
                        "symbol": row.get("symbol") or str(row["instrument_id"]).split(".", 1)[0],
                        "exchange": row.get("exchange"),
                        "event_type": event_type,
                        "prior_state": None,
                        "new_state": new_state,
                        "effective_date": effective_date,
                        "published_at": published_at,
                        "available_at": available_at,
                        "availability_quality": f"local_{table_name}",
                        "source": str(row.get("source") or "official_announcement"),
                        "source_profile": source_profile,
                        "artifact_hash": None,
                        "quality": quality,
                        "evidence": {
                            "table": table_name,
                            "announcement_key": row.get("announcement_key"),
                            "source_announcement_id": row.get("source_announcement_id"),
                            "title": row.get("title"),
                            "effective_date_basis": eff_basis,
                        },
                    }
                )
    finally:
        rconn.close()
    return events


def _build_intervals_for_instrument(
    inst_row: Mapping[str, Any],
    obs_row: Optional[Mapping[str, Any]],
    inst_events: Sequence[Mapping[str, Any]],
) -> List[Dict[str, Any]]:
    inst_id = str(inst_row["instrument_id"])
    listed_date = _iso_date_prefix(inst_row.get("listed_date"))
    delisted_date = _iso_date_prefix(inst_row.get("delisted_date"))
    obs_at = _aware_existing(
        (obs_row or {}).get("available_at")
        or (obs_row or {}).get("observed_at")
        or inst_row.get("updated_at")
    )
    current_state = (
        str(obs_row["state"])
        if obs_row and obs_row.get("state")
        else BacktestDataMaintenance._instrument_state(inst_row)
    )
    valid_events = sorted(
        (
            e
            for e in inst_events
            if e.get("effective_date")
            and e.get("new_state")
            and str(e.get("quality") or "").lower() not in _BLOCKED_EVENT_QUALITIES
        ),
        key=lambda e: (str(e["effective_date"]), str(e.get("available_at") or ""), str(e["event_id"])),
    )

    segments: List[Tuple[str, Optional[str], str, str, str, str, List[str]]] = []
    if valid_events:
        first_eff = str(valid_events[0]["effective_date"])
        anchor = listed_date if (listed_date and listed_date < first_eff) else first_eff
        if anchor < first_eff:
            first_type = str(valid_events[0].get("event_type") or "")
            init_state = "st" if first_type == "st_removed" else "normal"
            segments.append(
                (anchor, first_eff, init_state, obs_at, "inferred_pre_event_baseline", "medium_master_baseline", [])
            )
        for idx, ev in enumerate(valid_events):
            seg_start = str(ev["effective_date"])
            seg_end = (
                str(valid_events[idx + 1]["effective_date"])
                if idx + 1 < len(valid_events)
                else None
            )
            if seg_end is not None and seg_end <= seg_start:
                continue
            avail = str(ev.get("published_at") or ev.get("available_at") or obs_at)
            segments.append(
                (
                    seg_start,
                    seg_end,
                    str(ev["new_state"]),
                    avail,
                    SECURITY_INTERVAL_AVAILABILITY_QUALITY,
                    "official_event",
                    [str(ev["event_id"])],
                )
            )
    else:
        obs_date = obs_at[:10]
        if current_state == "st":
            # Never project an unverified current ST snapshot backward to listed_date.
            segments.append(
                (obs_date, None, "st", obs_at, "current_master_snapshot_only", "current_snapshot_only", [])
            )
        else:
            anchor = listed_date or obs_date
            if delisted_date and delisted_date > anchor:
                segments.append(
                    (anchor, delisted_date, "normal", obs_at, "local_master_backfilled_not_pit_verified", "medium_master_baseline", [])
                )
                segments.append(
                    (delisted_date, None, "delisted", f"{delisted_date}T09:00:00+08:00", "local_instrument_delisted_date", "high_exchange_master", [])
                )
            else:
                segments.append(
                    (anchor, None, current_state, obs_at, "local_master_backfilled_not_pit_verified", "medium_master_baseline", [])
                )

    if delisted_date and segments and segments[-1][2] != "delisted" and segments[-1][0] < delisted_date:
        last_start, _last_end, last_state, last_avail, last_aq, last_conf, last_eids = segments[-1]
        segments[-1] = (last_start, delisted_date, last_state, last_avail, last_aq, last_conf, last_eids)
        segments.append(
            (delisted_date, None, "delisted", f"{delisted_date}T09:00:00+08:00", "local_instrument_delisted_date", "high_exchange_master", [])
        )

    intervals: List[Dict[str, Any]] = []
    for seg_start, seg_end, state, avail, aq, conf, eids in segments:
        interval_key = f"{inst_id}:{seg_start}"
        base = {
            "interval_key": interval_key,
            "instrument_id": inst_id,
            "state": state,
            "valid_from": seg_start,
            "valid_to_exclusive": seg_end,
            "decision_available_at": avail,
            "availability_quality": aq,
            "confidence": conf,
            "status": "confirmed",
            "input_event_ids": eids,
            "evidence": {"source": "regime_backfill.v1", "current_master_state": current_state},
        }
        rev_id = "ssi_" + semantic_hash(base)[:24]
        full = {"interval_revision_id": rev_id, **base}
        intervals.append({**full, "semantic_hash": semantic_hash(full)})
    return intervals


def sync_security_state_intervals(
    quotes_db_path: str | Path,
    research_db_path: Optional[str | Path] = None,
    *,
    exchanges: Sequence[str] = ("SSE", "SZSE", "BSE"),
    dry_run: bool = False,
    max_rows: int = 200000,
) -> Dict[str, Any]:
    """Populate current observations, announcement lifecycle events, and confirmed PIT intervals."""
    qpath = Path(quotes_db_path)
    if not qpath.is_file():
        return {
            "stage": "security_state_intervals",
            "status": "unavailable",
            "blockers": ["quotes_database_missing"],
            "network_requests": 0,
        }

    maintenance = BacktestDataMaintenance(qpath)
    obs_stage = maintenance.sync_security_state_from_instruments(
        exchanges=exchanges,
        dry_run=dry_run,
        max_rows=max_rows,
    )

    events_inserted = 0
    events_unchanged = 0
    events_discovered = 0
    if research_db_path is not None:
        raw_events = _collect_lifecycle_events_from_research(
            Path(research_db_path),
            max_rows=max_rows,
        )
        events_discovered = len(raw_events)
        if not dry_run and raw_events:
            now_iso = get_shanghai_time().isoformat()
            event_rows = []
            for ev in raw_events:
                sh = semantic_hash(ev)
                event_rows.append(
                    (
                        ev["event_id"],
                        ev["instrument_id"],
                        ev["symbol"],
                        ev["exchange"],
                        ev["event_type"],
                        ev["prior_state"],
                        ev["new_state"],
                        ev["effective_date"],
                        ev["published_at"],
                        ev["available_at"],
                        ev["availability_quality"],
                        ev["source"],
                        ev["source_profile"],
                        ev["artifact_hash"],
                        ev["quality"],
                        _json(ev["evidence"]),
                        sh,
                        now_iso,
                    )
                )
            with maintenance.store.connection() as conn:
                before = conn.total_changes
                conn.executemany(
                    "INSERT OR IGNORE INTO security_state_events ("
                    "event_id, instrument_id, symbol, exchange, event_type, "
                    "prior_state, new_state, effective_date, published_at, "
                    "available_at, availability_quality, source, source_profile, "
                    "artifact_hash, quality, evidence_json, semantic_hash, created_at"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    event_rows,
                )
                conn.commit()
                events_inserted = conn.total_changes - before
                events_unchanged = len(event_rows) - events_inserted

    intervals_inserted = 0
    intervals_unchanged = 0
    with maintenance.store.connection() as conn:
        if not _table_exists(conn, "instruments"):
            return {
                "stage": "security_state_intervals",
                "status": "unavailable",
                "blockers": ["instruments_table_missing"],
                "network_requests": 0,
            }
        clauses = ["LOWER(type) = 'stock'"]
        params: List[Any] = []
        if exchanges:
            clauses.append("exchange IN (" + ",".join("?" for _ in exchanges) + ")")
            params.extend(str(ex).upper() for ex in exchanges)
        inst_rows = conn.execute(
            "SELECT instrument_id, name, exchange, status, is_active, is_st, "
            "trading_status, listed_date, delisted_date, updated_at "
            "FROM instruments WHERE " + " AND ".join(clauses) + " ORDER BY instrument_id LIMIT ?",
            [*params, int(max_rows)],
        ).fetchall()
        obs_by_inst = {
            str(r["instrument_id"]): dict(r)
            for r in conn.execute("SELECT * FROM security_state_current_observations").fetchall()
        } if _table_exists(conn, "security_state_current_observations") else {}
        events_by_inst: Dict[str, List[Dict[str, Any]]] = {}
        if _table_exists(conn, "security_state_events"):
            for erow in conn.execute("SELECT * FROM security_state_events").fetchall():
                events_by_inst.setdefault(str(erow["instrument_id"]), []).append(dict(erow))

        now_iso = get_shanghai_time().isoformat()
        interval_rows: List[Tuple[Any, ...]] = []
        for srow in inst_rows:
            inst = dict(srow)
            inst_id = str(inst["instrument_id"])
            for iv in _build_intervals_for_instrument(
                inst, obs_by_inst.get(inst_id), events_by_inst.get(inst_id, ())
            ):
                interval_rows.append(
                    (
                        iv["interval_revision_id"],
                        iv["interval_key"],
                        iv["instrument_id"],
                        iv["state"],
                        iv["valid_from"],
                        iv["valid_to_exclusive"],
                        iv["decision_available_at"],
                        iv["availability_quality"],
                        iv["confidence"],
                        iv["status"],
                        _json(iv["input_event_ids"]),
                        _json(iv["evidence"]),
                        iv["semantic_hash"],
                        now_iso,
                    )
                )
        if not dry_run and interval_rows:
            before = conn.total_changes
            conn.executemany(
                "INSERT OR IGNORE INTO security_state_interval_revisions ("
                "interval_revision_id, interval_key, instrument_id, state, "
                "valid_from, valid_to_exclusive, decision_available_at, "
                "availability_quality, confidence, status, input_event_ids_json, "
                "evidence_json, semantic_hash, created_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                interval_rows,
            )
            conn.commit()
            intervals_inserted = conn.total_changes - before
            intervals_unchanged = len(interval_rows) - intervals_inserted

    return {
        "stage": "security_state_intervals",
        "status": "dry_run" if dry_run else "success",
        "observations": obs_stage,
        "events_discovered": events_discovered,
        "events_inserted": events_inserted,
        "events_unchanged": events_unchanged,
        "intervals_computed": len(interval_rows),
        "intervals_inserted": intervals_inserted,
        "intervals_unchanged": intervals_unchanged,
        "network_requests": 0,
    }


def repair_unverified_historical_st_intervals(
    quotes_db_path: str | Path,
    *,
    dry_run: bool = False,
) -> Dict[str, Any]:
    """Clamp unverified IPO-backfilled ST intervals forward to their observation date."""
    qpath = Path(quotes_db_path)
    if not qpath.is_file():
        return {
            "stage": "repair_unverified_historical_st_intervals",
            "status": "unavailable",
            "blockers": ["quotes_database_missing"],
            "matched": 0,
            "updated": 0,
            "skipped_collisions": 0,
        }
    conn = sqlite3.connect(str(qpath), timeout=60.0)
    conn.row_factory = sqlite3.Row
    try:
        if not _table_exists(conn, "security_state_interval_revisions"):
            return {
                "stage": "repair_unverified_historical_st_intervals",
                "status": "unavailable",
                "blockers": ["security_state_interval_revisions_missing"],
                "matched": 0,
                "updated": 0,
                "skipped_collisions": 0,
            }
        rows = conn.execute(
            """
            SELECT interval_revision_id, interval_key, instrument_id, state,
                   valid_from, valid_to_exclusive, decision_available_at,
                   availability_quality, confidence, status,
                   input_event_ids_json, evidence_json
            FROM security_state_interval_revisions
            WHERE state = 'st'
              AND availability_quality = 'local_master_backfilled_not_pit_verified'
              AND decision_available_at IS NOT NULL
              AND length(decision_available_at) >= 10
              AND valid_from < substr(decision_available_at, 1, 10)
            ORDER BY instrument_id ASC, valid_from ASC
            """
        ).fetchall()
        matched = len(rows)
        updated = 0
        skipped_collisions = 0
        sample_changes: List[Dict[str, Any]] = []
        for srow in rows:
            row = dict(srow)
            inst_id = str(row["instrument_id"])
            old_from = str(row["valid_from"])
            new_from = str(row["decision_available_at"])[:10]
            new_key = f"{inst_id}:{new_from}"
            collision = conn.execute(
                """
                SELECT 1 FROM security_state_interval_revisions
                WHERE instrument_id = ?
                  AND valid_from = ?
                  AND interval_revision_id != ?
                LIMIT 1
                """,
                (inst_id, new_from, row["interval_revision_id"]),
            ).fetchone()
            if collision is not None:
                skipped_collisions += 1
                continue
            try:
                input_eids = json.loads(row["input_event_ids_json"] or "[]")
            except json.JSONDecodeError:
                input_eids = []
            try:
                evidence = json.loads(row["evidence_json"] or "{}")
            except json.JSONDecodeError:
                evidence = {}
            if isinstance(evidence, dict):
                evidence["repaired_from_valid_from"] = old_from
                evidence["repaired_from_quality"] = row["availability_quality"]
                evidence["repair_rule"] = "clamp_unverified_st_to_decision_available_at"
            full_payload = {
                "interval_revision_id": row["interval_revision_id"],
                "interval_key": new_key,
                "instrument_id": inst_id,
                "state": row["state"],
                "valid_from": new_from,
                "valid_to_exclusive": row["valid_to_exclusive"],
                "decision_available_at": row["decision_available_at"],
                "availability_quality": "current_master_snapshot_only",
                "confidence": "current_snapshot_only",
                "status": row["status"],
                "input_event_ids": input_eids,
                "evidence": evidence,
            }
            new_hash = semantic_hash(full_payload)
            if len(sample_changes) < 5:
                sample_changes.append(
                    {
                        "instrument_id": inst_id,
                        "old_valid_from": old_from,
                        "new_valid_from": new_from,
                        "old_key": row["interval_key"],
                        "new_key": new_key,
                    }
                )
            if not dry_run:
                conn.execute(
                    """
                    UPDATE security_state_interval_revisions
                    SET valid_from = ?,
                        interval_key = ?,
                        availability_quality = 'current_master_snapshot_only',
                        confidence = 'current_snapshot_only',
                        evidence_json = ?,
                        semantic_hash = ?
                    WHERE interval_revision_id = ?
                    """,
                    (
                        new_from,
                        new_key,
                        _json(evidence),
                        new_hash,
                        row["interval_revision_id"],
                    ),
                )
            updated += 1
        if not dry_run and updated:
            conn.commit()
        remaining = conn.execute(
            """
            SELECT COUNT(*) FROM security_state_interval_revisions
            WHERE state = 'st'
              AND availability_quality = 'local_master_backfilled_not_pit_verified'
              AND decision_available_at IS NOT NULL
              AND length(decision_available_at) >= 10
              AND valid_from < substr(decision_available_at, 1, 10)
            """
        ).fetchone()[0]
        return {
            "stage": "repair_unverified_historical_st_intervals",
            "status": "dry_run" if dry_run else "success",
            "matched": matched,
            "updated": updated,
            "skipped_collisions": skipped_collisions,
            "remaining_polluted": int(remaining),
            "sample_changes": sample_changes,
        }
    finally:
        conn.close()


__all__ = [
    "DERIVED_PRICE_LIMIT_AVAILABILITY_QUALITY",
    "DERIVED_PRICE_LIMIT_SOURCE",
    "DERIVED_PRICE_LIMIT_SOURCE_PROFILE",
    "SECURITY_INTERVAL_AVAILABILITY_QUALITY",
    "repair_unverified_historical_st_intervals",
    "sync_derived_price_limit_revisions",
    "sync_security_state_intervals",
]
