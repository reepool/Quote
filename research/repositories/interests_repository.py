"""Narrow repository for risk-free rate (interests) SQLite tables."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from typing import Any, Dict, Generator, List, Optional

from research.change_watermarks import append_change_record
from utils.date_utils import get_shanghai_time


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")


def _semantic_hash(value: Dict[str, Any]) -> str:
    raw = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class InterestsRepository:
    """Narrow repository for risk_free_rate_series and risk_free_rate_observations."""

    def __init__(self, storage: Any):
        self._storage = storage

    @contextmanager
    def _interests_scope(self) -> Generator[None, None, None]:
        if getattr(self._storage, "_active_db_path", None) is not None:
            yield
            return
        with self._storage.interests_database_scope():
            yield

    def upsert_risk_free_rate_series(self, series: Dict[str, Any]) -> None:
        """写入/更新一条无风险利率序列定义。"""
        now = get_shanghai_time().isoformat()
        semantic_payload = {
            key: series.get(key)
            for key in (
                "series_id",
                "name",
                "rate_type",
                "tenor",
                "currency",
                "unit",
                "frequency",
                "timezone",
                "source_profile",
                "source",
                "source_mode",
                "data_as_of",
            )
        }
        semantic_payload.update(
            {
                "name": series.get("name", series["series_id"]),
                "rate_type": series.get("rate_type", "unknown"),
                "currency": series.get("currency", "CNY"),
                "unit": series.get("unit", "percent_annual"),
                "frequency": series.get("frequency", "daily"),
                "timezone": series.get("timezone", "Asia/Shanghai"),
            }
        )
        row_hash = _semantic_hash(semantic_payload)
        change_watermark_config = getattr(self._storage, "change_watermark_config", None)
        with self._interests_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                existing = conn.execute(
                    "SELECT * FROM risk_free_rate_series WHERE series_id = ?",
                    (series["series_id"],),
                ).fetchone()
                old_hash = None
                if existing is not None:
                    old_payload = dict(existing)
                    for key in (
                        "row_hash",
                        "row_version",
                        "ingestion_run_id",
                        "created_at",
                        "updated_at",
                    ):
                        old_payload.pop(key, None)
                    old_hash = existing["row_hash"] or _semantic_hash(old_payload)
                changed = existing is None or old_hash != row_hash
                row_version = (
                    1
                    if existing is None
                    else int(existing["row_version"] or 1) + int(changed)
                )
                conn.execute(
                    """
                    INSERT INTO risk_free_rate_series (
                        series_id, name, rate_type, tenor, currency, unit, frequency,
                        timezone, source_profile, source, source_mode, data_as_of,
                        row_hash, row_version, ingestion_run_id, created_at, updated_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(series_id) DO UPDATE SET
                        name=excluded.name, rate_type=excluded.rate_type, tenor=excluded.tenor,
                        currency=excluded.currency, unit=excluded.unit, frequency=excluded.frequency,
                        timezone=excluded.timezone, source_profile=excluded.source_profile,
                        source=excluded.source, source_mode=excluded.source_mode,
                        data_as_of=excluded.data_as_of, ingestion_run_id=excluded.ingestion_run_id,
                        row_hash=excluded.row_hash, row_version=excluded.row_version,
                        updated_at=excluded.updated_at
                    """,
                    (
                        series["series_id"],
                        series.get("name", series["series_id"]),
                        series.get("rate_type", "unknown"),
                        series.get("tenor"),
                        series.get("currency", "CNY"),
                        series.get("unit", "percent_annual"),
                        series.get("frequency", "daily"),
                        series.get("timezone", "Asia/Shanghai"),
                        series.get("source_profile"),
                        series.get("source"),
                        series.get("source_mode"),
                        series.get("data_as_of"),
                        row_hash,
                        row_version,
                        series.get("ingestion_run_id"),
                        now,
                        now,
                    ),
                )
                if changed:
                    append_change_record(
                        conn,
                        config=change_watermark_config,
                        domain="interest_rate",
                        dataset="risk_free_rate_series",
                        change_type="update" if existing else "insert",
                        business_key={"series_id": series["series_id"]},
                        series_id=series["series_id"],
                        old_hash=old_hash,
                        new_hash=row_hash,
                        row_version=row_version,
                        source=series.get("source"),
                        source_mode=series.get("source_mode"),
                        source_profile=series.get("source_profile"),
                        ingestion_run_id=series.get("ingestion_run_id"),
                        changed_at=now,
                    )
                conn.commit()

    def upsert_risk_free_rate_observations(
        self, series_id: str, observations: List[Dict[str, Any]]
    ) -> int:
        """批量写入观测值 (revision_id 默认 'latest')。返回写入行数。

        调用方 (research/risk_free_rate_sync.py) 负责分块调用以获得写入进度可见性;
        本方法保持存储层职责单一, 不在此处做日志/进度上报。
        """
        if not observations:
            return 0
        now = get_shanghai_time().isoformat()
        change_watermark_config = getattr(self._storage, "change_watermark_config", None)
        with self._interests_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                for obs in observations:
                    observation_date = str(obs["observation_date"])[:10]
                    source_profile = obs.get("source_profile", "default")
                    revision_id = obs.get("revision_id", "latest")
                    semantic_payload = {
                        "series_id": series_id,
                        "observation_date": observation_date,
                        "source_profile": source_profile,
                        "value": obs.get("value"),
                        "revision_id": revision_id,
                        "source": obs.get("source"),
                        "source_mode": obs.get("source_mode"),
                        "data_as_of": obs.get("data_as_of"),
                    }
                    row_hash = _semantic_hash(semantic_payload)
                    existing = conn.execute(
                        """
                        SELECT *
                        FROM risk_free_rate_observations
                        WHERE series_id = ? AND observation_date = ?
                          AND source_profile = ? AND revision_id = ?
                        """,
                        (series_id, observation_date, source_profile, revision_id),
                    ).fetchone()
                    old_hash = None
                    if existing is not None:
                        old_payload = dict(existing)
                        for key in (
                            "row_hash",
                            "row_version",
                            "ingestion_run_id",
                            "created_at",
                            "updated_at",
                        ):
                            old_payload.pop(key, None)
                        old_hash = existing["row_hash"] or _semantic_hash(old_payload)
                    changed = existing is None or old_hash != row_hash
                    row_version = (
                        1
                        if existing is None
                        else int(existing["row_version"] or 1) + int(changed)
                    )
                    conn.execute(
                        """
                        INSERT INTO risk_free_rate_observations (
                            series_id, observation_date, source_profile, value, revision_id,
                            source, source_mode, data_as_of, row_hash, row_version,
                            ingestion_run_id, created_at, updated_at
                        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(series_id, observation_date, source_profile, revision_id)
                        DO UPDATE SET value=excluded.value, source=excluded.source,
                            source_mode=excluded.source_mode, data_as_of=excluded.data_as_of,
                            row_hash=excluded.row_hash, row_version=excluded.row_version,
                            ingestion_run_id=excluded.ingestion_run_id,
                            updated_at=excluded.updated_at
                        """,
                        (
                            series_id,
                            observation_date,
                            source_profile,
                            obs.get("value"),
                            revision_id,
                            obs.get("source"),
                            obs.get("source_mode"),
                            obs.get("data_as_of"),
                            row_hash,
                            row_version,
                            obs.get("ingestion_run_id"),
                            now,
                            now,
                        ),
                    )
                    if changed:
                        append_change_record(
                            conn,
                            config=change_watermark_config,
                            domain="interest_rate",
                            dataset="risk_free_rate_observations",
                            change_type="update" if existing else "insert",
                            business_key={
                                "series_id": series_id,
                                "observation_date": observation_date,
                                "source_profile": source_profile,
                                "revision_id": revision_id,
                            },
                            series_id=series_id,
                            observation_date=observation_date,
                            old_hash=old_hash,
                            new_hash=row_hash,
                            row_version=row_version,
                            source=obs.get("source"),
                            source_mode=obs.get("source_mode"),
                            source_profile=source_profile,
                            ingestion_run_id=obs.get("ingestion_run_id"),
                            changed_at=now,
                        )
                conn.commit()
        return len(observations)

    def list_risk_free_rate_series(self) -> List[Dict[str, Any]]:
        """列出所有无风险利率序列定义。"""
        with self._interests_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    "SELECT * FROM risk_free_rate_series ORDER BY series_id"
                ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item.pop("row_hash", None)
            item.pop("row_version", None)
            result.append(item)
        return result

    def get_risk_free_rate_observations(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        revision_id: str = "latest",
    ) -> List[Dict[str, Any]]:
        """按日期区间读取某序列的观测值 (无数据返回空列表)。"""
        conditions = ["series_id = ?", "revision_id = ?"]
        params: list[Any] = [series_id, revision_id]
        if start_date:
            conditions.append("observation_date >= ?")
            params.append(str(start_date)[:10])
        if end_date:
            conditions.append("observation_date <= ?")
            params.append(str(end_date)[:10])
        where_sql = " AND ".join(conditions)
        with self._interests_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                rows = conn.execute(
                    f"""
                    SELECT observation_date, value, source, source_mode, data_as_of, revision_id
                    FROM risk_free_rate_observations
                    WHERE {where_sql}
                    ORDER BY observation_date ASC
                    """,
                    params,
                ).fetchall()
        return [dict(row) for row in rows]

    def get_risk_free_rate_page(
        self,
        series_id: str,
        *,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        order: str = "desc",
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Read an explicit HTTP page; internal historical rate reads stay unbounded."""
        if order not in {"asc", "desc"} or not 1 <= limit <= 2000 or offset < 0:
            raise ValueError("Invalid risk-free rate order/limit/offset")
        if start_date and end_date and start_date > end_date:
            raise ValueError("end_date must be >= start_date")
        conditions = ["series_id = ?", "revision_id = 'latest'"]
        params: List[Any] = [series_id]
        for column, operator, value in (
            ("observation_date", ">=", start_date),
            ("observation_date", "<=", end_date),
        ):
            if value:
                conditions.append(f"{column} {operator} ?")
                params.append(str(value)[:10])
        where = " AND ".join(conditions)
        with self._interests_scope():
            with self._storage.get_connection() as conn:
                _apply_pragmas(conn)
                summary = conn.execute(
                    f"SELECT COUNT(*) AS n, MIN(observation_date) AS first_date, MAX(observation_date) AS last_date FROM risk_free_rate_observations WHERE {where}",
                    params,
                ).fetchone()
                series_row = conn.execute(
                    "SELECT * FROM risk_free_rate_series WHERE series_id = ?",
                    (series_id,),
                ).fetchone()
                latest = conn.execute(
                    "SELECT MAX(observation_date) FROM risk_free_rate_observations WHERE series_id = ? AND revision_id = 'latest'",
                    (series_id,),
                ).fetchone()[0]
                rows = conn.execute(
                    f"SELECT observation_date, value, source, source_mode, source_profile, data_as_of, revision_id FROM risk_free_rate_observations WHERE {where} ORDER BY observation_date {order.upper()}, source_profile ASC, revision_id ASC LIMIT ? OFFSET ?",
                    [*params, limit, offset],
                ).fetchall()
        series = dict(series_row) if series_row is not None else None
        if series is not None:
            series["last_observation_date"] = latest
            series["data_as_of_quality"] = (
                "observed_fetch_time"
                if series.get("data_as_of")
                else "unknown_historical"
            )
        observations = []
        for row in rows:
            item = dict(row)
            item["data_as_of_quality"] = (
                "observed_fetch_time"
                if item.get("data_as_of")
                else "unknown_historical"
            )
            item["revision_kind"] = "overwrite_slot"
            observations.append(item)
        total = summary["n"]
        more = offset + len(observations) < total
        return {
            "series_id": series_id,
            "series": series,
            "observations": observations,
            "total": len(observations),
            "returned_records": len(observations),
            "total_available": total,
            "first_date": summary["first_date"],
            "last_date": summary["last_date"],
            "order": order,
            "limit": limit,
            "offset": offset,
            "truncated": more,
            "next_offset": offset + len(observations) if more else None,
        }
