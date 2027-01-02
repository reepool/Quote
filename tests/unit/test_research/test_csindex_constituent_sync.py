"""Offline unit tests for CSIndex official constituent and weight sync."""

from __future__ import annotations

from pathlib import Path

from research.backtest_data.csindex_constituent_sync import (
    _normalize_constituent_id,
    sync_csindex_constituents,
)
from research.backtest_data.quote_store import BacktestQuoteStore


def test_exchange_suffix_normalization() -> None:
    assert _normalize_constituent_id("600000", "上海证券交易所") == "600000.SH"
    assert _normalize_constituent_id("000001", "深圳证券交易所") == "000001.SZ"
    assert _normalize_constituent_id("830799", "北京证券交易所") == "830799.BJ"
    assert _normalize_constituent_id("300750", None) == "300750.SZ"
    assert _normalize_constituent_id("688981", None) == "688981.SH"
    assert _normalize_constituent_id("920001", None) == "920001.BJ"


def _make_sample_rows(count: int, *, include_weights: bool) -> list[dict]:
    rows = []
    for idx in range(count):
        if idx % 3 == 0:
            code = f"{600000 + idx:06d}"
            ex = "上海证券交易所"
        elif idx % 3 == 1:
            code = f"{idx:06d}"
            ex = "深圳证券交易所"
        else:
            code = f"{300000 + idx:06d}"
            ex = "深圳证券交易所"
        item = {
            "日期": "2026-03-31",
            "成分券代码": code,
            "成分券名称": f"样本{idx}",
            "交易所": ex,
        }
        if include_weights:
            item["权重"] = round(100.0 / count, 4)
        rows.append(item)
    return rows


def test_sync_csindex_constituents_guardrail_and_idempotency(tmp_path: Path) -> None:
    db_path = tmp_path / "quotes.db"

    # Under-count snapshot must be rejected by guardrail [950, 1050]
    bad = sync_csindex_constituents(
        db_path,
        index_ids=("000852.SH",),
        cons_fetcher=lambda symbol: _make_sample_rows(10, include_weights=False),
        weight_fetcher=lambda symbol: _make_sample_rows(10, include_weights=True),
    )
    assert bad["status"] == "failed"
    assert bad["snapshots_inserted"] == 0
    assert any("member_count_below_min" in err for err in bad["errors"])

    cons_rows = _make_sample_rows(1000, include_weights=False)
    wt_rows = _make_sample_rows(1000, include_weights=True)
    first = sync_csindex_constituents(
        db_path,
        index_ids=("000852.SH",),
        cons_fetcher=lambda symbol: cons_rows,
        weight_fetcher=lambda symbol: wt_rows,
    )
    assert first["status"] == "success"
    assert first["snapshots_inserted"] == 2
    assert first["validity_inserted"] == 2

    # Second run is strictly idempotent
    second = sync_csindex_constituents(
        db_path,
        index_ids=("000852.SH",),
        cons_fetcher=lambda symbol: cons_rows,
        weight_fetcher=lambda symbol: wt_rows,
    )
    assert second["status"] == "success"
    assert second["snapshots_inserted"] == 0
    assert second["snapshots_unchanged"] == 2
    assert second["validity_unchanged"] == 2

    store = BacktestQuoteStore(db_path)
    resolved = store.list_index_constituents(
        "000852.SH",
        as_of_date="2026-04-01",
        known_at="2026-04-01T23:59:59+08:00",
        strict=True,
    )
    assert resolved["status"] == "success"
    assert resolved["total"] == 1000
    assert len(resolved["items"]) == 1000
    assert resolved["readiness"]["weights"] == "ready"
    assert all(item["weight"] is not None for item in resolved["items"])

    before_available = store.list_index_constituents(
        "000852.SH",
        as_of_date="2026-04-01",
        known_at="2026-03-31T10:00:00+08:00",
        strict=True,
    )
    assert before_available["status"] == "unavailable"
