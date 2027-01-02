"""Offline unit tests for bank & insurance local PDF regulatory backfill."""

from __future__ import annotations

import hashlib
import io
import sqlite3
from pathlib import Path
from typing import Any, Dict, List

import pytest

from research.financial_regulatory_backfill import (
    run_financial_regulatory_backfill,
    run_financial_regulatory_local_sync,
)
from research.financial_regulatory_extractor import (
    BANK_REGULATORY_SOURCE_PROFILE,
    INSURANCE_REGULATORY_SOURCE_PROFILE,
    RegulatoryMetricHit,
)


def _seed_research_db(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE industry_memberships (
            instrument_id TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            exchange TEXT NOT NULL,
            sw_l1_name TEXT,
            sw_l2_name TEXT
        )
        """
    )
    conn.executemany(
        "INSERT INTO industry_memberships VALUES (?, ?, ?, ?, ?)",
        [
            ("TEST_BANK_A.SH", "TBNKA", "SSE", "银行", "国有大型银行Ⅱ"),
            ("TEST_BANK_B.SH", "TBNKB", "SSE", "银行", "股份制银行Ⅱ"),
            ("TEST_INS_A.SH", "TINSA", "SSE", "非银金融", "保险Ⅱ"),
        ],
    )
    conn.commit()
    conn.close()


class _FakeStorage:
    def __init__(self) -> None:
        self.facts: List[Dict[str, Any]] = []

    def get_financial_numeric_facts(
        self,
        instrument_id: str,
        *,
        include_history: bool = False,
        report_period: str | None = None,
        limit: int | None = None,
    ) -> List[Dict[str, Any]]:
        out = []
        for f in self.facts:
            if f["instrument_id"] != instrument_id:
                continue
            if report_period and f["report_period"] != report_period:
                continue
            out.append(f)
        return out[:limit] if limit is not None else out

    def upsert_financial_numeric_facts(self, snapshots: List[Any], *, tier: str = "hot") -> int:
        for snap in snapshots:
            self.facts.append(
                {
                    "instrument_id": snap.instrument_id,
                    "report_period": snap.report_period,
                    "fact_name": snap.fact_name,
                    "fact_value": snap.fact_value,
                    "raw_fact": dict(snap.raw_fact_json or {}),
                    "tier": tier,
                }
            )
        return len(snapshots)


class _FakeAssetAccess:
    def __init__(self, assets_by_inst: Dict[str, List[Dict[str, Any]]], payloads: Dict[str, bytes]) -> None:
        self._assets = assets_by_inst
        self._payloads = payloads
        self.closed_handles = 0

    def list_effective_assets(
        self,
        *,
        instrument_id: str,
        document_family: str = "annual_report",
        availability: str = "local_valid",
        limit: int = 20,
    ) -> Dict[str, Any]:
        items = self._assets.get(instrument_id, [])
        return {"items": items[:limit], "returned": len(items)}

    def content_handle(self, asset_id: str) -> Dict[str, Any]:
        payload = self._payloads[asset_id]
        owner = self

        class _ClosableBytesIO(io.BytesIO):
            def close(self_inner) -> None:
                owner.closed_handles += 1
                super().close()

        return {
            "asset_id": asset_id,
            "content_hash": hashlib.sha256(payload).hexdigest(),
            "file_handle": _ClosableBytesIO(payload),
        }


def test_regulatory_backfill_persists_idempotently_and_reports_missing_pdfs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    research_db = tmp_path / "research.db"
    _seed_research_db(research_db)
    storage = _FakeStorage()

    bank_pdf = b"%PDF-1.4 bank"
    ins_pdf = b"%PDF-1.4 ins"
    assets = {
        "TEST_BANK_A.SH": [
            {
                "asset_id": "asset-bank-a-2025",
                "instrument_id": "TEST_BANK_A.SH",
                "fiscal_year": 2025,
                "report_period": "2025-12-31",
                "published_at": "2026-03-28T00:00:00+08:00",
                "asset_availability": "local_valid",
                "content_hash": hashlib.sha256(bank_pdf).hexdigest(),
            }
        ],
        "TEST_INS_A.SH": [
            {
                "asset_id": "asset-ins-a-2025",
                "instrument_id": "TEST_INS_A.SH",
                "fiscal_year": 2025,
                "report_period": "2025-12-31",
                "published_at": "2026-03-30T00:00:00+08:00",
                "asset_availability": "local_valid",
                "content_hash": hashlib.sha256(ins_pdf).hexdigest(),
            }
        ],
    }
    access = _FakeAssetAccess(
        assets, {"asset-bank-a-2025": bank_pdf, "asset-ins-a-2025": ins_pdf}
    )

    def _fake_extract(pdf_bytes: bytes, *, sector: str, source_label: str = "") -> List[RegulatoryMetricHit]:
        if sector == "bank":
            return [
                RegulatoryMetricHit(
                    canonical_fact_name="cet1_ratio",
                    value=0.1125,
                    raw_value=11.25,
                    raw_unit="%",
                    canonical_unit="ratio",
                    page_number=12,
                    snippet="核心一级资本充足率 11.25%",
                    statement_family="bank_regulatory",
                    source_profile=BANK_REGULATORY_SOURCE_PROFILE,
                )
            ]
        return [
            RegulatoryMetricHit(
                canonical_fact_name="comprehensive_solvency_ratio",
                value=2.15,
                raw_value=215.0,
                raw_unit="%",
                canonical_unit="ratio",
                page_number=18,
                snippet="综合偿付能力充足率 215.0%",
                statement_family="insurance_regulatory",
                source_profile=INSURANCE_REGULATORY_SOURCE_PROFILE,
            )
        ]

    monkeypatch.setattr(
        "research.financial_regulatory_backfill.extract_regulatory_metrics_from_pdf_bytes",
        _fake_extract,
    )

    first = run_financial_regulatory_backfill(
        storage=storage,
        shared_asset_access=access,
        research_db_path=research_db,
        sectors=("bank", "insurance"),
        fiscal_years=(2025,),
        write=True,
    )
    assert first["status"] == "success"
    assert first["network_requests"] == 0
    assert first["considered_instruments"] == 3
    assert first["pdfs_found"] == 2
    assert first["pdfs_missing"] == 1
    assert first["reports_parsed"] == 2
    assert first["facts_extracted"] == 2
    assert first["facts_written"] == 2
    assert first["missing_pdfs"][0]["instrument_id"] == "TEST_BANK_B.SH"
    assert access.closed_handles == 2
    assert {f["raw_fact"]["data_available_date"] for f in storage.facts} == {"2026-03-28", "2026-03-30"}

    # Second run skips already-persisted records idempotently.
    second = run_financial_regulatory_backfill(
        storage=storage,
        shared_asset_access=access,
        research_db_path=research_db,
        sectors=("bank", "insurance"),
        fiscal_years=(2025,),
        write=True,
    )
    assert second["skipped_existing"] == 2
    assert second["reports_parsed"] == 0
    assert second["facts_written"] == 0
    assert second["pdfs_missing"] == 1

    # repair_existing=True re-parses existing reports.
    repaired = run_financial_regulatory_backfill(
        storage=storage,
        shared_asset_access=access,
        research_db_path=research_db,
        sectors=("bank", "insurance"),
        fiscal_years=(2025,),
        write=True,
        repair_existing=True,
    )
    assert repaired["skipped_existing"] == 0
    assert repaired["reports_parsed"] == 2
    assert repaired["facts_written"] == 2


def test_local_sync_skips_brokers_when_requested(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    research_db = tmp_path / "research.db"
    _seed_research_db(research_db)
    storage = _FakeStorage()
    access = _FakeAssetAccess({}, {})
    res = run_financial_regulatory_local_sync(
        storage=storage,
        shared_asset_access=access,
        research_db_path=research_db,
        fiscal_years=(2025,),
        write=False,
        include_brokers=False,
    )
    assert res["status"] == "success"
    assert res["brokers"]["status"] == "skipped"
    assert res["network_requests"] == 0
    assert res["bank_insurance"]["pdfs_missing"] == 3


def test_default_fiscal_years_and_broker_unclamped_end_date(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import date
    from research.financial_regulatory_backfill import _default_fiscal_years

    assert _default_fiscal_years(date(2027, 1, 2)) == [2025, 2026]
    assert _default_fiscal_years(date(2027, 4, 30)) == [2025, 2026]
    assert _default_fiscal_years(date(2027, 5, 1)) == [2026]

    research_db = tmp_path / "research.db"
    _seed_research_db(research_db)
    captured: Dict[str, Any] = {}

    def _fake_broker_backfill(**kwargs: Any) -> Dict[str, Any]:
        captured.update(kwargs)
        return {"status": "success", "facts_written": 0}

    monkeypatch.setattr(
        "research.broker_risk_control_backfill.run_broker_risk_control_backfill",
        _fake_broker_backfill,
    )
    res = run_financial_regulatory_local_sync(
        storage=_FakeStorage(),
        shared_asset_access=_FakeAssetAccess({}, {}),
        db_ops=object(),
        research_db_path=research_db,
        fiscal_years=(2025,),
        write=False,
        include_brokers=True,
    )
    assert res["status"] == "success"
    assert captured["end_date"] is None
    assert captured["as_of_date"] == date.today().isoformat()
