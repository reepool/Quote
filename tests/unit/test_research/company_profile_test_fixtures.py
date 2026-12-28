"""Shared lightweight test fixtures for Phase 1 company-profile unit tests."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from research.announcements import AnnouncementAttachment, AnnouncementRecord
from research.company_profile.work_infra import (
    BusinessProfileAnnouncementFrontierRepository,
)
from research.storage import ResearchStorageManager
from utils.config_manager import ResearchConfig, ResearchStorageConfig


def _storage(tmp_path: Path) -> ResearchStorageManager:
    storage = ResearchStorageManager(
        ResearchConfig(
            enabled=True,
            storage=ResearchStorageConfig(
                db_path=str(tmp_path / "research.db"),
                quotes_db_path=str(tmp_path / "quotes.db"),
            ),
        )
    )
    storage.initialize()
    return storage


def _quotes(storage: Any, rows: Any) -> None:
    with sqlite3.connect(storage.quotes_db_path) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS instruments ("
            "instrument_id TEXT PRIMARY KEY, symbol TEXT, name TEXT, exchange TEXT, "
            "type TEXT, listed_date TEXT, delisted_date TEXT, status TEXT, is_active INTEGER)"
        )
        conn.executemany(
            "INSERT OR REPLACE INTO instruments VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )


def _announcement(
    announcement_id: str,
    title: str,
    *,
    published_at: str,
) -> AnnouncementRecord:
    return AnnouncementRecord(
        source="cninfo",
        source_announcement_id=announcement_id,
        announcement_key=f"cninfo:{announcement_id}",
        title=title,
        published_at=published_at,
        exchange="SSE",
        symbols=("600000",),
        attachments=(
            AnnouncementAttachment(
                source_url=f"/finalpage/{announcement_id}.PDF",
                resolved_url=f"https://static.cninfo.com.cn/{announcement_id}.PDF",
                file_extension="PDF",
            ),
        ),
    )


def _frontier(
    storage: Any,
) -> tuple[BusinessProfileAnnouncementFrontierRepository, dict[str, str]]:
    repository = BusinessProfileAnnouncementFrontierRepository(storage)
    instrument = {
        "instrument_id": "600000.SH",
        "symbol": "600000",
        "exchange": "SSE",
    }
    repository.upsert_record(
        instrument=instrument,
        record=_announcement(
            "annual-2024",
            "某公司2024年年度报告",
            published_at="2025-03-20T08:00:00+08:00",
        ),
    )
    repository.upsert_record(
        instrument=instrument,
        record=_announcement(
            "annual-2025",
            "某公司2025年年度报告",
            published_at="2026-03-20T08:00:00+08:00",
        ),
    )
    repository.upsert_record(
        instrument=instrument,
        record=_announcement(
            "semi-2026",
            "某公司2026年半年度报告",
            published_at="2026-08-20T08:00:00+08:00",
        ),
    )
    return repository, instrument


class _OfficialAssetAccess:
    def __init__(self, *, pdf_path, digest: str, announcement_id: str) -> None:
        self.pdf_path = pdf_path
        self.digest = digest
        self.announcement_id = announcement_id
        self.exact_calls = 0

    def get_effective_asset(self, instrument_id, **_kwargs):
        return {
            "asset_id": "asset-annual-2025",
            "instrument_id": instrument_id,
            "fiscal_year": 2025,
            "report_period": "2025-12-31",
            "source": "cninfo",
            "source_announcement_id": self.announcement_id,
            "attachment_id": "att-annual-2025",
            "observation_version": "obs-annual-2025",
            "content_hash": self.digest,
            "published_at": "2026-03-20T08:00:00+08:00",
            "is_correction": False,
        }

    def exact_observation_handle(self, request, *, authorized):
        self.exact_calls += 1
        assert authorized is True
        handle = self.pdf_path.open("rb")
        return {
            "path": self.pdf_path,
            "content_length": self.pdf_path.stat().st_size,
            "file_handle": handle,
            "content_hash": self.digest,
        }
