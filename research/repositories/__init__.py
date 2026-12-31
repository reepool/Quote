"""Lazy PEP 562 exports for narrow research SQLite repositories."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from research.repositories.financial_read_repository import (
        FinancialReadRepository,
        FinancialStatementStorageRepository,
    )
    from research.repositories.financial_tier_repository import FinancialTierRepository
    from research.repositories.financial_write_repository import FinancialWriteRepository
    from research.repositories.industry_mapping_repository import IndustryMappingRepository
    from research.repositories.industry_repository import IndustryRepository
    from research.repositories.ingestion_watermark_repository import (
        IngestionWatermarkRepository,
    )
    from research.repositories.interests_repository import InterestsRepository
    from research.repositories.research_core_repository import ResearchCoreRepository
    from research.repositories.shareholder_repository import ShareholderRepository
    from research.repositories.valuation_repository import ValuationRepository

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "FinancialReadRepository": (
        "research.repositories.financial_read_repository",
        "FinancialReadRepository",
    ),
    "FinancialStatementStorageRepository": (
        "research.repositories.financial_read_repository",
        "FinancialStatementStorageRepository",
    ),
    "FinancialTierRepository": (
        "research.repositories.financial_tier_repository",
        "FinancialTierRepository",
    ),
    "FinancialWriteRepository": (
        "research.repositories.financial_write_repository",
        "FinancialWriteRepository",
    ),
    "IndustryMappingRepository": (
        "research.repositories.industry_mapping_repository",
        "IndustryMappingRepository",
    ),
    "IndustryRepository": (
        "research.repositories.industry_repository",
        "IndustryRepository",
    ),
    "IngestionWatermarkRepository": (
        "research.repositories.ingestion_watermark_repository",
        "IngestionWatermarkRepository",
    ),
    "InterestsRepository": (
        "research.repositories.interests_repository",
        "InterestsRepository",
    ),
    "ResearchCoreRepository": (
        "research.repositories.research_core_repository",
        "ResearchCoreRepository",
    ),
    "ShareholderRepository": (
        "research.repositories.shareholder_repository",
        "ShareholderRepository",
    ),
    "ValuationRepository": (
        "research.repositories.valuation_repository",
        "ValuationRepository",
    ),
}

__all__ = list(_LAZY_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    value = getattr(import_module(module_name), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
