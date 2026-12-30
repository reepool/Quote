"""
Research domain utilities (lazy PEP 562 exports to avoid eager provider cascades).
"""

from __future__ import annotations

import importlib
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "ResearchSourceCandidate": (".source_policy", "ResearchSourceCandidate"),
    "ResearchSourcePlan": (".source_policy", "ResearchSourcePlan"),
    "ResearchSourcePolicyResolver": (".source_policy", "ResearchSourcePolicyResolver"),
    "ResearchStorageManager": (".storage", "ResearchStorageManager"),
    "AnalystForecastShadowSyncService": (".analyst_forecast_sync", "AnalystForecastShadowSyncService"),
    "FinancialStatementsShadowSyncService": (".financial_statements_sync", "FinancialStatementsShadowSyncService"),
    "FinancialSummaryShadowSyncService": (".financial_summary_sync", "FinancialSummaryShadowSyncService"),
    "IndustryShadowSyncService": (".industry_sync", "IndustryShadowSyncService"),
    "IndustryIndexAnalysisSyncService": (".industry_index_analysis_sync", "IndustryIndexAnalysisSyncService"),
    "IndustryStandardSyncService": (".industry_standard_sync", "IndustryStandardSyncService"),
    "ResearchQueryService": (".query_service", "ResearchQueryService"),
    "ResearchReportShadowSyncService": (".research_report_sync", "ResearchReportShadowSyncService"),
    "ResearchBetaService": (".beta_service", "ResearchBetaService"),
    "ResearchRiskService": (".risk_service", "ResearchRiskService"),
    "RiskSnapshotRebuildService": (".risk_snapshot_sync", "RiskSnapshotRebuildService"),
    "ShareholderIncrementalSyncService": (".shareholder_incremental_sync", "ShareholderIncrementalSyncService"),
    "ShareholderShadowSyncService": (".shareholder_sync", "ShareholderShadowSyncService"),
    "SentimentEventShadowSyncService": (".sentiment_event_sync", "SentimentEventShadowSyncService"),
    "TechnicalIndicatorLatestRefreshService": (".technical_snapshot_sync", "TechnicalIndicatorLatestRefreshService"),
    "ResearchTechnicalAnalysisService": (".technical_service", "ResearchTechnicalAnalysisService"),
    "ValuationHistoryRebuildService": (".valuation_history_sync", "ValuationHistoryRebuildService"),
    "ValuationInputSyncService": (".valuation_input_sync", "ValuationInputSyncService"),
    "BaseDcfEngine": (".valuation_service", "BaseDcfEngine"),
    "SimpleGrowthDcfEngine": (".valuation_service", "SimpleGrowthDcfEngine"),
    "ResearchValuationService": (".valuation_service", "ResearchValuationService"),
}

__all__ = list(_LAZY_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    spec = _LAZY_EXPORTS.get(name)
    if spec is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = spec
    value = getattr(importlib.import_module(module_name, __name__), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
