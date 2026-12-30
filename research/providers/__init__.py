"""Research data providers (lazy PEP 562 exports to keep imports side-effect free)."""

from __future__ import annotations

import importlib
from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    # AkShare & third-party providers
    "AkshareFinancialStatementsProvider": (".akshare_financial_statements", "AkshareFinancialStatementsProvider"),
    "AkshareAnalystForecastProvider": (".akshare_analyst_forecasts", "AkshareAnalystForecastProvider"),
    "AkshareResearchReportProvider": (".akshare_research_reports", "AkshareResearchReportProvider"),
    "AkshareSentimentEventProvider": (".akshare_sentiment_events", "AkshareSentimentEventProvider"),
    "AkshareOfficialShenwanHistoryProvider": (".akshare_official_shenwan_history", "AkshareOfficialShenwanHistoryProvider"),
    "AkshareShareholdersProvider": (".akshare_shareholders", "AkshareShareholdersProvider"),
    "AkshareShenwanIndustryProvider": (".akshare_shenwan_industry", "AkshareShenwanIndustryProvider"),
    "AkshareSWSResearchIndexAnalysisProvider": (".akshare_swsresearch_index_analysis", "AkshareSWSResearchIndexAnalysisProvider"),
    "AkshareCninfoValuationInputProvider": (".akshare_valuation_inputs", "AkshareCninfoValuationInputProvider"),
    "AkshareStructuredBusinessProfileProvider": (".akshare_business_profile", "AkshareStructuredBusinessProfileProvider"),
    "BusinessCompositionRow": (".akshare_business_profile", "BusinessCompositionRow"),
    "BusinessIntroduction": (".akshare_business_profile", "BusinessIntroduction"),
    "StructuredBusinessProfileSnapshot": (".akshare_business_profile", "StructuredBusinessProfileSnapshot"),
    "StructuredSourceResult": (".akshare_business_profile", "StructuredSourceResult"),
    "EastmoneyIndustryNameSupplementProvider": (".eastmoney_industry_supplement", "EastmoneyIndustryNameSupplementProvider"),
    "ManualIndustryNameSupplementProvider": (".manual_industry_supplement", "ManualIndustryNameSupplementProvider"),
    "ConfiguredOfficialFinancialFilingProvider": (".official_financial_filings", "ConfiguredOfficialFinancialFilingProvider"),
    "SinaIndustryNameSupplementProvider": (".sina_industry_supplement", "SinaIndustryNameSupplementProvider"),
    "SWSResearchClassificationBundle": (".swsresearch_shenwan_classification", "SWSResearchClassificationBundle"),
    "SWSResearchShenwanClassificationProvider": (".swsresearch_shenwan_classification", "SWSResearchShenwanClassificationProvider"),
    "EfinanceShareholdersProvider": (".efinance_shareholders", "EfinanceShareholdersProvider"),
    "CninfoShareholdersProvider": (".cninfo_shareholders", "CninfoShareholdersProvider"),
    "CninfoAnnouncementProvider": (".cninfo_announcements", "CninfoAnnouncementProvider"),
    "OfficialExchangeAnnouncementProvider": (".official_exchange_announcements", "OfficialExchangeAnnouncementProvider"),
    "OfficialExchangeAnnouncementSourceConfig": (".official_exchange_announcements", "OfficialExchangeAnnouncementSourceConfig"),
    # BaoStock & Pytdx providers
    "BaostockCompanyProfileProvider": (".baostock_company_profile", "BaostockCompanyProfileProvider"),
    "BaostockFinancialSummaryProvider": (".baostock_financial_summary", "BaostockFinancialSummaryProvider"),
    "BaostockIndustryProvider": (".baostock_industry", "BaostockIndustryProvider"),
    "PytdxCompanyProfileProvider": (".pytdx_company_profile", "PytdxCompanyProfileProvider"),
    "PytdxFinancialSummaryProvider": (".pytdx_financial_summary", "PytdxFinancialSummaryProvider"),
    "PytdxIndustryProvider": (".pytdx_industry", "PytdxIndustryProvider"),
    # Base models & protocols
    "AnalystForecastSnapshot": (".base", "AnalystForecastSnapshot"),
    "BaseAnalystForecastProvider": (".base", "BaseAnalystForecastProvider"),
    "BaseCompanyProfileProvider": (".base", "BaseCompanyProfileProvider"),
    "BaseIndustryNameSupplementProvider": (".base", "BaseIndustryNameSupplementProvider"),
    "BaseIndustryIndexAnalysisProvider": (".base", "BaseIndustryIndexAnalysisProvider"),
    "BaseShareholderProvider": (".base", "BaseShareholderProvider"),
    "BaseOfficialIndustryHistoryProvider": (".base", "BaseOfficialIndustryHistoryProvider"),
    "OfficialIndustryClassificationSnapshot": (".base", "OfficialIndustryClassificationSnapshot"),
    "IndustryNameHintSnapshot": (".base", "IndustryNameHintSnapshot"),
    "BaseResearchReportProvider": (".base", "BaseResearchReportProvider"),
    "BaseSentimentEventProvider": (".base", "BaseSentimentEventProvider"),
    "BaseValuationInputProvider": (".base", "BaseValuationInputProvider"),
    "CompanyProfileSnapshot": (".base", "CompanyProfileSnapshot"),
    "IndustryClassificationHistorySnapshot": (".base", "IndustryClassificationHistorySnapshot"),
    "IndustrySourceFileSnapshot": (".base", "IndustrySourceFileSnapshot"),
    "IndustryIndexAnalysisSnapshot": (".base", "IndustryIndexAnalysisSnapshot"),
    "INDUSTRY_INDEX_ANALYSIS_FIELD_UNITS": (".base", "INDUSTRY_INDEX_ANALYSIS_FIELD_UNITS"),
    "OfficialIndustryHistorySnapshot": (".base", "OfficialIndustryHistorySnapshot"),
    "ResearchReportSnapshot": (".base", "ResearchReportSnapshot"),
    "RiskSnapshot": (".base", "RiskSnapshot"),
    "SentimentEventSnapshot": (".base", "SentimentEventSnapshot"),
    "BaseFinancialStatementsProvider": (".base", "BaseFinancialStatementsProvider"),
    "BaseFinancialSummaryProvider": (".base", "BaseFinancialSummaryProvider"),
    "BaseOfficialFinancialFilingProvider": (".base", "BaseOfficialFinancialFilingProvider"),
    "FinancialFilingPayload": (".base", "FinancialFilingPayload"),
    "FinancialFactsSnapshot": (".base", "FinancialFactsSnapshot"),
    "FinancialIndicatorSnapshot": (".base", "FinancialIndicatorSnapshot"),
    "FinancialNumericFactSnapshot": (".base", "FinancialNumericFactSnapshot"),
    "FinancialSourceFileManifest": (".base", "FinancialSourceFileManifest"),
    "FinancialStatementBundle": (".base", "FinancialStatementBundle"),
    "FinancialStatementRawSnapshot": (".base", "FinancialStatementRawSnapshot"),
    "ValuationHistorySnapshot": (".base", "ValuationHistorySnapshot"),
    "ValuationInputSnapshot": (".base", "ValuationInputSnapshot"),
    "BaseIndustryProvider": (".base", "BaseIndustryProvider"),
    "BaseIndustryStandardProvider": (".base", "BaseIndustryStandardProvider"),
    "FinancialSummarySnapshot": (".base", "FinancialSummarySnapshot"),
    "IndustrySnapshot": (".base", "IndustrySnapshot"),
    "IndustryTaxonomySnapshot": (".base", "IndustryTaxonomySnapshot"),
    "ShareholderSnapshot": (".base", "ShareholderSnapshot"),
    # Registries
    "AnalystForecastProviderRegistry": (".registry", "AnalystForecastProviderRegistry"),
    "CompanyProfileProviderRegistry": (".registry", "CompanyProfileProviderRegistry"),
    "FinancialStatementsProviderRegistry": (".registry", "FinancialStatementsProviderRegistry"),
    "FinancialSummaryProviderRegistry": (".registry", "FinancialSummaryProviderRegistry"),
    "IndustryProviderRegistry": (".registry", "IndustryProviderRegistry"),
    "IndustryIndexAnalysisProviderRegistry": (".registry", "IndustryIndexAnalysisProviderRegistry"),
    "IndustryNameSupplementProviderRegistry": (".registry", "IndustryNameSupplementProviderRegistry"),
    "IndustryStandardProviderRegistry": (".registry", "IndustryStandardProviderRegistry"),
    "OfficialIndustryHistoryProviderRegistry": (".registry", "OfficialIndustryHistoryProviderRegistry"),
    "OfficialFinancialFilingProviderRegistry": (".registry", "OfficialFinancialFilingProviderRegistry"),
    "OfficialAnnouncementProviderRegistry": (".registry", "OfficialAnnouncementProviderRegistry"),
    "ResearchReportProviderRegistry": (".registry", "ResearchReportProviderRegistry"),
    "ShareholderProviderRegistry": (".registry", "ShareholderProviderRegistry"),
    "SentimentEventProviderRegistry": (".registry", "SentimentEventProviderRegistry"),
    "ValuationInputProviderRegistry": (".registry", "ValuationInputProviderRegistry"),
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
