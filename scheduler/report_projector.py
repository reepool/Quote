"""Dedicated report projection facade for scheduled jobs.

``ReportProjector`` consumes structured ``ExecutionResult`` instances or plain
``dict`` payloads and renders operator-facing report dictionaries/messages by
delegating to pure domain formatter modules.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Mapping, Union

from research.futures.reporting import (
    _format_futures_market_data_scheduler_report,
    _format_futures_market_data_scheduler_reports,
    _futures_result_exchange_label,
    _futures_series_exchange,
    _summarize_futures_master_governance_results,
)
from scheduler.report_formatters_cninfo_daily import (
    _CANONICAL_BLOCKER_ZH,
    _CNINFO_DAILY_STATUS_MARK,
    _CNINFO_DAILY_STATUS_ZH,
    _EXCHANGE_ZH,
    _daily_count,
    _daily_exchanges_zh,
    _daily_short_date,
    _daily_short_datetime,
    _daily_status_mark,
    _daily_status_zh,
    _format_a_share_canonical_factor_promotion_report,
    _format_a_share_canonical_factor_selection_report,
    _format_a_share_canonical_storage_report,
    _format_cninfo_primary_daily_report,
    _format_cninfo_primary_factor_report,
    _join_zh,
)
from scheduler.report_formatters_corporate_actions import (
    _format_a_share_cninfo_corporate_action_report,
    _format_a_share_corporate_action_validation_report,
    _format_a_share_factor_rebuild_report,
    _format_canonical_corporate_action_history_report,
    _format_cninfo_corporate_action_llm_report,
    _format_cninfo_problem_detail_messages,
    _format_cninfo_resolution_governance_report,
    _format_cninfo_resolution_reset_report,
    _format_cninfo_special_action_discovery_report,
    _format_llm_rpm,
)
from scheduler.report_formatters_market import (
    _attach_instrument_master_governance_report,
    _format_a_share_historical_backfill_report,
    _format_database_backup_notification,
    _format_fx_market_data_scheduler_report,
    _format_instrument_master_governance_summary,
    _format_macro_prosperity_sync_report,
    _format_repair_universe_summary,
    _format_risk_free_rate_sync_report,
    _format_scheduler_status,
    _format_seconds_for_report,
    _format_special_commodity_scheduler_report,
    _format_special_commodity_warning,
    _unmapped_100ppi_names,
)
from scheduler.report_formatters_research import (
    _annual_report_asset_report_data,
    _annual_report_asset_reason_text,
    _business_profile_completed_items,
    _financial_vintage_stage_report,
    _format_broker_risk_control_scheduler_report,
    _format_cninfo_access_report_line,
    _format_financial_disclosure_scheduler_report,
    _format_financial_l1_import_scheduler_report,
    _format_industry_index_analysis_scheduler_report,
    _format_industry_standard_scheduler_report,
    _format_shareholder_incremental_scheduler_report,
    _format_shareholder_shadow_scheduler_report,
    _format_source_mode,
    _format_valuation_history_scheduler_report,
    _format_valuation_input_scheduler_report,
)

Payload = Union[Mapping[str, Any], Any]

_DOMAIN_TEXT_FORMATTERS: Dict[str, Callable[[Dict[str, Any]], str]] = {
    "a_share_historical_backfill": _format_a_share_historical_backfill_report,
    "a_share_corporate_action_validation": _format_a_share_corporate_action_validation_report,
    "a_share_cninfo_corporate_action": _format_a_share_cninfo_corporate_action_report,
    "canonical_corporate_action_history": _format_canonical_corporate_action_history_report,
    "cninfo_special_action_discovery": _format_cninfo_special_action_discovery_report,
    "cninfo_corporate_action_llm": _format_cninfo_corporate_action_llm_report,
    "cninfo_resolution_governance": _format_cninfo_resolution_governance_report,
    "cninfo_resolution_reset": _format_cninfo_resolution_reset_report,
    "a_share_factor_rebuild": _format_a_share_factor_rebuild_report,
    "cninfo_primary_daily": _format_cninfo_primary_daily_report,
    "cninfo_primary_factor": _format_cninfo_primary_factor_report,
    "a_share_canonical_factor_selection": _format_a_share_canonical_factor_selection_report,
    "a_share_canonical_factor_promotion": _format_a_share_canonical_factor_promotion_report,
    "a_share_canonical_storage": _format_a_share_canonical_storage_report,
    "valuation_input": _format_valuation_input_scheduler_report,
    "valuation_history": _format_valuation_history_scheduler_report,
    "shareholder_shadow": _format_shareholder_shadow_scheduler_report,
    "shareholder_incremental": _format_shareholder_incremental_scheduler_report,
    "financial_l1_import": _format_financial_l1_import_scheduler_report,
    "financial_disclosure": _format_financial_disclosure_scheduler_report,
    "broker_risk_control": _format_broker_risk_control_scheduler_report,
    "industry_standard": _format_industry_standard_scheduler_report,
    "industry_index_analysis": _format_industry_index_analysis_scheduler_report,
    "futures_market_data": _format_futures_market_data_scheduler_report,
    "fx_market_data": _format_fx_market_data_scheduler_report,
    "risk_free_rate_sync": _format_risk_free_rate_sync_report,
    "macro_prosperity_sync": _format_macro_prosperity_sync_report,
    "special_commodity": _format_special_commodity_scheduler_report,
}


class ReportProjector:
    """Project structured ``ExecutionResult`` or mapping payloads into reports."""

    @staticmethod
    def to_mapping(result: Payload) -> Dict[str, Any]:
        """Normalize an ``ExecutionResult`` or mapping into a plain dict."""
        if isinstance(result, Mapping):
            return dict(result)
        to_dict = getattr(result, "to_dict", None)
        if callable(to_dict):
            converted = to_dict()
            if isinstance(converted, Mapping):
                return dict(converted)
        raise TypeError(
            f"ReportProjector expects a mapping or ExecutionResult, got {type(result).__name__}"
        )

    def project(self, domain: str, result: Payload) -> Dict[str, Any]:
        """Project a job execution result into a report envelope dict."""
        payload = self.to_mapping(result)
        status = str(payload.get("status") or "unknown")
        icon, label = _format_scheduler_status(status)
        if domain == "annual_report_asset":
            job_name = str(payload.get("job_name") or domain)
            return _annual_report_asset_report_data(job_name, payload)
        formatter = _DOMAIN_TEXT_FORMATTERS.get(domain)
        if formatter is not None:
            content = formatter(payload)
        else:
            content = self.format_generic_summary(domain, payload)
        return {
            "name": str(payload.get("job_name") or domain),
            "status": status,
            "icon": icon,
            "label": label,
            "content": content,
            "result": payload,
        }

    def format_text(self, domain: str, result: Payload) -> str:
        """Render an operator-facing text summary for a domain result."""
        payload = self.to_mapping(result)
        formatter = _DOMAIN_TEXT_FORMATTERS.get(domain)
        if formatter is not None:
            return formatter(payload)
        return self.format_generic_summary(domain, payload)

    @staticmethod
    def format_generic_summary(job_name: str, payload: Mapping[str, Any]) -> str:
        """Render a concise default summary for any ``ExecutionResult`` dict."""
        status = str(payload.get("status") or "unknown")
        icon, label = _format_scheduler_status(status)
        lines = [
            f"{icon} *{job_name}*",
            f"结论: *{label}*",
            f"状态: `{status}`",
        ]
        mode = payload.get("mode")
        if mode:
            lines.append(f"模式: `{mode}`")
        elapsed = payload.get("elapsed_sec")
        if elapsed is not None:
            lines.append(f"耗时: `{_format_seconds_for_report(elapsed)}`")
        counts = payload.get("counts")
        if isinstance(counts, Mapping) and counts:
            metrics = ", ".join(f"{k}={v}" for k, v in counts.items())
            lines.append(f"统计: `{metrics}`")
        warnings = payload.get("warnings") or []
        errors = payload.get("errors") or []
        if warnings:
            lines.append(f"警告数: `{len(warnings)}`")
        if errors:
            lines.append(f"错误数: `{len(errors)}`")
        return "\n".join(lines)


report_projector = ReportProjector()

__all__ = [
    "ReportProjector",
    "report_projector",
    "_CANONICAL_BLOCKER_ZH",
    "_CNINFO_DAILY_STATUS_MARK",
    "_CNINFO_DAILY_STATUS_ZH",
    "_EXCHANGE_ZH",
    "_annual_report_asset_reason_text",
    "_annual_report_asset_report_data",
    "_attach_instrument_master_governance_report",
    "_business_profile_completed_items",
    "_daily_count",
    "_daily_exchanges_zh",
    "_daily_short_date",
    "_daily_short_datetime",
    "_daily_status_mark",
    "_daily_status_zh",
    "_financial_vintage_stage_report",
    "_format_a_share_canonical_factor_promotion_report",
    "_format_a_share_canonical_factor_selection_report",
    "_format_a_share_canonical_storage_report",
    "_format_a_share_cninfo_corporate_action_report",
    "_format_a_share_corporate_action_validation_report",
    "_format_a_share_factor_rebuild_report",
    "_format_a_share_historical_backfill_report",
    "_format_broker_risk_control_scheduler_report",
    "_format_canonical_corporate_action_history_report",
    "_format_cninfo_access_report_line",
    "_format_cninfo_corporate_action_llm_report",
    "_format_cninfo_primary_daily_report",
    "_format_cninfo_primary_factor_report",
    "_format_cninfo_problem_detail_messages",
    "_format_cninfo_resolution_governance_report",
    "_format_cninfo_resolution_reset_report",
    "_format_cninfo_special_action_discovery_report",
    "_format_database_backup_notification",
    "_format_financial_disclosure_scheduler_report",
    "_format_financial_l1_import_scheduler_report",
    "_format_futures_market_data_scheduler_report",
    "_format_futures_market_data_scheduler_reports",
    "_format_fx_market_data_scheduler_report",
    "_format_industry_index_analysis_scheduler_report",
    "_format_industry_standard_scheduler_report",
    "_format_instrument_master_governance_summary",
    "_format_llm_rpm",
    "_format_macro_prosperity_sync_report",
    "_format_repair_universe_summary",
    "_format_risk_free_rate_sync_report",
    "_format_scheduler_status",
    "_format_seconds_for_report",
    "_format_shareholder_incremental_scheduler_report",
    "_format_shareholder_shadow_scheduler_report",
    "_format_source_mode",
    "_format_special_commodity_scheduler_report",
    "_format_special_commodity_warning",
    "_format_valuation_history_scheduler_report",
    "_format_valuation_input_scheduler_report",
    "_futures_result_exchange_label",
    "_futures_series_exchange",
    "_join_zh",
    "_summarize_futures_master_governance_results",
    "_unmapped_100ppi_names",
]
