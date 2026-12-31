"""Domain adapter mixin for CNInfo corporate action backfill and LLM resolution."""

from __future__ import annotations

import threading
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Union

from research.backtest_data.corporate_action_history_backfill import (
    CanonicalCorporateActionHistoryBackfill,
)
from research.backtest_data.corporate_action_projection import (
    CanonicalCorporateActionProjector,
)
from scheduler.adapters.base import (
    _ca_task_target,
    _resolve_tasks_attr,
    get_asyncio,
    get_data_manager,
    get_quote_database_path,
    get_scheduler_logger,
)
from scheduler.adapters.quotes_stages import get_run_backtest_stage
from scheduler.job_config import JobConfig
from scheduler.report_formatters_cninfo_daily import _format_cninfo_primary_factor_report
from scheduler.report_formatters_corporate_actions import (
    _format_a_share_cninfo_corporate_action_report,
    _format_canonical_corporate_action_history_report,
    _format_cninfo_corporate_action_llm_report,
    _format_cninfo_problem_detail_messages,
    _format_cninfo_resolution_governance_report,
    _format_cninfo_resolution_reset_report,
    _format_cninfo_special_action_discovery_report,
)
from scheduler.report_formatters_market import _attach_instrument_master_governance_report
from utils import worker_context
from utils.a_share_historical_backfill import coerce_date, normalize_string_list
from utils.date_utils import get_shanghai_time


class CorporateActionsCninfoAdapterMixin:
    """Thin scheduler adapter methods for CNInfo corporate action workflows."""


    async def a_share_cninfo_corporate_action_backfill(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        scopes: Optional[List[str]] = None,
        dry_run: bool = True,
        resume: bool = True,
        chunk_size: int = 50,
        request_interval_seconds: float = 1.0,
        per_instrument_timeout_sec: int = 60,
        checkpoint_id: Optional[str] = None,
        active_only: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Run the manual official CNInfo corporate-action backfill."""
        task_id = "a_share_cninfo_corporate_action_backfill"
        self._active_tasks.add(task_id)
        try:
            result = await _ca_task_target("corporate_action_observation_service", "backfill_a_share_cninfo_corporate_actions")(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                scopes=scopes,
                dry_run=bool(dry_run),
                resume=bool(resume),
                chunk_size=int(chunk_size),
                request_interval_seconds=float(request_interval_seconds),
                per_instrument_timeout_sec=int(per_instrument_timeout_sec),
                checkpoint_id=checkpoint_id,
                active_only=bool(active_only),
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股巨潮官方公司行动回补",
                        "status": result.get("status"),
                        "content": _format_a_share_cninfo_corporate_action_report(
                            result
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] A-share CNInfo corporate-action backfill failed: %s",
                exc,
            )
            failure = {
                "status": "failed",
                "operation": task_id,
                "dry_run": bool(dry_run),
                "error": str(exc),
                "errors": [str(exc)],
                "production_isolation": True,
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股巨潮官方公司行动回补",
                        "status": "failed",
                        "content": _format_a_share_cninfo_corporate_action_report(
                            failure
                        ),
                        "result": failure,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return failure
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_canonical_corporate_action_history_backfill(
        self,
        dry_run: bool = True,
        batch_size: int = 500,
        resume: bool = True,
        checkpoint_id: Optional[str] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Project existing historical evidence without provider acquisition."""
        task_id = "a_share_canonical_corporate_action_history_backfill"
        self._active_tasks.add(task_id)
        try:
            backfill_cls = _resolve_tasks_attr(
                "CanonicalCorporateActionHistoryBackfill",
                CanonicalCorporateActionHistoryBackfill,
            )
            executor = backfill_cls(
                get_quote_database_path(), logger=get_scheduler_logger()
            )
            stop_requested = threading.Event()
            worker = get_asyncio().create_task(
                get_asyncio().to_thread(
                    executor.run,
                    dry_run=bool(dry_run),
                    batch_size=int(batch_size),
                    resume=bool(resume),
                    checkpoint_id=checkpoint_id,
                    instrument_ids=instrument_ids,
                    source_event_keys=source_event_keys,
                    should_stop=stop_requested.is_set,
                )
            )
            try:
                result = await get_asyncio().shield(worker)
            except get_asyncio().CancelledError:
                stop_requested.set()
                try:
                    await worker
                except Exception:
                    get_scheduler_logger().exception(
                        "[Scheduler] Canonical history worker failed while stopping"
                    )
                raise
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "Canonical corporate-action history projection",
                        "status": result.get("status"),
                        "content": _format_canonical_corporate_action_history_report(
                            result
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] Canonical corporate-action history backfill failed: %s",
                exc,
            )
            failure = {
                "status": "failed",
                "operation": task_id,
                "dry_run": bool(dry_run),
                "provider_usage": [],
                "network_requests": 0,
                "error": str(exc),
                "errors": [str(exc)],
            }
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "Canonical corporate-action history projection",
                        "status": "failed",
                        "content": _format_canonical_corporate_action_history_report(
                            failure
                        ),
                        "result": failure,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return failure
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_cninfo_special_action_discovery(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        dry_run: bool = True,
        max_events: int = 500,
        target_offset: int = 0,
        window_before_days: int = 30,
        window_after_days: int = 30,
        max_window_days: int = 180,
        max_anchor_gap_days: int = 60,
        page_size: int = 30,
        max_pages: int = 5,
        request_interval_seconds: float = 0.5,
        per_event_timeout_sec: int = 60,
        classify_titles_with_llm: bool = True,
        title_classification_profile: str = "corporate_action_title_classification",
        title_max_titles_per_request: int = 80,
        title_max_concurrency: int = 50,
        sample_limit: int = 20,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Discover official announcement candidates for missing-date events."""
        task_id = "a_share_cninfo_special_action_discovery"
        self._active_tasks.add(task_id)
        try:
            result = await _ca_task_target("corporate_action_observation_service", "discover_cninfo_special_action_effective_dates")(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                dry_run=bool(dry_run),
                max_events=int(max_events),
                target_offset=int(target_offset),
                window_before_days=int(window_before_days),
                window_after_days=int(window_after_days),
                max_window_days=int(max_window_days),
                max_anchor_gap_days=int(max_anchor_gap_days),
                page_size=int(page_size),
                max_pages=int(max_pages),
                request_interval_seconds=float(request_interval_seconds),
                per_event_timeout_sec=int(per_event_timeout_sec),
                classify_titles_with_llm=bool(classify_titles_with_llm),
                title_classification_profile=title_classification_profile,
                title_max_titles_per_request=int(
                    title_max_titles_per_request
                ),
                title_max_concurrency=int(title_max_concurrency),
                sample_limit=int(sample_limit),
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股巨潮特殊公司行动公告发现",
                        "status": result.get("status"),
                        "content": _format_cninfo_special_action_discovery_report(
                            result
                        ),
                        "detail_messages": _format_cninfo_problem_detail_messages(
                            result,
                            title="CNInfo 特殊公司行动异常明细",
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] CNInfo special-action discovery failed: %s", exc
            )
            return {
                "status": "failed",
                "operation": task_id,
                "dry_run": bool(dry_run),
                "production_isolation": True,
                "error": str(exc),
                "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_cninfo_corporate_action_llm_resolution(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        max_events: int = 100,
        target_offset: int = 0,
        profile: str = "semantic_extraction",
        verifier_profile: str = "corporate_action_semantic_verification",
        resume: bool = True,
        dry_run: bool = True,
        download_documents: bool = True,
        run_ocr: bool = False,
        refresh_documents: bool = False,
        discover_candidates: bool = False,
        auto_promote_validated: bool = True,
        exclude_reviewed_events: bool = False,
        pipeline: Optional[Dict[str, Any]] = None,
        pipeline_mode: Optional[str] = None,
        pipeline_download_concurrency: Optional[int] = None,
        pipeline_document_parse_concurrency: Optional[int] = None,
        pipeline_llm_concurrency: Optional[int] = None,
        pipeline_llm_requests_per_minute: Optional[int] = None,
        pipeline_progress_interval_seconds: Optional[float] = None,
        sample_limit: int = 20,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Analyze CNInfo documents and auto-promote only governed results."""
        task_id = "a_share_cninfo_corporate_action_llm_resolution"
        self._active_tasks.add(task_id)
        try:
            get_scheduler_logger().info(
                "[Scheduler] Starting CNInfo corporate-action LLM resolution: "
                "range=%s..%s exchanges=%s instruments=%s events=%s max_events=%s "
                "offset=%s profile=%s verifier_profile=%s resume=%s dry_run=%s "
                "download_documents=%s run_ocr=%s refresh_documents=%s "
                "discover_candidates=%s auto_promote_validated=%s "
                "exclude_reviewed_events=%s pipeline_mode=%s "
                "pipeline_llm_concurrency=%s pipeline_llm_requests_per_minute=%s",
                start_date,
                end_date,
                exchanges,
                instrument_ids,
                source_event_keys,
                max_events,
                target_offset,
                profile,
                verifier_profile,
                resume,
                dry_run,
                download_documents,
                run_ocr,
                refresh_documents,
                discover_candidates,
                auto_promote_validated,
                exclude_reviewed_events,
                pipeline_mode,
                pipeline_llm_concurrency,
                pipeline_llm_requests_per_minute,
            )
            effective_pipeline = dict(pipeline or {})
            pipeline_overrides = {
                "mode": pipeline_mode,
                "download_concurrency": pipeline_download_concurrency,
                "document_parse_concurrency": (
                    pipeline_document_parse_concurrency
                ),
                "llm_concurrency": pipeline_llm_concurrency,
                "llm_requests_per_minute": pipeline_llm_requests_per_minute,
                "progress_interval_seconds": (
                    pipeline_progress_interval_seconds
                ),
            }
            effective_pipeline.update({
                key: value for key, value in pipeline_overrides.items()
                if value is not None
            })
            result = await _ca_task_target("corporate_action_resolution_service", "analyze_cninfo_corporate_action_candidates")(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                source_event_keys=source_event_keys,
                max_events=int(max_events),
                target_offset=int(target_offset),
                profile=profile,
                verifier_profile=verifier_profile,
                resume=bool(resume),
                dry_run=bool(dry_run),
                download_documents=bool(download_documents),
                run_ocr=bool(run_ocr),
                refresh_documents=bool(refresh_documents),
                discover_candidates=bool(discover_candidates),
                auto_promote_validated=bool(auto_promote_validated),
                exclude_reviewed_events=bool(exclude_reviewed_events),
                pipeline=effective_pipeline,
                sample_limit=int(sample_limit),
            )
            if not dry_run:
                result.setdefault("backtest_stages", {})[
                    "canonical_corporate_actions"
                ] = await get_run_backtest_stage(
                    "canonical_corporate_actions",
                    CanonicalCorporateActionProjector(
                        get_quote_database_path()
                    ).project,
                    instrument_ids=instrument_ids,
                    source_event_keys=source_event_keys,
                )
            get_scheduler_logger().info(
                "[Scheduler] CNInfo corporate-action LLM resolution completed: "
                "status=%s targets=%s processed=%s analyzed=%s validated=%s "
                "auto_eligible=%s auto_promoted=%s auto_skipped=%s auto_failed=%s "
                "machine_rework=%s quick_review=%s deep_review=%s remaining_review=%s "
                "budget_overruns=%s document_failures=%s errors=%s next_offset=%s",
                result.get("status"),
                (result.get("targets") or {}).get("batch_events", 0),
                (result.get("counts") or {}).get("processed", 0),
                (result.get("counts") or {}).get("analyzed", 0),
                (result.get("counts") or {}).get("validated_candidates", 0),
                (result.get("auto_promotion") or {}).get("eligible", 0),
                (result.get("auto_promotion") or {}).get("promoted", 0),
                (result.get("auto_promotion") or {}).get("skipped", 0),
                (result.get("auto_promotion") or {}).get("failed", 0),
                ((result.get("review_workload") or {}).get("tiers") or {}).get(
                    "machine_rework", 0
                ),
                ((result.get("review_workload") or {}).get("tiers") or {}).get(
                    "quick_review", 0
                ),
                ((result.get("review_workload") or {}).get("tiers") or {}).get(
                    "deep_review", 0
                ),
                (result.get("review_workload") or {}).get(
                    "remaining_manual_review", 0
                ),
                (result.get("llm_metrics") or {}).get(
                    "provider_output_budget_overruns", 0
                ),
                (result.get("counts") or {}).get("document_failures", 0),
                (result.get("counts") or {}).get("errors", 0),
                (result.get("targets") or {}).get("next_target_offset"),
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股巨潮公司行动公告正文解析",
                        "status": result.get("status"),
                        "content": _format_cninfo_corporate_action_llm_report(result),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception("[Scheduler] CNInfo corporate-action LLM resolution failed: %s", exc)
            return {
                "status": "failed", "operation": task_id, "dry_run": bool(dry_run),
                "production_isolation": True,
                "raw_observation_modified": False,
                "production_factor_modified": False,
                "error": str(exc), "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_cninfo_corporate_action_llm_incremental(
        self,
        lookback_days: int = 14,
        exchanges: Optional[List[str]] = None,
        max_events: int = 100,
        profile: str = "semantic_extraction",
        verifier_profile: str = "corporate_action_semantic_verification",
        resume: bool = True,
        dry_run: bool = True,
        download_documents: bool = True,
        run_ocr: bool = False,
        refresh_documents: bool = False,
        auto_promote_validated: bool = True,
        exclude_reviewed_events: bool = True,
        window_before_days: int = 30,
        window_after_days: int = 30,
        max_window_days: int = 180,
        max_anchor_gap_days: int = 60,
        page_size: int = 30,
        max_pages: int = 5,
        request_interval_seconds: float = 0.5,
        per_event_timeout_sec: int = 60,
        classify_titles_with_llm: bool = True,
        title_classification_profile: str = "corporate_action_title_classification",
        title_max_titles_per_request: int = 80,
        title_max_concurrency: int = 50,
        pipeline: Optional[Dict[str, Any]] = None,
        sample_limit: int = 20,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Default-disabled daily unresolved-event governance entry point."""
        end = get_shanghai_time().date()
        start = end - timedelta(days=max(1, int(lookback_days)))
        return await self.a_share_cninfo_corporate_action_resolution_governance(
            start_date=start,
            end_date=end,
            exchanges=exchanges or ["SSE", "SZSE"],
            scopes=["inventory", "discovery", "resolution"],
            max_events=max_events,
            target_offset=0,
            profile=profile,
            verifier_profile=verifier_profile,
            resume=resume,
            dry_run=dry_run,
            download_documents=download_documents,
            run_ocr=run_ocr,
            refresh_documents=refresh_documents,
            auto_promote_validated=auto_promote_validated,
            exclude_reviewed_events=exclude_reviewed_events,
            window_before_days=window_before_days,
            window_after_days=window_after_days,
            max_window_days=max_window_days,
            max_anchor_gap_days=max_anchor_gap_days,
            page_size=page_size,
            max_pages=max_pages,
            request_interval_seconds=request_interval_seconds,
            per_event_timeout_sec=per_event_timeout_sec,
            classify_titles_with_llm=classify_titles_with_llm,
            title_classification_profile=title_classification_profile,
            title_max_titles_per_request=title_max_titles_per_request,
            title_max_concurrency=title_max_concurrency,
            pipeline=pipeline,
            sample_limit=sample_limit,
            job_config=job_config,
        )


    async def a_share_cninfo_corporate_action_resolution_governance(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        scopes: Optional[List[str]] = None,
        max_events: int = 100,
        target_offset: int = 0,
        profile: str = "semantic_extraction",
        verifier_profile: str = "corporate_action_semantic_verification",
        resume: bool = True,
        dry_run: bool = True,
        download_documents: bool = True,
        run_ocr: bool = False,
        refresh_documents: bool = False,
        auto_promote_validated: bool = True,
        exclude_reviewed_events: bool = True,
        retry_evidence_unavailable: bool = False,
        window_before_days: int = 30,
        window_after_days: int = 30,
        max_window_days: int = 180,
        max_anchor_gap_days: int = 60,
        page_size: int = 30,
        max_pages: int = 5,
        request_interval_seconds: float = 0.5,
        per_event_timeout_sec: int = 60,
        classify_titles_with_llm: bool = True,
        title_classification_profile: str = "corporate_action_title_classification",
        title_max_titles_per_request: int = 80,
        title_max_concurrency: int = 50,
        pipeline: Optional[Dict[str, Any]] = None,
        pipeline_mode: Optional[str] = None,
        pipeline_download_concurrency: Optional[int] = None,
        pipeline_document_parse_concurrency: Optional[int] = None,
        pipeline_llm_concurrency: Optional[int] = None,
        pipeline_llm_requests_per_minute: Optional[int] = None,
        pipeline_progress_interval_seconds: Optional[float] = None,
        sample_limit: int = 20,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Run bounded full-market CNInfo unresolved-date governance."""
        task_id = "a_share_cninfo_corporate_action_resolution_governance"
        self._active_tasks.add(task_id)
        try:
            effective_pipeline = dict(pipeline or {})
            pipeline_overrides = {
                "mode": pipeline_mode,
                "download_concurrency": pipeline_download_concurrency,
                "document_parse_concurrency": (
                    pipeline_document_parse_concurrency
                ),
                "llm_concurrency": pipeline_llm_concurrency,
                "llm_requests_per_minute": pipeline_llm_requests_per_minute,
                "progress_interval_seconds": (
                    pipeline_progress_interval_seconds
                ),
            }
            effective_pipeline.update({
                key: value for key, value in pipeline_overrides.items()
                if value is not None
            })
            result = await _ca_task_target("corporate_action_resolution_service", "govern_cninfo_corporate_action_resolutions")(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                source_event_keys=source_event_keys,
                scopes=scopes,
                max_events=int(max_events),
                target_offset=int(target_offset),
                profile=profile,
                verifier_profile=verifier_profile,
                resume=bool(resume),
                dry_run=bool(dry_run),
                download_documents=bool(download_documents),
                run_ocr=bool(run_ocr),
                refresh_documents=bool(refresh_documents),
                auto_promote_validated=bool(auto_promote_validated),
                exclude_reviewed_events=bool(exclude_reviewed_events),
                retry_evidence_unavailable=bool(retry_evidence_unavailable),
                window_before_days=int(window_before_days),
                window_after_days=int(window_after_days),
                max_window_days=int(max_window_days),
                max_anchor_gap_days=int(max_anchor_gap_days),
                page_size=int(page_size),
                max_pages=int(max_pages),
                request_interval_seconds=float(request_interval_seconds),
                per_event_timeout_sec=int(per_event_timeout_sec),
                classify_titles_with_llm=bool(classify_titles_with_llm),
                title_classification_profile=title_classification_profile,
                title_max_titles_per_request=int(
                    title_max_titles_per_request
                ),
                title_max_concurrency=int(title_max_concurrency),
                pipeline=effective_pipeline,
                sample_limit=int(sample_limit),
            )
            if not dry_run:
                result.setdefault("backtest_stages", {})[
                    "canonical_corporate_actions"
                ] = await get_run_backtest_stage(
                    "canonical_corporate_actions",
                    CanonicalCorporateActionProjector(
                        get_quote_database_path()
                    ).project,
                    instrument_ids=instrument_ids,
                    source_event_keys=source_event_keys,
                )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股 CNInfo 公司行动日期闭环治理",
                        "status": result.get("status"),
                        "content": _format_cninfo_resolution_governance_report(result),
                        "detail_messages": _format_cninfo_problem_detail_messages(
                            result,
                            title="CNInfo 公司行动治理异常明细",
                        ),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] CNInfo resolution governance failed: %s", exc
            )
            return {
                "status": "failed",
                "operation": task_id,
                "dry_run": bool(dry_run),
                "production_isolation": True,
                "error": str(exc),
                "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_cninfo_corporate_action_resolution_reset(
        self,
        start_date: Union[str, date, datetime],
        end_date: Union[str, date, datetime],
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        source_event_keys: Optional[List[str]] = None,
        include_unanchored: bool = False,
        dry_run: bool = True,
        confirm_reset: bool = False,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Preview or execute the bounded non-resolved governance reset."""
        task_id = "a_share_cninfo_corporate_action_resolution_reset"
        self._active_tasks.add(task_id)
        try:
            result = await _ca_task_target("corporate_action_resolution_service", "reset_cninfo_corporate_action_resolution_governance")(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                source_event_keys=source_event_keys,
                include_unanchored=bool(include_unanchored),
                dry_run=bool(dry_run),
                confirm_reset=bool(confirm_reset),
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股 CNInfo 公司行动治理数据重置",
                        "status": result.get("status"),
                        "content": _format_cninfo_resolution_reset_report(result),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] CNInfo resolution reset failed: %s", exc
            )
            return {
                "status": "failed",
                "operation": task_id,
                "dry_run": bool(dry_run),
                "confirmed": bool(confirm_reset),
                "production_isolation": True,
                "error": str(exc),
                "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)


    async def a_share_cninfo_corporate_action_daily_sync(
        self,
        start_date: Optional[Union[str, date, datetime]] = None,
        end_date: Optional[Union[str, date, datetime]] = None,
        exchanges: Optional[List[str]] = None,
        instrument_ids: Optional[List[str]] = None,
        rolling_days: int = 7,
        announcement_schedule_mode: str = "trading_day",
        announcement_overlap_days: int = 2,
        announcement_page_size: int = 30,
        announcement_max_pages: int = 240,
        event_lookahead_days: int = 14,
        candidate_limit: int = 1000,
        safety_sweep_size: int = 100,
        tdx_refresh_mode: str = "targeted",
        tdx_rotating_sample_size: int = 100,
        request_interval_seconds: float = 0.5,
        per_instrument_timeout_sec: int = 60,
        build_canonical: bool = False,
        maintain_promoted_canonical: bool = True,
        series_version: str = "a_share_cninfo_primary_v1",
        anomaly_llm_enabled: bool = True,
        anomaly_llm_max_events: int = 50,
        anomaly_llm_profile: str = "semantic_extraction",
        anomaly_llm_verifier_profile: str = (
            "corporate_action_semantic_verification"
        ),
        anomaly_llm_download_documents: bool = True,
        anomaly_llm_run_ocr: bool = False,
        anomaly_llm_auto_promote_validated: bool = True,
        anomaly_llm_title_max_concurrency: int = 50,
        anomaly_llm_pipeline_mode: str = "async",
        anomaly_llm_pipeline_llm_concurrency: int = 50,
        anomaly_llm_pipeline_download_concurrency: int = 8,
        anomaly_llm_pipeline_document_parse_concurrency: int = 8,
        anomaly_llm_pipeline_progress_interval_seconds: float = 30.0,
        announcement_xdxr_llm_mode: str = "active",
        announcement_xdxr_llm_profile: str = "semantic_extraction",
        announcement_xdxr_llm_requests_per_minute: int = 0,
        announcement_xdxr_low_likelihood: float = 0.15,
        announcement_xdxr_high_likelihood: float = 0.80,
        announcement_xdxr_confidence_floor: float = 0.70,
        announcement_xdxr_max_cases: int = 20,
        announcement_xdxr_max_announcements_per_case: int = 5,
        job_config: Optional[JobConfig] = None,
    ) -> Dict[str, Any]:
        """Refresh incremental CNInfo candidates and affected factor paths."""
        task_id = "a_share_cninfo_corporate_action_daily_sync"
        self._active_tasks.add(task_id)
        try:
            await worker_context.yield_checkpoint(
                phase="cninfo_ca_daily_sync_start",
                completed=0,
                total=3,
            )
            result = await _ca_task_target("corporate_action_observation_service", "maintain_a_share_cninfo_primary_factors")(
                start_date=start_date,
                end_date=end_date,
                exchanges=exchanges,
                instrument_ids=instrument_ids,
                rolling_days=int(rolling_days),
                announcement_schedule_mode=announcement_schedule_mode,
                announcement_overlap_days=int(announcement_overlap_days),
                announcement_page_size=int(announcement_page_size),
                announcement_max_pages=int(announcement_max_pages),
                event_lookahead_days=int(event_lookahead_days),
                candidate_limit=int(candidate_limit),
                safety_sweep_size=int(safety_sweep_size),
                tdx_refresh_mode=tdx_refresh_mode,
                tdx_rotating_sample_size=int(tdx_rotating_sample_size),
                request_interval_seconds=float(request_interval_seconds),
                per_instrument_timeout_sec=int(per_instrument_timeout_sec),
                build_canonical=bool(build_canonical),
                maintain_promoted_canonical=bool(
                    maintain_promoted_canonical
                ),
                series_version=series_version,
                anomaly_llm_enabled=bool(anomaly_llm_enabled),
                anomaly_llm_max_events=int(anomaly_llm_max_events),
                anomaly_llm_profile=anomaly_llm_profile,
                anomaly_llm_verifier_profile=anomaly_llm_verifier_profile,
                anomaly_llm_download_documents=bool(
                    anomaly_llm_download_documents
                ),
                anomaly_llm_run_ocr=bool(anomaly_llm_run_ocr),
                anomaly_llm_auto_promote_validated=bool(
                    anomaly_llm_auto_promote_validated
                ),
                anomaly_llm_title_max_concurrency=int(
                    anomaly_llm_title_max_concurrency
                ),
                anomaly_llm_pipeline_mode=anomaly_llm_pipeline_mode,
                anomaly_llm_pipeline_llm_concurrency=int(
                    anomaly_llm_pipeline_llm_concurrency
                ),
                anomaly_llm_pipeline_download_concurrency=int(
                    anomaly_llm_pipeline_download_concurrency
                ),
                anomaly_llm_pipeline_document_parse_concurrency=int(
                    anomaly_llm_pipeline_document_parse_concurrency
                ),
                anomaly_llm_pipeline_progress_interval_seconds=float(
                    anomaly_llm_pipeline_progress_interval_seconds
                ),
                announcement_xdxr_llm_mode=announcement_xdxr_llm_mode,
                announcement_xdxr_llm_profile=announcement_xdxr_llm_profile,
                announcement_xdxr_llm_requests_per_minute=(
                    announcement_xdxr_llm_requests_per_minute
                ),
                announcement_xdxr_low_likelihood=float(
                    announcement_xdxr_low_likelihood
                ),
                announcement_xdxr_high_likelihood=float(
                    announcement_xdxr_high_likelihood
                ),
                announcement_xdxr_confidence_floor=float(
                    announcement_xdxr_confidence_floor
                ),
                announcement_xdxr_max_cases=int(
                    announcement_xdxr_max_cases
                ),
                announcement_xdxr_max_announcements_per_case=int(
                    announcement_xdxr_max_announcements_per_case
                ),
            )
            await worker_context.yield_checkpoint(
                phase="cninfo_ca_daily_sync_canonical",
                completed=1,
                total=3,
            )
            result.setdefault("backtest_stages", {})[
                "canonical_corporate_actions"
            ] = await get_run_backtest_stage(
                "canonical_corporate_actions",
                CanonicalCorporateActionProjector(
                    get_quote_database_path()
                ).project,
                instrument_ids=instrument_ids,
            )
            await worker_context.yield_checkpoint(
                phase="cninfo_ca_daily_sync_report",
                completed=2,
                total=3,
            )
            if self.telegram_enabled:
                await self._send_task_report(
                    report_data={
                        "name": "A 股 CNInfo/TDX 公司行动日更",
                        "status": result.get("status"),
                        "content": _format_cninfo_primary_factor_report(result),
                        "result": result,
                    },
                    report_type="maintenance_report",
                    task_name=task_id,
                    job_config=job_config,
                )
            await worker_context.yield_checkpoint(
                phase="cninfo_ca_daily_sync_done",
                completed=3,
                total=3,
            )
            return result
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] CNInfo corporate-action daily sync failed: %s", exc
            )
            # 统一使用报告系统发送失败通知
            if self.telegram_enabled:
                try:
                    await self._send_task_report(
                        report_data={
                            "name": "A 股 CNInfo/TDX 公司行动日更",
                            "status": "failed",
                            "error_message": str(exc),
                        },
                        report_type="maintenance_report",
                        task_name=task_id,
                        job_config=job_config,
                    )
                except Exception as notify_exc:
                    get_scheduler_logger().error(
                        "[Scheduler] Failed to send CNInfo daily-sync "
                        "failure report: %s",
                        notify_exc,
                    )
            return {
                "status": "failed",
                "operation": task_id,
                "production_isolation": True,
                "error": str(exc),
                "errors": [str(exc)],
            }
        finally:
            self._active_tasks.discard(task_id)
