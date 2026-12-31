"""Domain adapter mixin for annual-report assets and company profile jobs."""

from __future__ import annotations

import hashlib
import time as time_module
from datetime import datetime
from typing import Any, Dict, List, Optional

from scheduler.adapters.base import (
    _domain_task_target,
    get_asyncio,
    get_config_manager,
    get_data_manager,
    get_scheduler_logger,
)
from scheduler.job_config import JobConfig
from scheduler.report_formatters_research import _annual_report_asset_report_data
from utils import worker_context


class ResearchCompanyAdapterMixin:
    """Thin scheduler adapter methods for company profile and annual report jobs."""


    async def _run_annual_report_asset_job(
        self,
        *,
        job_name: str,
        runner,
        job_config: Optional[JobConfig],
    ) -> bool:
        """Execute one durable shared-asset command and publish its result."""
        get_scheduler_logger().info(
            "[Scheduler] Starting shared annual-report asset job: %s",
            job_name,
        )
        started_at = time_module.monotonic()
        try:
            result = await runner()
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] Shared annual-report asset job failed: %s",
                job_name,
            )
            result = {
                "schema_version": "annual_report_asset_job_execution.v1",
                "job_name": job_name,
                "status": "failed",
                "outcome": "failed",
                "diagnostics": {
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                },
            }
        result = {
            **result,
            "scheduler_elapsed_seconds": round(
                time_module.monotonic() - started_at,
                6,
            ),
        }
        await self._send_task_report(
            report_data=_annual_report_asset_report_data(job_name, result),
            report_type="annual_report_asset_report",
            task_name=job_name,
            job_config=job_config,
        )
        return bool(
            result.get("status") == "completed"
            and result.get("outcome") in {"success", "partial"}
        )


    async def annual_report_asset_latest_backfill(
        self,
        as_of: Optional[str] = None,
        bounds: Optional[Dict[str, int]] = None,
        trigger_kind: Optional[str] = None,
        operator_principal: Optional[str] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """Run the manual-only latest-effective annual-report bootstrap."""
        return await self._run_annual_report_asset_job(
            job_name="annual_report_asset_latest_backfill",
            runner=lambda: _domain_task_target("announcement_asset_orchestration_service", "run_annual_report_asset_latest_backfill")(
                as_of=as_of,
                bounds=bounds,
                trigger_kind=trigger_kind or "manual",
                **({"principal_id": operator_principal}
                   if operator_principal is not None else {}),
            ),
            job_config=job_config,
        )


    async def annual_report_asset_daily_update(
        self,
        timezone: Optional[str] = None,
        overlap_days: Optional[int] = None,
        catch_up_max_days: Optional[int] = None,
        minimum_runs_per_calendar_day: Optional[int] = None,
        universe_refresh_cadence: Optional[str] = None,
        run_cutoff: Optional[str] = None,
        bounds: Optional[Dict[str, int]] = None,
        trigger_kind: Optional[str] = None,
        operator_principal: Optional[str] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """Run bounded daily discovery, reconciliation, and attachment upkeep."""
        expected_schedule = {
            "timezone": timezone,
            "overlap_days": overlap_days,
            "catch_up_max_days": catch_up_max_days,
            "minimum_runs_per_calendar_day": minimum_runs_per_calendar_day,
            "universe_refresh_cadence": universe_refresh_cadence,
        }
        effective_trigger = (
            trigger_kind
            or (
                "manual"
                if job_config is not None and job_config.manual_only
                else "cron"
            )
        )
        principal_id = (
            operator_principal
            if effective_trigger != "cron"
            else "service:annual-report-asset-scheduler"
        )
        await worker_context.yield_checkpoint(
            phase="annual_report_asset_daily_update_start",
            completed=0,
            total=2,
        )

        async def _run_daily_update() -> Dict[str, Any]:
            await worker_context.yield_checkpoint(
                phase="annual_report_asset_daily_update_execute",
                completed=1,
                total=2,
            )
            return await _domain_task_target("announcement_asset_orchestration_service", "run_annual_report_asset_daily_update")(
                run_cutoff=run_cutoff,
                bounds=bounds,
                trigger_kind=effective_trigger,
                expected_schedule=expected_schedule,
                **({"principal_id": principal_id} if principal_id is not None else {}),
            )

        ok = await self._run_annual_report_asset_job(
            job_name="annual_report_asset_daily_update",
            runner=_run_daily_update,
            job_config=job_config,
        )
        await worker_context.yield_checkpoint(
            phase="annual_report_asset_daily_update_done",
            completed=2,
            total=2,
        )
        return ok


    async def company_profile_common_core(
        self,
        action: str = "preview",
        knowledge_cutoff: Optional[str] = None,
        instrument_ids: Optional[List[str]] = None,
        max_items: int = 2,
        token_budget: int = 50000,
        max_elapsed_seconds: float = 300.0,
        reason: str = "operator_request",
        output_directory: Optional[str] = None,
        job_config: Optional[JobConfig] = None,
        execution_plan_file: Optional[str] = None,
    ) -> bool:
        """Forward legacy actions or an explicit workpaper execution-plan file."""
        task_id = "company_profile_common_core"
        self._active_tasks.add(task_id)
        try:
            from research.company_profile.operations import (
                DEFAULT_CHECKPOINT_ROOT,
                DEFAULT_OUTPUT_ROOT,
                execute_published_task,
            )

            storage = getattr(get_data_manager(), "research_storage", None)
            if storage is None:
                raise RuntimeError("research storage is not initialized")
            shared_asset_access = None
            getter = getattr(get_data_manager(), "_get_announcement_asset_access", None)
            if callable(getter):
                try:
                    shared_asset_access = getter(initialize_schema=False)
                except Exception as exc:
                    get_scheduler_logger().warning(
                        "[Scheduler] Official annual-report access unavailable: %s",
                        exc,
                    )
            if execution_plan_file is not None:
                from research.company_profile.task_entry import execute_configured_task

                result = await execute_configured_task(action=action, storage=storage,
                    execution_plan_file=execution_plan_file, shared_asset_access=shared_asset_access,
                    output_directory=output_directory, reason=reason)
            elif str(action).strip().lower() in {"first_read", "review_batch", "enrich"}:
                raise ValueError("company-profile first_read/review_batch/enrich requires execution_plan_file")
            else:
                result = await execute_published_task(
                    action=action,
                    storage=storage,
                    output_root=DEFAULT_OUTPUT_ROOT,
                    checkpoint_root=DEFAULT_CHECKPOINT_ROOT,
                    shared_asset_access=shared_asset_access,
                    knowledge_cutoff=knowledge_cutoff,
                    instrument_ids=instrument_ids,
                    max_items=max_items,
                    token_budget=token_budget,
                    max_elapsed_seconds=max_elapsed_seconds,
                    reason=reason,
                    output_directory=output_directory,
                )
            status = str(result.get("state") or "failed")
            normalized_action = str(action or "").strip().lower()
            if normalized_action in {"preview", "status", "pause", "query"}:
                success = status in {
                    "idle",
                    "completed",
                    "paused",
                    "stop_requested",
                    "running",
                    "incomplete",
                    "found",
                    "not_found",
                }
            elif normalized_action == "export":
                success = status in {"completed", "idle"}
            else:
                success = status in {"completed", "paused"}
            await self._send_task_report(
                report_data={
                    "name": "公司画像通用骨架任务报告",
                    "status": "success" if success else "error",
                    "tasks_completed": int(
                        (result.get("queue") or {}).get("completed") or 0
                    ),
                    "duration": "N/A",
                    "maintenance_tasks": [
                        {
                            "task_name": task_id,
                            "status": f"{result.get('action')} {status}",
                        }
                    ],
                    "company_profile_common_core": result,
                },
                report_type="maintenance_report",
                task_name="公司画像通用骨架任务",
                job_config=job_config,
            )
            return success
        except Exception as exc:
            get_scheduler_logger().exception(
                "[Scheduler] Company-profile common-core task failed: %s", exc
            )
            await self._send_task_report(
                report_data={
                    "name": "公司画像通用骨架任务报告",
                    "status": "error",
                    "tasks_completed": 0,
                    "duration": "N/A",
                    "maintenance_tasks": [
                        {"task_name": task_id, "status": str(exc)}
                    ],
                },
                report_type="maintenance_report",
                task_name="公司画像通用骨架任务",
                job_config=job_config,
            )
            return False
        finally:
            self._active_tasks.discard(task_id)


    async def company_profile_annual_batch_sync(
        self,
        job_config: JobConfig | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """公司画像全市场年报批量处理（薄转发到 research.company_profile.batch_service）。"""
        from research.company_profile.batch_service import (
            run_company_profile_annual_batch,
        )
        from utils import worker_context

        task_id = "company_profile_annual_batch_sync"
        self._active_tasks.add(task_id)

        async def _send_progress(message: str) -> None:
            if not self.telegram_enabled or not self.bot:
                return

            async def _deliver() -> None:
                await self.bot.send_task_notification(
                    message,
                    task_name=task_id,
                    level="info",
                )

            if worker_context.get_current_run_state() is not None:
                await worker_context.run_on_main_loop(_deliver)
            else:
                await _deliver()

        try:
            result = await run_company_profile_annual_batch(
                progress_callback=_send_progress,
                notify_on_complete=False,
                **kwargs,
            )
            await self._send_task_report(
                report_data={
                    "name": "公司画像全市场批量处理",
                    "status": result.get("status", "failed"),
                    "content": result.get("summary", ""),
                    "result": result,
                },
                report_type="maintenance_report",
                task_name=task_id,
                job_config=job_config,
            )
            return result
        except get_asyncio().CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - report top-level scheduler failure
            get_scheduler_logger().exception(
                "[Scheduler] %s failed: %s", task_id, exc
            )
            failure = {
                "status": "failed",
                "error": f"{type(exc).__name__}: {exc}",
            }
            await self._send_task_report(
                report_data={
                    "name": "公司画像全市场批量处理",
                    "status": "failed",
                    "content": f"❌ 公司画像全市场批量处理失败: `{exc}`",
                    "result": failure,
                },
                report_type="maintenance_report",
                task_name=task_id,
                job_config=job_config,
            )
            return failure
        finally:
            self._active_tasks.discard(task_id)
