"""Pydantic v2 schema for ``config/05_scheduler.json`` (``scheduler_config``)."""

from __future__ import annotations

from typing import Any, Dict, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

JobLifecycleState = Literal["active", "manual_only", "retired"]
JobCategory = Literal["prod_daily", "prod_weekly", "manual_ops", "retired"]


class _DomainModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class JobTriggerConfig(_DomainModel):
    """Schedule trigger definition (cron or interval)."""

    type: Literal["cron", "interval"]
    day_of_week: Optional[str] = None
    day: Optional[str | int] = None
    hour: Optional[int | str] = None
    minute: Optional[int | str] = None
    second: Optional[int | str] = None
    weeks: Optional[int] = Field(default=None, ge=0)
    days: Optional[int] = Field(default=None, ge=0)
    hours: Optional[int] = Field(default=None, ge=0)
    minutes: Optional[int] = Field(default=None, ge=0)
    seconds: Optional[int] = Field(default=None, ge=0)


class JobConfig(_DomainModel):
    """First-class typed scheduler job definition with explicit lifecycle state.

    When ``lifecycle_state`` is absent in legacy ``05_scheduler.json`` entries,
    it is derived deterministically:
    - ``manual_only=True`` -> ``"manual_only"``
    - otherwise -> ``"active"`` (a paused job with ``enabled=False`` is NOT
      retired; only explicit ``lifecycle_state="retired"`` or membership in
      ``retired_jobs`` marks a job as retired).
    """

    enabled: bool = True
    manual_only: bool = False
    lifecycle_state: JobLifecycleState = "active"
    category: Optional[JobCategory] = None
    description: str = ""
    operator_note: Optional[str] = None
    report: bool = False
    pre_run_notify: bool = False
    max_instances: Optional[int] = Field(default=None, ge=1)
    misfire_grace_time: Optional[int] = Field(default=None, ge=0)
    coalesce: Optional[bool] = None
    sync_mode: Optional[str] = None
    trigger: Optional[JobTriggerConfig] = None
    parameters: Dict[str, Any] = Field(default_factory=dict)
    dependencies: Dict[str, Any] = Field(default_factory=dict)
    change_watermark: Optional[Dict[str, Any]] = None

    @model_validator(mode="before")
    @classmethod
    def _derive_lifecycle_state(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        if data.get("lifecycle_state") is not None:
            return data
        enriched = dict(data)
        manual_only = bool(enriched.get("manual_only", False))
        enriched["lifecycle_state"] = "manual_only" if manual_only else "active"
        return enriched


class RetiredJobNotice(_DomainModel):
    """Declarative notice emitted when callers reference a retired job entry."""

    lifecycle_state: Literal["retired"] = "retired"
    replacement: Optional[str] = None
    message: str = Field(min_length=1)
    notice: Optional[str] = None
    reason: Optional[str] = None
    retired_at: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def _normalize_message(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        if data.get("message"):
            return data
        enriched = dict(data)
        fallback = str(enriched.get("notice") or enriched.get("reason") or "").strip()
        if fallback:
            enriched["message"] = fallback
        return enriched


class WorkerIsolationSettings(_DomainModel):
    default_run_on_main_loop: bool = True
    heartbeat_seconds: float = Field(default=300.0, gt=0.0)
    shutdown_grace_seconds: float = Field(default=30.0, ge=0.0)


class SchedulerSettings(_DomainModel):
    """Schema for ``config/05_scheduler.json`` (``scheduler_config``)."""

    enabled: bool = True
    timezone: str = Field(default="Asia/Shanghai", min_length=1)
    max_instances: int = Field(default=10, ge=1)
    misfire_grace_time: int = Field(default=300, ge=0)
    coalesce: bool = True
    monitor_startup_delay: float = Field(default=3.0, ge=0.0)
    market_close_delay_minutes: int = Field(default=15, ge=0)
    worker_isolation: WorkerIsolationSettings = Field(default_factory=WorkerIsolationSettings)
    jobs: Dict[str, JobConfig] = Field(default_factory=dict)
    retired_jobs: Dict[str, RetiredJobNotice] = Field(default_factory=dict)

    def resolve_job_lifecycle(self, job_id: str) -> Optional[JobLifecycleState]:
        """Return canonical lifecycle state for ``job_id``, checking retired registry first."""
        if job_id in self.retired_jobs:
            return "retired"
        job = self.jobs.get(job_id)
        return job.lifecycle_state if job is not None else None

    def get_retired_notice(self, job_id: str) -> Optional[RetiredJobNotice]:
        """Return declarative migration notice for a retired job ID, if registered."""
        return self.retired_jobs.get(job_id)


__all__ = [
    "JobCategory",
    "JobConfig",
    "JobLifecycleState",
    "JobTriggerConfig",
    "RetiredJobNotice",
    "SchedulerSettings",
    "WorkerIsolationSettings",
]
