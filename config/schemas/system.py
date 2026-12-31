"""Pydantic v2 schemas for system, logging, telegram, monitor, cache, and report configs."""

from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class _DomainModel(BaseModel):
    model_config = ConfigDict(extra="allow", frozen=True)


class SystemSettings(_DomainModel):
    """Schema for ``config/00_sys.json`` (``sys_config``)."""

    pid_file: str = Field(default="log/process.pid", min_length=1)
    lock_file: str = Field(default="log/process.lock", min_length=1)
    single_instance: bool = True
    cleanup_on_startup: bool = True
    persistent_pids: Dict[str, str] = Field(default_factory=dict)


class LogRotationSettings(_DomainModel):
    enabled: bool = True
    type: str = "size"
    max_bytes_mb: int = Field(default=50, ge=1)
    backup_count: int = Field(default=10, ge=0)


class FileLoggingSettings(_DomainModel):
    enabled: bool = True
    directory: str = Field(default="log", min_length=1)
    filename: str = Field(default="sys.log", min_length=1)
    system_filename: str = Field(default="sys.log", min_length=1)
    task_filename: str = Field(default="task.log", min_length=1)
    access_filename: str = Field(default="access.log", min_length=1)
    rotation: Optional[LogRotationSettings] = None


class ConsoleLoggingSettings(_DomainModel):
    enabled: bool = True
    level: Optional[str] = "INFO"
    colored: bool = True


class LoggingModuleSettings(_DomainModel):
    level: str = "INFO"
    enabled: bool = True

    @field_validator("level")
    @classmethod
    def _validate_level(cls, value: str) -> str:
        upper = str(value).strip().upper()
        if upper not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"Unsupported log level: {value!r}")
        return upper


class PerformanceMonitoringSettings(_DomainModel):
    enabled: bool = True
    slow_operation_threshold_seconds: Optional[float] = Field(default=2.0, ge=0.0)
    slow_operation_threshold: Optional[float] = Field(default=None, ge=0.0)
    log_memory_usage: bool = True
    collect_metrics: bool = True


class LoggingSettings(_DomainModel):
    """Schema for ``config/01_log.json`` (``logging_config``)."""

    level: str = "INFO"
    format: str = "[%(levelname)s][%(asctime)s][%(filename)s:%(lineno)d] - %(message)s"
    date_format: str = "%Y-%m-%d %H:%M:%S"
    file_config: FileLoggingSettings = Field(default_factory=FileLoggingSettings)
    console_config: ConsoleLoggingSettings = Field(default_factory=ConsoleLoggingSettings)
    modules: Dict[str, LoggingModuleSettings] = Field(default_factory=dict)
    performance_monitoring: PerformanceMonitoringSettings = Field(
        default_factory=PerformanceMonitoringSettings
    )

    @field_validator("level")
    @classmethod
    def _validate_level(cls, value: str) -> str:
        upper = str(value).strip().upper()
        if upper not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"Unsupported log level: {value!r}")
        return upper


class ServiceRestartSettings(_DomainModel):
    enabled: bool = False
    mode: str = "self_exit"
    service_name: str = "quote-system.service"
    systemctl_path: str = "systemctl"
    use_sudo: bool = False
    delay_seconds: float = Field(default=2.0, ge=0.0)
    timeout_seconds: float = Field(default=15.0, ge=0.0)
    exit_code: int = 1


class TelegramOpsSettings(_DomainModel):
    service_restart: ServiceRestartSettings = Field(default_factory=ServiceRestartSettings)


class TelegramIntervalsSettings(_DomainModel):
    tg_msg_retry_interval: float = Field(default=3.0, ge=0.0)
    tg_msg_retry_times: int = Field(default=5, ge=0)
    tg_msg_attempt_timeout_seconds: float = Field(default=65.0, gt=0.0)
    tg_connect_timeout: float = Field(default=30.0, gt=0.0)
    tg_auto_reconnect: bool = True
    tg_max_reconnect_attempts: int = Field(default=5, ge=0)
    tg_reconnect_delay: float = Field(default=10.0, ge=0.0)


class TelegramSettings(_DomainModel):
    """Schema for ``config/02_tg.json`` (``telegram_config``; secrets env-injected)."""

    enabled: bool = False
    api_id: str = ""
    api_hash: str = ""
    bot_token: str = ""
    chat_id: List[str] = Field(default_factory=list)
    chat_ids: List[str] = Field(default_factory=list)
    session_name: str = "MsgBot"
    connection_retries: int = Field(default=3, ge=0)
    retry_delay: float = Field(default=5.0, ge=0.0)
    flood_sleep_threshold: int = Field(default=60, ge=0)
    auto_reconnect: bool = True
    timeout: float = Field(default=30.0, gt=0.0)
    ops: TelegramOpsSettings = Field(default_factory=TelegramOpsSettings)
    intervals: TelegramIntervalsSettings = Field(default_factory=TelegramIntervalsSettings)

    @field_validator("api_id", mode="before")
    @classmethod
    def _coerce_api_id(cls, value: Any) -> str:
        return "" if value is None else str(value)

    @field_validator("chat_id", "chat_ids", mode="before")
    @classmethod
    def _coerce_chat_list(cls, value: Any) -> List[str]:
        if value is None:
            return []
        if isinstance(value, str):
            return [item.strip() for item in value.split(",") if item.strip()]
        return [str(item) for item in value]


class MonitorAlertThresholds(_DomainModel):
    max_execution_time: float = Field(default=300.0, gt=0.0)
    max_failure_rate: float = Field(default=0.1, ge=0.0, le=1.0)
    max_consecutive_failures: int = Field(default=3, ge=1)


class MonitorSettings(_DomainModel):
    """Schema for ``config/06_monitor.json`` (``monitor_config``)."""

    enabled: bool = True
    max_history_size: int = Field(default=1000, ge=1)
    startup_delay: float = Field(default=2.0, ge=0.0)
    min_wait_time: float = Field(default=1.0, ge=0.0)
    alert_thresholds: MonitorAlertThresholds = Field(default_factory=MonitorAlertThresholds)


class CacheSettings(_DomainModel):
    """Schema for ``config/08_cache.json`` (``cache_config``)."""

    enabled: bool = True
    max_memory_mb: int = Field(default=512, ge=1)
    default_ttl_seconds: int = Field(default=3600, ge=0)


class ReportTemplateSection(_DomainModel):
    name: Optional[str] = None
    type: str = Field(min_length=1)
    content: Optional[str] = None
    data_source: Optional[str] = None
    fields: Optional[List[str]] = None
    title: Optional[str] = None
    condition: Optional[str] = None


class ReportTemplateConfig(_DomainModel):
    name: Optional[str] = None
    title: Optional[str] = None
    emoji: Optional[str] = None
    output_format: str = "telegram"
    enabled: bool = True
    sections: List[ReportTemplateSection] = Field(default_factory=list)


class ReportSettings(_DomainModel):
    """Schema for ``config/09_report.json`` (``report_config``)."""

    templates: Dict[str, ReportTemplateConfig] = Field(default_factory=dict)
    formats: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    field_labels: Dict[str, str] = Field(default_factory=dict)


__all__ = [
    "CacheSettings",
    "ConsoleLoggingSettings",
    "FileLoggingSettings",
    "LogRotationSettings",
    "LoggingModuleSettings",
    "LoggingSettings",
    "MonitorAlertThresholds",
    "MonitorSettings",
    "PerformanceMonitoringSettings",
    "ReportSettings",
    "ReportTemplateConfig",
    "ReportTemplateSection",
    "ServiceRestartSettings",
    "SystemSettings",
    "TelegramIntervalsSettings",
    "TelegramOpsSettings",
    "TelegramSettings",
]
