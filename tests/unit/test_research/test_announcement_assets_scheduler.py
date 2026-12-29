from __future__ import annotations
import hashlib
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from research.announcement_assets import (
    DAILY_UPDATE_JOB,
    LATEST_BACKFILL_JOB,
    AnnouncementAssetConfig,
    AnnouncementAssetRepository,
    AnnouncementAssetService,
    AnnualReportCronAdapter,
    AnnualReportOperatorAdapter,
    AnnualReportSchedulerCommandService,
    AuthorizationBoundaryUnavailable,
    CommandPrincipal,
    ContentAddressedBlobStore,
    EnsureRequest,
    OperationStage,
    OperationStatus,
    annual_report_scheduler_job_definitions,
    daily_schedule_fingerprint,
    latest_backfill_schedule_fingerprint,
)
from research.announcements import (
    AnnouncementAttachment,
    AnnouncementRecord,
    AnnouncementRetrievalResult,
    build_announcement_key,
)
from tests.unit.pdf_fixtures import blank_pdf


def _config(
    tmp_path: Path,
    *,
    scheduled: bool = True,
    trusted: bool = True,
) -> AnnouncementAssetConfig:
    return AnnouncementAssetConfig.from_mapping(
        {
            "enabled": True,
            "scheduled_enabled": scheduled,
            "dry_run": False,
            "active_exchanges": ["SSE"],
            "paths": {
                "filings_root": "data/filings",
                "archive_root": "data/filings/announcements",
                "temp_root": "data/filings/announcements/tmp",
                "quarantine_root": "data/filings/announcements/quarantine",
                "require_mount": False,
            },
            "storage": {
                "warning_utilization": 0.98,
                "hard_stop_utilization": 0.999,
                "free_space_reserve_bytes": 1,
                "max_attachment_bytes": 1024 * 1024,
                "unknown_length_reservation_bytes": 4096,
            },
            "discovery": {
                "max_pages": 2,
                "page_size": 10,
                "max_requests": 20,
                "max_windows": 4,
                "max_instruments": 10,
                "max_elapsed_seconds": 60,
            },
            "acquisition": {
                "source_routes": ["cninfo"],
                "normalized_categories": ["annual_report"],
                "download_concurrency": 1,
                "per_source_concurrency": 1,
            },
            "jobs": {
                "latest_backfill_manual_only": True,
                "daily_enabled": scheduled,
                "daily_cron": "15 3 * * *",
            },
            "permissions": {
                "trusted_identity_enabled": trusted,
                "operator": "annual_report_assets:operator",
                "principals": (
                    [
                        {
                            "principal": principal,
                            "token_env": token_env,
                            "scopes": ["annual_report_assets:operator"],
                        }
                        for principal, token_env in (
                            ("operator:alice", "ANNOUNCEMENT_ASSET_OPERATOR_TOKEN"),
                            ("service:annual-report-cron", "ANNOUNCEMENT_ASSET_CRON_TOKEN"),
                            ("service:cron", "ANNOUNCEMENT_ASSET_GENERIC_CRON_TOKEN"),
                        )
                    ]
                    if trusted
                    else []
                ),
            },
        },
        project_root=tmp_path,
    )


def _principal(name: str, *, permitted: bool = True, service: bool = False):
    return CommandPrincipal(
        principal_id=name,
        permissions=(
            frozenset({"annual_report_assets:operator"})
            if permitted
            else frozenset()
        ),
        service_identity=service,
    )


def _commands(tmp_path: Path, *, scheduled: bool = True, trusted: bool = True):
    tmp_path.mkdir(parents=True, exist_ok=True)
    config = _config(tmp_path, scheduled=scheduled, trusted=trusted)
    repository = AnnouncementAssetRepository(tmp_path / "research.db")
    repository.initialize_schema()
    runners = {
        DAILY_UPDATE_JOB: lambda operation: {
            "status": "success",
            "run_cutoff": "2026-08-10T03:00:00+00:00",
            "errors": (),
            "operation_id": operation.operation_id,
        },
        LATEST_BACKFILL_JOB: lambda operation: {
            "status": "partial",
            "run_cutoff": "2026-08-10T03:00:00+00:00",
            "errors": ("bounded_target_pending",),
        },
    }
    commands = AnnualReportSchedulerCommandService(
        repository=repository,
        config=config,
        config_version="announcement-assets-config.v7",
        runners=runners,
        readiness_gate=lambda job: (True, ()),
    )
    return config, repository, commands


def test_scheduler_definitions_are_independent_and_side_effect_free(tmp_path):
    config, repository, _ = _commands(tmp_path)
    definitions = annual_report_scheduler_job_definitions(config)
    assert [item.name for item in definitions] == [
        LATEST_BACKFILL_JOB,
        DAILY_UPDATE_JOB,
    ]
    assert definitions[0].manual_only is True
    assert definitions[0].timezone == config.timezone
    assert definitions[0].cadence_fingerprint == latest_backfill_schedule_fingerprint(
        config
    )
    assert definitions[1].enabled is True
    assert definitions[1].timezone == config.timezone
    assert definitions[1].overlap_days == config.discovery.overlap_days
    assert definitions[1].catch_up_max_days == config.daily_catch_up_max_days
    assert definitions[1].minimum_runs_per_calendar_day == (
        config.daily_min_runs_per_calendar_day
    )
    assert definitions[1].cadence_fingerprint == daily_schedule_fingerprint(config)
    assert repository.list_operations(limit=10) == []
    assert "business_profile" not in repr(definitions)
    assert "broker" not in repr(definitions)




def test_cron_cli_and_api_share_one_durable_run_and_audit_principals(tmp_path):
    config, repository, commands = _commands(tmp_path)
    operator = _principal("operator:alice")
    service = _principal("service:annual-report-cron", service=True)
    adapter = AnnualReportOperatorAdapter(commands)
    scope = {"run_cutoff": "2026-08-10T03:00:00+00:00"}

    cli = adapter.start(
        DAILY_UPDATE_JOB,
        principal=operator,
        adapter_kind="cli",
        scope=scope,
    )
    api = adapter.start(
        DAILY_UPDATE_JOB,
        principal=operator,
        adapter_kind="api",
        scope=scope,
    )
    cron = AnnualReportCronAdapter(commands, service).start_daily(scope=scope)
    assert cli.run_id == api.run_id == cron.run_id
    assert cli.reused is False
    assert api.reused is True and cron.reused is True
    assert cli.run_id == repository.get_operation(cli.run_id).operation_id
    persisted_scope = repository.get_operation(cli.run_id).scope
    assert persisted_scope["schedule_timezone"] == "Asia/Shanghai"
    assert persisted_scope["schedule_cron"] == config.jobs.daily_cron
    assert persisted_scope["overlap_days"] == config.discovery.overlap_days
    assert persisted_scope["catch_up_max_days"] == config.daily_catch_up_max_days
    assert persisted_scope["cadence_fingerprint"] == daily_schedule_fingerprint(config)

    audit = repository.list_job_command_audit(operation_id=cli.run_id)
    assert {row["trigger_kind"] for row in audit} == {"cli", "api", "cron"}
    assert {row["principal"] for row in audit} == {
        "operator:alice",
        "service:annual-report-cron",
    }
    assert {row["config_version"] for row in audit} == {
        "announcement-assets-config.v7"
    }

    completed = commands.execute(cli.run_id, principal=service)
    assert completed.status is OperationStatus.COMPLETED
    assert completed.outcome.value == "success"
    assert completed.progress["run_cutoff"] == "2026-08-10T03:00:00+00:00"
    history = commands.history(
        principal=operator,
        job_name=DAILY_UPDATE_JOB,
        now="2026-08-10T04:00:00+00:00",
    )
    assert history.runs[0].operation_id == cli.run_id
    assert list(history.last_successful_cutoff.values()) == [
        "2026-08-10T03:00:00+00:00"
    ]


def test_latest_backfill_operator_scope_is_manual_and_has_no_cron_contract(tmp_path):
    config, repository, commands = _commands(tmp_path)
    operator = _principal("operator:alice")
    started = AnnualReportOperatorAdapter(commands).start(
        LATEST_BACKFILL_JOB,
        principal=operator,
        adapter_kind="cli",
        scope={"as_of": "2026-08-10"},
    )
    operation = repository.get_operation(started.run_id)
    assert operation is not None
    assert operation.scope["manual_only"] is True
    assert operation.scope.get("cron") is None
    assert operation.scope["schedule_timezone"] == config.timezone
    assert operation.scope["cadence_fingerprint"] == (
        latest_backfill_schedule_fingerprint(config)
    )


def test_stop_and_resume_keep_run_id_increment_generation_and_attempt(tmp_path):
    _, repository, commands = _commands(tmp_path)
    operator = _principal("operator:alice")
    started = commands.start(
        LATEST_BACKFILL_JOB,
        principal=operator,
        trigger_kind="cli",
        scope={"as_of": "2026-08-10"},
    )
    stopped = commands.stop(started.run_id, principal=operator)
    assert stopped.status is OperationStatus.CANCELLED
    assert stopped.progress["stop_requested"] is True

    resumed = commands.resume(started.run_id, principal=operator)
    assert resumed.operation_id == started.run_id
    assert resumed.status is OperationStatus.QUEUED
    assert resumed.progress["resume_generation"] == 1
    completed = commands.execute(started.run_id, principal=operator)
    assert completed.operation_id == started.run_id
    assert completed.status is OperationStatus.COMPLETED
    assert completed.outcome.value == "partial"
    assert completed.attempt == 1
    assert [
        row["command"]
        for row in reversed(
            repository.list_job_command_audit(operation_id=started.run_id)
        )
    ] == ["start", "stop", "resume", "execute"]




def test_stale_running_job_resumes_same_id_but_live_lease_is_rejected(tmp_path):
    _, repository, commands = _commands(tmp_path)
    operator = _principal("operator:alice")
    started = commands.start(
        DAILY_UPDATE_JOB,
        principal=operator,
        trigger_kind="cli",
        scope={"run_cutoff": "2026-08-13T03:00:00+00:00"},
    )
    repository.claim_operation(
        started.run_id,
        lease_owner="dead-worker",
        lease_expires_at="2000-01-01T00:00:00+00:00",
    )
    resumed = commands.resume(started.run_id, principal=operator)
    assert resumed.operation_id == started.run_id
    assert resumed.progress["resume_generation"] == 1
    repository.claim_operation(
        started.run_id,
        lease_owner="live-worker",
        lease_expires_at="2200-01-01T00:00:00+00:00",
    )
    with pytest.raises(ValueError, match="not resumable"):
        commands.resume(started.run_id, principal=operator)


def test_control_plane_auth_fails_before_mutation(tmp_path):
    _, repository, commands = _commands(tmp_path)
    with pytest.raises(PermissionError, match="operator_permission_required"):
        commands.start(
            DAILY_UPDATE_JOB,
            principal=_principal("user:bob", permitted=False),
            trigger_kind="api",
        )
    assert repository.list_operations(limit=10) == []

    _, unavailable_repository, unavailable = _commands(
        tmp_path / "untrusted", trusted=False
    )
    with pytest.raises(
        AuthorizationBoundaryUnavailable, match="authorization_boundary_unavailable"
    ):
        unavailable.start(
            DAILY_UPDATE_JOB,
            principal=_principal("operator:alice"),
            trigger_kind="api",
        )
    assert unavailable_repository.list_operations(limit=10) == []


class _Retriever:
    def __init__(self):
        self.calls: list[str] = []

    def retrieve(self, source, attachment, *, require_pdf=False):
        self.calls.append(str(attachment.attachment_id))
        content = blank_pdf("local read")
        return AnnouncementRetrievalResult(
            source=source,
            attachment=attachment,
            status="success",
            content=content,
            content_hash=hashlib.sha256(content).hexdigest(),
            content_length=len(content),
            final_url=attachment.source_url,
            response_media_type="application/pdf",
            retrieved_at="2026-08-10T02:00:00+00:00",
            signature_status="valid_pdf",
        )


def test_disabled_cron_does_not_disable_local_reads_or_on_demand_ensure(tmp_path):
    config, repository, commands = _commands(tmp_path, scheduled=False)
    retriever = _Retriever()
    store = ContentAddressedBlobStore(config)
    store.prepare()
    service = AnnouncementAssetService(
        repository=repository,
        config=config,
        blob_store=store,
        attachment_retriever=retriever,
    )
    record = AnnouncementRecord(
        source="cninfo",
        source_announcement_id="local-original",
        announcement_key=build_announcement_key("cninfo", "local-original"),
        title="测试公司2025年年度报告",
        published_at="2026-03-20T01:00:00+00:00",
        exchange="SSE",
        symbols=("600000",),
        attachments=(
            AnnouncementAttachment(
                source_url="https://static.example/local-original.pdf",
                attachment_id="local-original",
                name="local-original.pdf",
                media_type="application/pdf",
            ),
        ),
        raw_payload={"announcementId": "local-original"},
    )
    registered = service.register_discovered_record(
        record, instrument_id="600000.SH"
    )[0]
    assert service.acquire_attachment(registered.attachment_id) is not None
    before = tuple(retriever.calls)

    definitions = annual_report_scheduler_job_definitions(config)
    assert definitions[1].enabled is False
    with pytest.raises(RuntimeError, match="daily_cron_disabled"):
        AnnualReportCronAdapter(
            commands, _principal("service:cron", service=True)
        ).start_daily()
    local = service.ensure_annual_report(
        EnsureRequest(
            instrument_id="600000.SH",
            fiscal_year=2025,
            allow_network=False,
        )
    )
    assert local.disposition.value == "local_hit"
    assert tuple(retriever.calls) == before
    assert repository.list_operations(limit=10) == []
