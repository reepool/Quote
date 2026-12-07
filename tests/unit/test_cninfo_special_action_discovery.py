from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from data_manager import DataManager
from data_sources.cninfo_announcement_title_llm import (
    TITLE_CLASSIFICATION_PROMPT_VERSION,
    TITLE_CLASSIFICATION_SCHEMA_VERSION,
)
from data_sources.cninfo_special_action_resolution import (
    announcement_match_reasons,
    build_search_target,
    classify_cninfo_announcement_title_prefilter,
    deterministic_title_match,
    period_mismatch_reason,
)
from research.announcements import (
    AnnouncementAttachment,
    AnnouncementRecord,
    AnnouncementRouteResult,
    AnnouncementScanResult,
    build_announcement_key,
)


class _FakeAnnouncementService:
    def __init__(
        self,
        *,
        status="success",
        is_complete=True,
        errors=(),
        stop_reason=None,
        title="股权分置改革方案实施公告",
    ):
        self.status = status
        self.is_complete = is_complete
        self.errors = tuple(errors)
        self.stop_reason = stop_reason
        self.title = title

    def acquire(self, query, *, selectors=None):
        record = AnnouncementRecord(
            source="cninfo",
            source_announcement_id="120220001",
            announcement_key=build_announcement_key("cninfo", "120220001"),
            title=self.title,
            published_at="2006-06-09T08:00:00+08:00",
            market=query.scope.market,
            exchange=query.scope.exchange,
            symbols=(query.scope.symbol or "600108",),
            raw_payload={"announcementId": "120220001"},
            attachments=(
                AnnouncementAttachment(
                    source_url="finalpage/2006-06-09/120220001.PDF",
                    resolved_url=(
                        "https://static.cninfo.com.cn/"
                        "finalpage/2006-06-09/120220001.PDF"
                    ),
                ),
            ),
        )
        reasons = []
        for selector in selectors or ():
            reasons.extend(selector(record) or ())
        selected = (record.with_selection_reasons(reasons),) if reasons else ()
        scan_result = AnnouncementScanResult(
            source="cninfo",
            query=query.for_source("cninfo"),
            status=self.status,
            records=(record,),
            selected_records=selected,
            announcements_seen=1,
            pages_scanned=1,
            requests_made=1,
            is_complete=self.is_complete,
            stop_reason=self.stop_reason,
            errors=self.errors,
        )
        return AnnouncementRouteResult(
            query=query,
            status=self.status,
            selected_source="cninfo",
            scan_result=scan_result,
            attempts=(),
            fallback_used=False,
            fallback_reason=None,
        )


def _event_row(
    instrument_id="600108.SH",
    source_event_key="event-1",
    announcement_date=date(2006, 6, 9),
    record_date=date(2006, 6, 12),
):
    return {
        "instrument_id": instrument_id,
        "source_profile": "cninfo_dividend",
        "source_event_key": source_event_key,
        "announcement_date": announcement_date,
        "record_date": record_date,
        "ex_date": None,
        "capitalization_shares_per_share": 0.34,
        "bonus_shares_per_share": 0.68,
        "cash_dividend_per_share": 0.03581058,
        "description": "10送6.8转增3.4股派0.3581058元",
        "quality_status": "partial_missing_ex_date",
        "raw_payload_json": '{"分红类型": "股改分红"}',
    }


def test_interim_event_does_not_match_annual_notice_title():
    row = {
        **_event_row(),
        "fiscal_period": "1992半年报",
        "description": "10送2股派0.5元",
    }
    target = build_search_target(
        row,
        trading_days=[
            date(1992, 11, 7),
            date(1992, 11, 10),
            date(1993, 5, 28),
            date(1993, 5, 31),
        ],
    )
    assert target is not None
    assert announcement_match_reasons(
        target,
        "深圳市赛格达声股份有限公司1992年度分红派息公告",
    ) == []


def test_annual_event_still_matches_annual_notice_title():
    row = {
        **_event_row(),
        "fiscal_period": "1992年报",
        "description": "10送2股",
        "raw_payload_json": "{}",
    }
    target = build_search_target(
        row,
        trading_days=[
            date(1993, 5, 28),
            date(1993, 5, 31),
        ],
    )
    assert target is not None
    reasons = announcement_match_reasons(
        target,
        "深圳市赛格达声股份有限公司1992年度分红派息公告",
    )
    assert reasons


def test_period_mismatch_reason_is_available_for_stale_audit_rows():
    assert period_mismatch_reason(
        "1992半年报",
        "深圳市赛格达声股份有限公司1992年度分红派息公告",
    ) == "period_mismatch:interim_event_with_annual_notice"


def test_period_mismatch_normalizes_fullwidth_years():
    assert period_mismatch_reason(
        "1992年报",
        "公司１９９３年度权益分派实施公告",
    ) == "period_mismatch:fiscal_year=1992:title_year=1993"


def test_annual_event_rejects_annual_worded_interim_notice():
    assert period_mismatch_reason(
        "2006年报",
        "公司2006年度中期权益分派实施公告",
    ) == "period_mismatch:annual_event_with_interim_notice"


def test_deterministic_title_match_exposes_rejection_reason():
    decision = deterministic_title_match(
        "missing_date_distribution",
        "1992半年报",
        "达声93年配股说明书重要提示",
        "mixed_distribution",
    )
    assert decision["status"] == "rejected"
    assert decision["reason"] == (
        "incompatible_action_term:rights_issue_for_non_rights_event"
    )


def test_llm_title_gate_does_not_treat_exclusion_words_as_authoritative():
    row = {
        **_event_row(),
        "fiscal_period": "2005年报",
        "description": "10送2股",
        "raw_payload_json": "{}",
    }
    target = build_search_target(
        row,
        trading_days=[date(2024, 6, 20), date(2024, 6, 21)],
    )
    assert target is not None
    decision = deterministic_title_match(
        target.event_class,
        row["fiscal_period"],
        "关于取消原方案并实施调整后权益安排的公告",
        row.get("action_type"),
    )
    assert decision["status"] == "accepted"
    assert decision["lexical_match"] is False
    assert decision["lexical_exclusion_hits"] == ["取消"]
    assert announcement_match_reasons(
        target,
        "关于取消原方案并实施调整后权益安排的公告",
    ) == []


@pytest.mark.parametrize(
    ("title", "reason"),
    [
        ("公司2025年年度报告", "annual_report"),
        ("股权分置改革相关股东会议表决结果公告", "voting_result"),
        ("关于重大资产重组问询函回复的公告", "reply"),
        ("第五届董事会第三次会议决议公告", "board_material"),
        ("关于独立董事辞职的公告", "independent_director_material"),
        ("监事会换届公告", "supervisory_board_material"),
        ("临时股东大会公告", "shareholder_meeting_material"),
        ("关于股权分置改革方案获国资委批准的公告", "sasac_approval"),
    ],
)
def test_cninfo_title_prefilter_excludes_non_implementation_documents(
    title,
    reason,
):
    decision = classify_cninfo_announcement_title_prefilter(title)

    assert decision["excluded"] is True
    assert decision["reason"] == reason


def test_cninfo_title_prefilter_keeps_implementation_notice_with_board_word():
    decision = classify_cninfo_announcement_title_prefilter(
        "董事会关于股权分置改革方案实施公告"
    )

    assert decision["excluded"] is False
    assert decision["protected_markers"] == ["实施公告"]


def test_cninfo_title_prefilter_keeps_generic_scheme_implementation_notice():
    decision = classify_cninfo_announcement_title_prefilter(
        "董事会关于股权分置改革方案实施的公告"
    )

    assert decision["excluded"] is False
    assert decision["protected_markers"] == ["方案实施"]


@pytest.mark.parametrize(
    ("title", "protected_marker"),
    [
        ("股权分置改革表决结果暨实施公告", "实施公告"),
        ("关于法律意见书及方案实施完成的公告", "实施完成"),
    ],
)
def test_cninfo_title_prefilter_keeps_combined_implementation_notice(
    title,
    protected_marker,
):
    decision = classify_cninfo_announcement_title_prefilter(title)

    assert decision["excluded"] is False
    assert decision["protected_markers"] == [protected_marker]


def _manager(event_rows=None, adjacent_rows=None, announcement_service=None):
    manager = DataManager()
    manager.db_ops = Mock()
    normalized_event_rows = list(event_rows or [_event_row()])
    normalized_adjacent_rows = list(
        adjacent_rows
        if adjacent_rows is not None
        else [{
            "instrument_id": "600108.SH",
            "announcement_date": date(2006, 6, 9),
            "record_date": date(2006, 6, 12),
        }]
    )

    async def execute_read_query(query, _params):
        if (
            "FROM corporate_action_observations" in query
            and "source_profile IN" in query
        ):
            return normalized_event_rows
        return normalized_adjacent_rows

    manager.db_ops.execute_read_query = AsyncMock(side_effect=execute_read_query)
    manager.db_ops.get_trading_days = AsyncMock(
        return_value=[
            date(2006, 6, 9),
            date(2006, 6, 12),
            date(2006, 6, 13),
            date(2006, 6, 14),
        ]
    )
    manager.db_ops.save_corporate_action_effective_date_evidence = AsyncMock(
        return_value={
            "inserted": 1,
            "changed": 0,
            "unchanged": 0,
            "failed": 0,
        }
    )
    manager._build_official_announcement_acquisition_service = Mock(
        return_value=announcement_service or _FakeAnnouncementService()
    )
    storage = Mock()
    storage.start_ingestion_run = Mock(return_value=42)
    storage.finish_ingestion_run = Mock()
    storage.upsert_announcement_scan_state = Mock(return_value={"status": "success"})
    storage.store_announcement_audit = Mock()
    manager._require_research_storage = Mock(return_value=storage)
    manager._announcement_test_storage = storage
    return manager


def _title_llm_response(
    *,
    announcement_id="120220001",
    relevance="relevant",
    role=None,
    event_applicability="effectful",
):
    role = role or (
        "compensation_share_distribution"
        if relevance != "unrelated"
        else "periodic_report"
    )
    return SimpleNamespace(
        data={
            "schema_version": TITLE_CLASSIFICATION_SCHEMA_VERSION,
            "events": [{
                "source_event_key": "event-1",
                "event_applicability": event_applicability,
                "applicability_reason": "The structured event has share effects",
                "classifications": [{
                    "announcement_id": announcement_id,
                    "relevance": relevance,
                    "announcement_role": role,
                    "confidence": 0.97,
                    "reason": "Semantic title decision",
                }],
            }],
        },
        model="fake-model",
        request_hash="request-hash",
        response_hash="response-hash",
        request_id="request-id",
        latency_ms=10,
        attempt_count=1,
    )


@pytest.mark.asyncio
async def test_discovery_dry_run_scans_candidates_but_does_not_write():
    manager = _manager()

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE", "BSE"],
        instrument_ids=["600108.SH"],
        dry_run=True,
        max_events=10,
        title_max_concurrency=99,
    )

    assert result["status"] == "dry_run"
    assert result["parameters"]["scanned_exchanges"] == ["SSE"]
    assert result["parameters"]["excluded_exchanges"] == ["BSE"]
    assert result["parameters"]["title_max_concurrency"] == 50
    assert result["title_classification"]["max_concurrency"] == 50
    assert result["evidence"]["candidate_count"] == 1
    assert result["evidence"]["resolved_count"] == 0
    manager.db_ops.save_corporate_action_effective_date_evidence.assert_not_awaited()
    manager._announcement_test_storage.upsert_announcement_scan_state.assert_not_called()
    manager._announcement_test_storage.store_announcement_audit.assert_not_called()
    manager._announcement_test_storage.start_ingestion_run.assert_not_called()
    manager._announcement_test_storage.finish_ingestion_run.assert_not_called()


@pytest.mark.asyncio
async def test_discovery_filters_exact_source_event_keys():
    manager = _manager()

    await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        source_event_keys=["event-1"],
        dry_run=True,
        max_events=10,
    )

    query, params = manager.db_ops.execute_read_query.await_args_list[0].args
    assert "source_event_key IN" in query
    assert "quality_status = 'partial_missing_ex_date'" not in query
    assert params["source_event_key_0"] == "event-1"


@pytest.mark.asyncio
async def test_explicit_complete_event_builds_semantic_search_target():
    row = {
        **_event_row(),
        "quality_status": "structured_complete",
        "ex_date": date(2006, 6, 13),
    }
    manager = _manager(event_rows=[row])

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="2026-07-07",
        end_date="2026-07-21",
        exchanges=["SSE"],
        source_event_keys=["event-1"],
        dry_run=True,
        max_events=1,
    )

    assert result["targets"]["searchable_events"] == 1
    assert result["targets"]["skipped_without_bounded_anchor"] == 0


def test_all_partial_quality_states_can_build_search_targets():
    row = {
        **_event_row(),
        "quality_status": "partial_zero_actual_allocation",
    }

    assert build_search_target(row) is not None


@pytest.mark.asyncio
async def test_discovery_write_persists_candidate_only():
    manager = _manager()

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        instrument_ids=["600108.SH"],
        dry_run=False,
        max_events=10,
    )

    assert result["status"] == "success"
    rows = manager.db_ops.save_corporate_action_effective_date_evidence.await_args.args[0]
    assert rows[0]["resolution_status"] == "candidate"
    assert rows[0]["effective_date"] is None
    storage = manager._announcement_test_storage
    storage.upsert_announcement_scan_state.assert_called_once()
    state_kwargs = storage.upsert_announcement_scan_state.call_args.kwargs
    assert state_kwargs["scan_result"].query.purpose_key == (
        "a_share_cninfo_special_action_discovery"
    )
    assert state_kwargs["metadata"]["business_domain"] == "corporate_action"
    assert state_kwargs["metadata"]["business_run_id"] == result[
        "ingestion_run_id"
    ]
    storage.store_announcement_audit.assert_called_once()
    audit_kwargs = storage.store_announcement_audit.call_args.kwargs
    assert audit_kwargs["purpose_key"] == "a_share_cninfo_special_action_discovery"
    assert audit_kwargs["instrument_id"] == "600108.SH"
    assert audit_kwargs["symbol"] == "600108"
    assert audit_kwargs["ingestion_run_id"] == 42
    assert audit_kwargs["record"].announcement_key == "cninfo:120220001"
    assert audit_kwargs["record"].raw_payload == {
        "announcementId": "120220001"
    }
    assert "event_class:share_reform" in audit_kwargs[
        "record"
    ].selection_reasons
    assert result["announcement_governance"] == {
        "ingestion_run_id": 42,
        "scan_states_persisted": 1,
        "audits_persisted": 1,
        "errors": 0,
    }
    storage.finish_ingestion_run.assert_called_once()
    assert storage.finish_ingestion_run.call_args.kwargs["status"] == "success"


@pytest.mark.asyncio
async def test_discovery_governance_failure_is_partial_but_keeps_domain_write():
    manager = _manager()
    manager._announcement_test_storage.upsert_announcement_scan_state.side_effect = (
        RuntimeError("research storage unavailable")
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        instrument_ids=["600108.SH"],
        dry_run=False,
        max_events=10,
    )

    assert result["status"] == "partial"
    assert result["announcement_governance"]["errors"] == 1
    assert result["evidence"]["candidate_count"] == 1
    manager.db_ops.save_corporate_action_effective_date_evidence.assert_awaited_once()
    assert any(
        "announcement_governance_persistence_failed" in item["error"]
        for item in result["errors"]
    )


@pytest.mark.asyncio
async def test_discovery_incomplete_scan_persists_diagnostics_and_is_partial():
    manager = _manager(
        announcement_service=_FakeAnnouncementService(
            status="degraded",
            is_complete=False,
            stop_reason="max_pages_reached",
        )
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        instrument_ids=["600108.SH"],
        dry_run=False,
        max_events=10,
    )

    assert result["status"] == "partial"
    state_result = manager._announcement_test_storage.upsert_announcement_scan_state.call_args.kwargs[
        "scan_result"
    ]
    assert state_result.status == "degraded"
    assert state_result.cursor_commit_allowed is False
    assert any(
        "announcement_scan_incomplete" in item["error"]
        for item in result["errors"]
    )


@pytest.mark.asyncio
async def test_discovery_domain_write_failure_closes_governance_run():
    manager = _manager()
    manager.db_ops.save_corporate_action_effective_date_evidence.side_effect = (
        RuntimeError("domain database unavailable")
    )

    with pytest.raises(RuntimeError, match="domain database unavailable"):
        await manager.discover_cninfo_special_action_effective_dates(
            start_date="1990-12-19",
            end_date="2026-07-18",
            exchanges=["SSE"],
            instrument_ids=["600108.SH"],
            dry_run=False,
            max_events=10,
        )

    finish = manager._announcement_test_storage.finish_ingestion_run
    finish.assert_called_once()
    assert finish.call_args.kwargs["status"] == "failed"
    assert "corporate_action_evidence_write_failed" in finish.call_args.kwargs[
        "error_message"
    ]


@pytest.mark.asyncio
async def test_discovery_exposes_deterministic_continuation_offset():
    event_rows = [
        _event_row(),
        _event_row(
            instrument_id="600109.SH",
            source_event_key="event-2",
            announcement_date=date(2007, 6, 9),
            record_date=date(2007, 6, 12),
        ),
    ]
    manager = _manager(event_rows=event_rows)

    first = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        max_events=1,
        target_offset=0,
    )

    assert first["status"] == "partial"
    assert first["targets"]["searchable_events"] == 2
    assert first["targets"]["batch_events"] == 1
    assert first["targets"]["next_target_offset"] == 1

    manager = _manager(event_rows=event_rows)
    second = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        max_events=1,
        target_offset=1,
    )

    assert second["status"] == "success"
    assert second["targets"]["batch_events"] == 1
    assert second["targets"]["has_more"] is False
    saved = manager.db_ops.save_corporate_action_effective_date_evidence.await_args.args[0]
    assert saved[0]["source_event_key"] == "event-2"


@pytest.mark.asyncio
async def test_discovery_excludes_unanchored_window_outside_requested_range(
):
    row = {
        **_event_row(announcement_date=None, record_date=None),
        "fiscal_period": "1995年度",
    }
    manager = _manager(
        event_rows=[row],
        adjacent_rows=[
            {"instrument_id": "600108.SH", "ex_date": date(1995, 10, 1)},
            {"instrument_id": "600108.SH", "ex_date": date(1996, 2, 1)},
        ],
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="2020-01-01",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=True,
    )

    assert result["targets"]["searchable_events"] == 0
    assert result["targets"]["skipped_outside_range"] == 1
    assert result["evidence"]["candidate_count"] == 0


@pytest.mark.asyncio
async def test_exact_event_key_can_resolve_a_late_observation_outside_range():
    manager = _manager()

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="2026-07-07",
        end_date="2026-07-21",
        exchanges=["SSE"],
        source_event_keys=["event-1"],
        dry_run=True,
        max_events=1,
    )

    assert result["targets"]["searchable_events"] == 1
    assert result["targets"]["skipped_outside_range"] == 0


@pytest.mark.asyncio
async def test_discovery_reports_event_key_for_unbounded_anchor():
    row = {
        **_event_row(announcement_date=None, record_date=None),
        "fiscal_period": None,
        "share_arrival_date": None,
    }
    manager = _manager(event_rows=[row], adjacent_rows=[])

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=True,
    )

    assert result["targets"]["skipped_without_bounded_anchor"] == 1
    assert result["skipped_samples"] == [{
        "instrument_id": "600108.SH",
        "source_event_key": "event-1",
        "reason": "unbounded_anchor",
    }]


@pytest.mark.asyncio
async def test_llm_title_discovery_accepts_compensation_share_without_keywords():
    manager = _manager(
        announcement_service=_FakeAnnouncementService(
            title="重大资产重组业绩承诺补偿股份赠与实施完成公告"
        )
    )
    client = SimpleNamespace(
        complete=AsyncMock(return_value=_title_llm_response())
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=True,
        classify_titles_with_llm=True,
        title_llm_client=client,
    )

    assert result["status"] == "dry_run"
    assert result["evidence"]["candidate_count"] == 1
    assert result["title_classification"]["status"] == "success"
    assert result["title_classification"]["max_concurrency"] == 50
    assert result["title_classification"]["peak_concurrency"] == 1
    assert result["target_samples"][0]["classification_samples"][0][
        "announcement_role"
    ] == "compensation_share_distribution"
    manager.db_ops.save_corporate_action_effective_date_evidence.assert_not_awaited()


@pytest.mark.asyncio
async def test_llm_title_discovery_persists_before_publishing_ready_event():
    manager = _manager()
    client = SimpleNamespace(
        complete=AsyncMock(return_value=_title_llm_response())
    )
    order = []

    async def save_evidence(rows, *, ingestion_run_id):
        order.append(("saved", rows[0]["source_event_key"]))
        return {
            "inserted": 1,
            "changed": 0,
            "unchanged": 0,
            "failed": 0,
        }

    async def on_event_ready(payload):
        order.append(("ready", payload["source_event_key"]))

    manager.db_ops.save_corporate_action_effective_date_evidence = AsyncMock(
        side_effect=save_evidence
    )
    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        title_llm_client=client,
        on_event_ready=on_event_ready,
    )

    assert result["status"] == "success"
    assert order == [("saved", "event-1"), ("ready", "event-1")]
    assert manager.db_ops.save_corporate_action_effective_date_evidence.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("event_applicability", ["non_effective", "scope_mismatch"])
async def test_terminal_title_applicability_is_not_published_for_resolution(
    event_applicability,
):
    manager = _manager()
    client = SimpleNamespace(
        complete=AsyncMock(return_value=_title_llm_response(
            event_applicability=event_applicability,
        ))
    )
    on_event_ready = AsyncMock()

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        title_llm_client=client,
        on_event_ready=on_event_ready,
    )

    assert result["status"] == "success"
    assert result["evidence"]["candidate_count"] == 1
    on_event_ready.assert_not_awaited()


@pytest.mark.asyncio
async def test_llm_title_discovery_persists_unrelated_as_rejected_evidence():
    manager = _manager(
        announcement_service=_FakeAnnouncementService(title="股票简称变更公告")
    )
    client = SimpleNamespace(
        complete=AsyncMock(
            return_value=_title_llm_response(relevance="unrelated")
        )
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        title_llm_client=client,
    )

    assert result["status"] == "success"
    assert result["evidence"]["candidate_count"] == 0
    assert result["evidence"]["rejected_count"] == 1
    rows = manager.db_ops.save_corporate_action_effective_date_evidence.await_args.args[0]
    assert rows[0]["resolution_status"] == "rejected"
    assert rows[0]["raw_payload"]["title_classification"]["relevance"] == (
        "unrelated"
    )
    manager._announcement_test_storage.store_announcement_audit.assert_not_called()


@pytest.mark.asyncio
async def test_title_prefilter_skips_llm_and_persists_rejected_lineage():
    manager = _manager(
        announcement_service=_FakeAnnouncementService(
            title="公司2025年年度报告"
        )
    )
    client = SimpleNamespace(complete=AsyncMock())

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        title_llm_client=client,
    )

    assert result["status"] == "success"
    assert result["title_prefilter"]["excluded_count"] == 1
    assert result["title_classification"]["status"] == "not_required"
    client.complete.assert_not_awaited()
    rows = (
        manager.db_ops.save_corporate_action_effective_date_evidence
        .await_args.args[0]
    )
    assert rows[0]["resolution_status"] == "rejected"
    assert rows[0]["raw_payload"]["title_prefilter"]["reason"] == (
        "annual_report"
    )


@pytest.mark.asyncio
async def test_relevant_context_title_is_rejected_from_semantic_candidates():
    manager = _manager(
        announcement_service=_FakeAnnouncementService(title="年度利润分配预案")
    )
    client = SimpleNamespace(
        complete=AsyncMock(return_value=_title_llm_response(
            relevance="relevant",
            role="dividend_plan",
        ))
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        title_llm_client=client,
    )

    assert result["evidence"]["candidate_count"] == 0
    assert result["evidence"]["rejected_count"] == 1
    rows = manager.db_ops.save_corporate_action_effective_date_evidence.await_args.args[0]
    assert rows[0]["resolution_status"] == "rejected"
    assert result["target_samples"][0]["scan_complete"] is True


@pytest.mark.asyncio
async def test_llm_relevant_but_lexically_unfamiliar_title_is_selected():
    manager = _manager(
        announcement_service=_FakeAnnouncementService(
            title="关于本公司股东回报事项执行结果的公告"
        )
    )
    client = SimpleNamespace(
        complete=AsyncMock(return_value=_title_llm_response(
            relevance="relevant",
            role="implementation",
        ))
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        title_llm_client=client,
    )

    assert result["evidence"]["candidate_count"] == 1
    assert result["evidence"]["rejected_count"] == 0
    rows = manager.db_ops.save_corporate_action_effective_date_evidence.await_args.args[0]
    assert rows[0]["resolution_status"] == "candidate"
    assert rows[0]["raw_payload"]["deterministic_match"] == {
        "status": "accepted",
        "reason": None,
    }
    diagnostics = rows[0]["raw_payload"]["lexical_diagnostics"]
    assert diagnostics[0] == "event_class:share_reform"
    assert not any(item.startswith("action_term:") for item in diagnostics)


@pytest.mark.asyncio
async def test_announcement_scan_scope_is_unique_per_event_window():
    manager = _manager()
    client = SimpleNamespace(
        complete=AsyncMock(return_value=_title_llm_response())
    )

    await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        title_llm_client=client,
    )

    call = manager._announcement_test_storage.upsert_announcement_scan_state.call_args
    scope = call.kwargs["scan_result"].query.scope
    assert scope.source_options["source_event_key"] == "event-1"
    assert scope.source_options["window_index"] == 1
    assert scope.source_options["search_start_date"]
    assert scope.source_options["search_end_date"]
    audit_call = (
        manager._announcement_test_storage.store_announcement_audit.call_args
    )
    assert audit_call.kwargs["scope_key"] == scope.scope_key
    assert audit_call.kwargs["context_metadata"]["source_event_key"] == "event-1"
    assert audit_call.kwargs["context_metadata"]["selection_reasons"]


@pytest.mark.asyncio
async def test_llm_title_coverage_error_is_retryable_and_writes_no_evidence():
    manager = _manager()
    client = SimpleNamespace(
        complete=AsyncMock(
            return_value=_title_llm_response(announcement_id="invented")
        )
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=True,
        classify_titles_with_llm=True,
        title_llm_client=client,
    )

    assert result["status"] == "partial"
    assert result["evidence"]["classified_count"] == 0
    assert result["title_classification"]["status"] == "partial"
    assert result["title_classification"]["event_errors"] == 1
    assert "title_classification_failed" in result["errors"][0]["error"]
    assert result["target_samples"][0]["scan_complete"] is False
    manager.db_ops.save_corporate_action_effective_date_evidence.assert_not_awaited()


def _persisted_title_evidence_row(
    *,
    source_event_key="event-1",
    evidence_key="120220001",
    title="股权分置改革方案实施公告",
    resolution_status="candidate",
    prompt_version=TITLE_CLASSIFICATION_PROMPT_VERSION,
    schema_version=TITLE_CLASSIFICATION_SCHEMA_VERSION,
    profile="corporate_action_title_classification",
):
    import json

    return {
        "source_event_key": source_event_key,
        "evidence_key": evidence_key,
        "announcement_title": title,
        "resolution_status": resolution_status,
        "raw_payload_json": json.dumps({
            "title_classification": {
                "announcement_id": evidence_key,
                "relevance": "relevant",
                "announcement_role": "implementation",
                "confidence": 0.98,
                "reason": "Persisted classification",
            },
            "event_applicability": {
                "event_applicability": "effectful",
                "applicability_reason": "Persisted applicability",
            },
            "llm_lineage": [{
                "profile": profile,
                "prompt_version": prompt_version,
                "schema_version": schema_version,
            }],
        }, ensure_ascii=False),
    }


@pytest.mark.asyncio
async def test_llm_title_discovery_reuses_persisted_decisions_when_no_new_announcements():
    manager = _manager()
    original_query = manager.db_ops.execute_read_query.side_effect

    async def execute_read_query(query, params):
        if "FROM corporate_action_effective_date_evidence" in query:
            return [_persisted_title_evidence_row()]
        return await original_query(query, params)

    manager.db_ops.execute_read_query = AsyncMock(side_effect=execute_read_query)
    client = SimpleNamespace(complete=AsyncMock())
    on_event_ready = AsyncMock()

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        reuse_existing_title_classifications=True,
        title_llm_client=client,
        on_event_ready=on_event_ready,
    )

    assert result["status"] == "success"
    assert result["title_classification"]["status"] == "reused"
    assert result["title_classification"]["reused_event_count"] == 1
    assert result["title_classification"]["reused_title_count"] == 1
    assert result["title_classification"]["request_count"] == 0
    assert result["evidence"]["candidate_count"] == 1
    assert result["target_samples"][0]["title_classification_status"] == "reused"
    assert result["target_samples"][0]["scan_complete"] is True
    client.complete.assert_not_awaited()
    manager.db_ops.save_corporate_action_effective_date_evidence.assert_not_awaited()
    on_event_ready.assert_awaited_once_with({
        "instrument_id": "600108.SH",
        "source_event_key": "event-1",
        "candidate_count": 1,
    })


@pytest.mark.asyncio
async def test_llm_title_discovery_reclassifies_when_new_announcement_appears():
    class _TwoAnnouncementService(_FakeAnnouncementService):
        def acquire(self, query, *, selectors=None):
            base = super().acquire(query, selectors=selectors)
            extra = AnnouncementRecord(
                source="cninfo",
                source_announcement_id="120220002",
                announcement_key=build_announcement_key("cninfo", "120220002"),
                title="关于除权参考价格计算结果的补充公告",
                published_at="2006-06-10T08:00:00+08:00",
                market=query.scope.market,
                exchange=query.scope.exchange,
                symbols=(query.scope.symbol or "600108",),
                raw_payload={"announcementId": "120220002"},
                attachments=(),
            )
            records = (*base.scan_result.records, extra)
            scan_result = AnnouncementScanResult(
                source="cninfo",
                query=base.scan_result.query,
                status="success",
                records=records,
                selected_records=(),
                announcements_seen=2,
                pages_scanned=1,
                requests_made=1,
                is_complete=True,
                stop_reason=None,
                errors=(),
            )
            return AnnouncementRouteResult(
                query=base.query,
                status="success",
                selected_source="cninfo",
                scan_result=scan_result,
                attempts=(),
                fallback_used=False,
                fallback_reason=None,
            )

    manager = _manager(announcement_service=_TwoAnnouncementService())
    original_query = manager.db_ops.execute_read_query.side_effect

    async def execute_read_query(query, params):
        if "FROM corporate_action_effective_date_evidence" in query:
            # Only 120220001 was classified previously; 120220002 is new.
            return [_persisted_title_evidence_row(evidence_key="120220001")]
        return await original_query(query, params)

    manager.db_ops.execute_read_query = AsyncMock(side_effect=execute_read_query)
    two_item_response = _title_llm_response()
    two_item_response.data["events"][0]["classifications"].append({
        "announcement_id": "120220002",
        "relevance": "relevant",
        "announcement_role": "implementation",
        "confidence": 0.99,
        "reason": "New implementation pricing notice",
    })
    client = SimpleNamespace(complete=AsyncMock(return_value=two_item_response))

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        reuse_existing_title_classifications=True,
        title_llm_client=client,
    )

    assert result["status"] == "success"
    assert result["title_classification"]["status"] == "success"
    assert result["title_classification"]["reused_event_count"] == 0
    assert result["evidence"]["candidate_count"] == 2
    client.complete.assert_awaited_once()


@pytest.mark.asyncio
async def test_llm_title_discovery_reclassifies_when_prompt_version_changes():
    manager = _manager()
    original_query = manager.db_ops.execute_read_query.side_effect

    async def execute_read_query(query, params):
        if "FROM corporate_action_effective_date_evidence" in query:
            return [_persisted_title_evidence_row(prompt_version="stale.v0")]
        return await original_query(query, params)

    manager.db_ops.execute_read_query = AsyncMock(side_effect=execute_read_query)
    client = SimpleNamespace(
        complete=AsyncMock(return_value=_title_llm_response())
    )

    result = await manager.discover_cninfo_special_action_effective_dates(
        start_date="1990-12-19",
        end_date="2026-07-18",
        exchanges=["SSE"],
        dry_run=False,
        classify_titles_with_llm=True,
        reuse_existing_title_classifications=True,
        title_llm_client=client,
    )

    assert result["status"] == "success"
    assert result["title_classification"]["status"] == "success"
    assert result["title_classification"]["reused_event_count"] == 0
    client.complete.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("resume", "refresh_documents", "expected_reuse"),
    [
        (True, False, True),
        (False, False, False),
        (True, True, False),
    ],
)
async def test_analyze_candidates_enables_title_reuse_only_on_resume_without_refresh(
    resume,
    refresh_documents,
    expected_reuse,
):
    manager = DataManager()
    manager.db_ops = Mock()
    manager.db_ops.execute_read_query = AsyncMock(return_value=[])
    manager.discover_cninfo_special_action_effective_dates = AsyncMock(
        return_value={"status": "success"}
    )

    await manager.analyze_cninfo_corporate_action_candidates(
        start_date="2026-12-01",
        end_date="2026-12-11",
        exchanges=["SZSE"],
        instrument_ids=["000972.SZ"],
        max_events=1,
        resume=resume,
        refresh_documents=refresh_documents,
        discover_candidates=True,
        dry_run=True,
    )

    kwargs = (
        manager.discover_cninfo_special_action_effective_dates.await_args.kwargs
    )
    assert kwargs["reuse_existing_title_classifications"] is expected_reuse
