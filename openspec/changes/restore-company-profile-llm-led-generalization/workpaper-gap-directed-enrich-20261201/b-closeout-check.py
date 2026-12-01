"""Only new postrun/publication mechanical boundaries; no real source judgment."""
from copy import deepcopy
import importlib.util
from pathlib import Path
import socket

import pytest

HERE = Path(__file__).resolve().parent


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


publisher = load('six_gi_test_publisher', 'b-publish.py')
collector = load('six_gi_test_collector', 'b-postrun.py')
op = publisher.op


@pytest.fixture(autouse=True)
def network_denied(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError('closeout checks forbid network')
    monkeypatch.setattr(socket, 'getaddrinfo', denied)
    monkeypatch.setattr(socket.socket, 'connect', denied)
    monkeypatch.setattr(socket.socket, 'connect_ex', denied)


def test_new_helpers_do_not_change_or_enter_frozen_runtime():
    plan = op.read(op.PLAN)
    assert all(op.sha(path) == expected for path, expected in plan['runtime'].items())
    for name in ('b-postrun.py', 'b-publish.py', 'b-closeout-check.py'):
        assert str(HERE / name) not in plan['runtime']
    assert op.protected()['old_research_files_unchanged'] == 552


def test_terminal_pending_does_not_write_or_collect_inflight_material(tmp_path, monkeypatch):
    monkeypatch.setattr(collector, 'HERE', tmp_path)
    result = collector.collect(tmp_path / 'active-must-not-be-touched')
    assert result['state'] == 'pending_terminal' and result['output_written'] is False
    assert not list(tmp_path.iterdir())


def test_resource_accounting_counts_additional_physical_attempts_not_attempt_labels():
    value = collector.accounting(dict(physical_requests=3, charged_tokens=77,
        charged_cost_cny='unknown', cost_status='unknown', attempts=[
            dict(logical_request_id='a', attempt=1, usage={'total_tokens': 10}),
            dict(logical_request_id='a', attempt=1, usage=None),
            dict(logical_request_id='b', attempt=1, usage={'total_tokens': 20})]))
    assert value['recoveries'] == 1 and value['physical_requests'] == 3
    assert value['actual_supplier_total_tokens'] == 30 and value['charged_tokens'] == 77
    assert value['supplier_usage_unknown_attempts'] == 1 and value['cost_cny'] == 'unknown'


@pytest.fixture(scope='module')
def material(tmp_path_factory):
    from research.company_profile.runtime import CompanyProfileRuntimeRecordV3, CompanyProfileResearchWriter
    controlled = load('six_gi_reused_controlled_parent', 'b-offline-check.py')
    directory = tmp_path_factory.mktemp('controlled-closeout')
    row, _, after, output = controlled.controlled_supplement('000750.SZ', directory, status='partial')
    path = output / 'company_profile_common_core.v1' / (after['latest_reading_work_id'] + '.json')
    record = CompanyProfileRuntimeRecordV3.model_validate_json(path.read_text())
    review = record.workpaper.use_review.model_dump(mode='json')
    raw = record.model_copy(update={'workpaper': record.workpaper.model_copy(update={'use_review': None})})
    raw_path = CompanyProfileResearchWriter(directory / 'raw-test-only').persist(raw)
    target = dict(instrument_id='000750.SZ', raw_record_sha256=op.sha(raw_path), audit_sha256='a' * 64,
                  use_review=review)
    return row, raw, target


@pytest.mark.parametrize('status', ['resolved', 'partial', 'unresolved'])
def test_staged_safe_increment_preserves_parent_and_changes_only_explicit_gap(material, tmp_path, status):
    row, raw, original = material
    target = deepcopy(original)
    decision = target['use_review']['gap_decisions'][0]
    decision['status'] = status
    decision['remaining_questions'] = ['控制问题二仍未获得。'] if status == 'partial' else []
    safe = publisher.safe_enrichment(raw, target, row)
    after, proof = publisher.stage(tmp_path / 'stage', row, safe)
    assert proof['exact_gap_status'] == status
    assert proof['old_facts_and_restrictions_unchanged'] and proof['other_gap_active_states_unchanged']
    assert proof['query_export_fresh_equal'] and proof['new_visible_facts'] > 0
    assert after['base_work_id'] != safe.work_id and after['latest_reading_work_id'] == safe.work_id
    assert all(reading['work_id'] != raw.work_id for reading in after['readings'])
    gap = next(g for g in after['information_gaps'] if g.get('gap_resolution'))
    assert gap['active'] is (status != 'resolved')
    expected = raw.workpaper.model_dump(mode='json')
    actual = safe.workpaper.model_dump(mode='json')
    actual.pop('use_review')
    assert actual == expected, 'no authored statement/metric/model review rewritten'


@pytest.mark.parametrize('bad', ['missing_object_decision', 'different_parent_gap', 'different_parent_paper'])
def test_publication_rejects_unapproved_or_stale_binding_before_writer(material, bad):
    row, raw, original = material
    target = deepcopy(original)
    if bad == 'missing_object_decision':
        target['use_review']['decisions'] = []
    elif bad == 'different_parent_gap':
        target['use_review']['gap_decisions'][0]['parent_gap_sha256'] = '0' * 64
    else:
        target['use_review']['gap_decisions'][0]['parent_workpaper_sha256'] = '0' * 64
    with pytest.raises((AssertionError, ValueError)):
        publisher.safe_enrichment(raw, target, row)


def test_source_checked_qualitative_answer_can_resolve_gap_while_subject_remains_limited(material, tmp_path):
    row, raw, original = material
    target = deepcopy(original)
    target['use_review']['decisions'][0]['subject_scope_restriction'] = '控制测试保留主体范围不确定；定性原文仍有源。'
    decision = target['use_review']['gap_decisions'][0]
    decision.update(status='resolved', remaining_questions=[])
    safe = publisher.safe_enrichment(raw, target, row)
    after, proof = publisher.stage(tmp_path / 'stage', row, safe)
    entries = [entry for entry in after['facts'] if entry['reading_work_id'] == safe.work_id and entry['fact']]
    assert entries and all(entry['state'] == 'limited' for entry in entries)
    assert all(entry['fact']['subject_scope'] == 'unclear' for entry in entries)
    assert proof['exact_gap_status'] == 'resolved'
    assert next(g for g in after['information_gaps'] if g.get('gap_resolution'))['active'] is False
