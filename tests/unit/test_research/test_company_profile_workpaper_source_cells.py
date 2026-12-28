"""Observed wrapped cells and source qualifications, without model calls."""
import copy

import pytest

from research.company_profile.workpaper import (
    WorkpaperEvidence, WorkpaperFact, WorkpaperMetric, WorkpaperSpan,
    _check_fact_source, _source_number_cells, _wrapped_table_cells,
)


TABLE = (
    "主营业务分行业情况\n单位：元 币种：人民币\n"
    " 分行业             营业收入          营业成本              毛利率\n"
    " 科技园区             418,710,800.     341,118,587.1             18.53          35.15          112.60     减少    29.68\n"
    " 开发                          51                  7                                                     个百分点\n"
    " 科技园区             30,105,192.4     14,372,966.79             52.26          11.60           17.02      减少    2.21\n"
    " 运营                           8                                                                        个百分点\n"
)


def metric(**updates):
    return {"name": "营业收入", "raw_value": "418,710,800.51", "value": "418710800.51",
            "unit": "元", "source_unit": "元", "currency": "CNY",
            "subject_scope": "consolidated_group", "period": "2025", **updates}


def source_check(data, quote=TABLE):
    evidence = WorkpaperEvidence(evidence_id="table", document_version="source-v1",
        section_path=("管理层讨论", "主营业务分析"), physical_pages=(15,),
        source_spans=(WorkpaperSpan(page=15, start=0, end=len(quote), quote=quote),))
    fact = WorkpaperFact(fact_id="business-revenue", text="原表业务收入。",
        subject_scope="consolidated_group", period="2025", evidence_ids=("table",),
        metrics=(WorkpaperMetric.model_validate(data),))
    _check_fact_source(fact, {"table": evidence}, check_units=True)
    return fact, evidence


@pytest.mark.parametrize("spelling,raw,value", [
    ("1,050, 506", "1,050,506", "1050506"),
    ("1,   050,       506", "1,050,506", "1050506"),
    ("368.                         97", "368.97", "368.97"),
    ("13.\u00a02", "13.2", "13.2"),
])
def test_same_line_punctuation_recovers_one_number_without_changing_source(spelling, raw, value):
    quote = "经营数据\n单位：元\n营业收入  " + spelling + "\n"
    data = metric(raw_value=raw, value=value)
    original = copy.deepcopy(data)
    fact, evidence = source_check(data, quote)
    assert fact.metrics[0].raw_value == raw and data == original
    assert evidence.source_spans[0].quote == quote
    recovered = next(c for c in _source_number_cells(quote) if c[0] == raw)
    assert quote[recovered[1]:recovered[2]] == spelling


@pytest.mark.parametrize("spelling", ["1 050 506", "1,050,\n506", "368.\n97", "1, 25", "1,050,507"])
def test_number_recovery_does_not_flatten_columns_lines_or_change_digits(spelling):
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(raw_value="1,050,506", value="1050506"), "单位：元\n收入  " + spelling + "\n")


@pytest.mark.parametrize("quote", [
    "单位：元\n非经常性损益合计  (8,995)\n",
    "（人民币元）\n非经常性损益合计  （8,   995）\n",
    "营业收入合计  502,171  353,272  (37, 083)  1,050,506\n",
])
def test_accounting_parentheses_preserve_negative_value_and_original_coordinates(quote):
    raw = "-37,083" if "37," in quote else "-8,995"
    fact, evidence = source_check(metric(raw_value=raw, value=raw.replace(",", "")), quote)
    assert fact.metrics[0].value.startswith("-")
    assert evidence.source_spans[0].quote == quote
    cell = next(c for c in _source_number_cells(quote) if c[0] == raw)
    assert quote[cell[1]] in "(（" and quote[cell[2]-1] in ")）"
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(raw_value=raw[1:], value=raw[1:].replace(",", "")), quote)


@pytest.mark.parametrize("quote,value", [
    ("说明(1)，金额并未列示。", "-1"),
    ("说明(8,995)，不是有货币标题的金额表。", "-8995"),
    ("收入说明含括号示例(8,995)，没有多列金额。", "-8995"),
    ("编号  10  20  (8,995)  30\n", "-8995"),
])
def test_note_or_unmarked_parentheses_do_not_supply_negative_money(quote, value):
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(raw_value=value, value=value), quote)


@pytest.mark.parametrize("spelling,value", [("1,050,   506", "1050506"), ("(8,995)", "-8995")])
def test_recovered_number_still_rejects_wrong_explicit_currency_unit(spelling, value):
    quote = "（人民币百万元）\n财务金额  " + spelling + "\n"
    with pytest.raises(ValueError, match="monetary unit conflict"):
        source_check(metric(raw_value=value, value=value, unit="元", source_unit="元"), quote)


def test_legacy_positive_fragment_is_not_rewritten_but_new_binding_rejects_it():
    quote = "单位：元\n损益合计  (8,995)\n"
    evidence = WorkpaperEvidence(evidence_id="old", document_version="old-source", section_path=("财务表",),
        physical_pages=(1,), source_spans=(WorkpaperSpan(page=1, start=0, end=len(quote), quote=quote),))
    fact = WorkpaperFact(fact_id="old-fact", text="原保留金额。", subject_scope="consolidated_group", period="2025",
        evidence_ids=("old",), metrics=(WorkpaperMetric.model_validate(metric(raw_value="8,995", value="8995")),))
    before = fact.model_dump_json()
    _check_fact_source(fact, {"old": evidence})
    assert fact.model_dump_json() == before
    with pytest.raises(ValueError, match="absent"):
        _check_fact_source(fact, {"old": evidence}, check_units=True)


def test_saved_ping_an_four_candidates_pass_only_local_source_binding():
    import hashlib
    import json
    from pathlib import Path
    from research.company_profile.workpaper import CompanyProfileWorkpaper

    root = Path(__file__).resolve().parents[3]
    path = root / "openspec/changes/archive/2026-12-28-restore-company-profile-llm-led-generalization/workpaper-pingan-source-validation-20261119/601318/runtime.json"
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    paper = CompanyProfileWorkpaper.model_validate(json.loads(path.read_text())["workpaper"])
    sources = {e.evidence_id: e for e in paper.evidence}
    candidates = [f.revised_fact for f in paper.quality_review.findings if f.resolution == "repair_rejected"]
    assert len(candidates) == 4
    for candidate in candidates:
        _check_fact_source(candidate, sources, check_units=True)
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
    assert all(f.resolution == "repair_rejected" for f in paper.quality_review.findings if f.revised_fact in candidates)


@pytest.mark.parametrize("layout", ["punctuation", "fraction", "group"])
@pytest.mark.parametrize("outcome", ["accepted", "wrong_column", "wrong_subject", "interrupted", "stale_final"])
def test_numeric_recovery_still_requires_targeted_semantic_review_and_three_reads(outcome, layout, tmp_path):
    from research.company_profile.reads import CompanyProfileReadService
    from research.company_profile.runtime import CompanyProfileResearchWriter, CompanyProfileStageRuntime
    from research.company_profile.workpaper_llm import workpaper_processing_identity
    from tests.unit.test_research.test_company_profile_workpaper import PAGES, _Provider, _report

    raw = "1,050,506" if layout == "punctuation" else "1,234,567,890.11"
    value = raw.replace(",", "")
    if layout == "punctuation":
        pages = tuple({**p, "text": p["text"].replace("100.00", "1,050,    506")} for p in PAGES)
    else:
        table = BUSINESS_FRACTION if layout == "fraction" else BUSINESS_GROUP
        pages = tuple({**p, "text": p["text"].replace("营业收入    100.00    90.00\n", table)} for p in PAGES)

    class NumericProvider(_Provider):
        def workpaper_request(self, **kwargs):
            reply = super().workpaper_request(**kwargs)  # Explicit controlled receipt only.
            if kwargs["purpose"] == "select_profile_sections":
                return reply
            if kwargs["purpose"] == "extract_profile_workpaper":
                fact = reply["elements"]["scale_and_mix"]["facts"][0]
                fact.update(text="净利润" + raw + "元。")  # Wrong column, even though the number is present.
                fact["metrics"][0].update(name="净利润", raw_value=raw, value=value)
                self.original = copy.deepcopy(fact)
                return reply
            if kwargs["purpose"] == "review_profile_workpaper":
                return {"reviewed_fact_ids": ["main", "revenue"], "findings": [{
                    "finding_id": "column", "element": "scale_and_mix", "severity": "material",
                    "issue_type": "wrong_column", "action": "correct", "affected_fact_id": "revenue",
                    "evidence_ids": self.original["evidence_ids"], "explanation": "原表是营业收入，数字存在不证明它是利润。"}]}
            if kwargs["purpose"] == "repair_profile_workpaper":
                fixed = copy.deepcopy(self.original)
                if outcome != "wrong_column":
                    fixed.update(text="营业收入" + raw + "元。")
                    fixed["metrics"][0]["name"] = "营业收入"
                if outcome == "wrong_subject":
                    fixed["subject_scope"] = "issuer"
                    fixed["metrics"][0]["subject_scope"] = "issuer"
                return {"repaired_facts": [fixed]}
            if outcome == "interrupted":
                from utils.llm.errors import LlmDeadlineExceededError

                raise LlmDeadlineExceededError("controlled final interruption")
            target = "other-fact" if outcome == "stale_final" else "revenue"
            return {"checked_fact_ids": [target], "checks": [{"fact_id": target,
                "accepted": outcome == "accepted", "evidence_ids": self.original["evidence_ids"],
                "explanation": "受控源复核结论；列或主体不符时拒绝，不能靠数字命中放行。"}]}

    provider = NumericProvider()
    runtime = CompanyProfileStageRuntime(writer=CompanyProfileResearchWriter(tmp_path / "output"), provider=provider)
    item = {"work_id": "controlled-numeric-" + outcome, "report": _report(), "pages": pages,
            "processing_identity": workpaper_processing_identity(real=False, review=True)}
    for stage in ("acquire", "parse", "semantic", "verify", "publish"):
        assert runtime.run_stage(stage, item)["status"] == "success"
    reader = CompanyProfileReadService(tmp_path / "output")
    query = reader.query((_report().instrument_id,))
    exported = reader.export((_report().instrument_id,), tmp_path / "export")
    assert query["profiles"] == exported["profiles"] == CompanyProfileReadService(tmp_path / "output").query((_report().instrument_id,))["profiles"]
    paper = query["profiles"][0]["workpaper"]
    assert paper["origin"] == "controlled_fixture" and not query["profiles"][0]["core_complete"]
    assert paper["elements"]["business_structure"]["facts"][0]["fact_id"] == "main"
    facts = paper["elements"]["scale_and_mix"]["facts"]
    if outcome == "accepted":
        assert facts[0]["metrics"][0]["value"] == value and facts[0]["text"].startswith("营业收入")
        assert paper["quality_review"]["findings"][0]["resolution"] == "corrected_pending_trust"
    else:
        assert not facts  # Literal numeric support never overrides column/subject/final-target checks.
        assert paper["quality_review"]["findings"][0]["resolution"] != "corrected_pending_trust"


def test_wrapped_monetary_cells_keep_column_digits_and_original_quote():
    before = TABLE
    for raw in ("418,710,800.51", "341,118,587.17", "30,105,192.48"):
        _, evidence = source_check(metric(raw_value=raw, value=raw.replace(",", "")))
        assert evidence.source_spans[0].quote == before
    cells = [text for text, _, _ in _wrapped_table_cells(TABLE)]
    assert "减少29.68个百分点" in cells and "减少2.21个百分点" in cells
    for text, start, end in _wrapped_table_cells(TABLE):
        assert 0 <= start < end <= len(TABLE)


@pytest.mark.parametrize("raw", ["418,710,800.17", "418,710,800.52", "30,105,192.47"])
def test_changed_or_cross_column_digits_remain_invalid(raw):
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(raw_value=raw, value=raw.replace(",", "")))


@pytest.mark.parametrize("quote", [
    TABLE.replace("单位：元", "单位不明"),
    TABLE.replace("个百分点", ""),
    TABLE.replace("减少    29.68", "新一行 29.68").replace("减少    2.21", "新一行 2.21"),
    TABLE.replace("开发                          51", "开发                  51"),
])
def test_unmarked_or_misaligned_rows_are_not_joined(quote):
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(), quote)


def test_joined_cell_still_obeys_governing_source_unit():
    with pytest.raises(ValueError, match="monetary unit conflict"):
        source_check(metric(), TABLE.replace("单位：元", "单位：万元"))


@pytest.mark.parametrize("raw,value", [("减少29.68个百分点", "-29.68"), ("增加2.21个百分点", "2.21")])
def test_point_alias_preserves_raw_direction_and_source_unit(raw, value):
    data = metric(name="毛利率同比变化", raw_value=raw, value=value,
                  unit="个百分点", source_unit="个百分点", currency=None)
    original = copy.deepcopy(data)
    actual = WorkpaperMetric.model_validate(data)
    assert data == original and actual.raw_value == raw
    assert actual.value is None and actual.uncertainty_reason
    with pytest.raises(ValueError):
        WorkpaperMetric.model_validate({**data, "value": str(-float(value))})


@pytest.mark.parametrize('raw,value', [('减少2,805万元','-2805'),('增加8,196万元','8196')])
def test_monetary_change_wording_is_preserved_without_guessing_signed_balance(raw,value):
    data=metric(name='业务收入变动额',raw_value=raw,value=value,unit='万元',source_unit='万元')
    before=copy.deepcopy(data)
    actual,_=source_check(data,'捕捞业务收入'+raw+'。')
    assert actual.metrics[0].value is None and actual.metrics[0].raw_value==raw
    assert actual.metrics[0].uncertainty_reason and data==before
    with pytest.raises(ValueError):
        WorkpaperMetric.model_validate({**data,'value':str(-int(value))})
    with pytest.raises(ValueError,match='wording is absent'):
        source_check(data,'另一业务收入100万元。')


@pytest.mark.parametrize('unit,source_unit', [('百万元','人民币百万元'),('亿元','亿元人民币')])
def test_currency_decorated_unit_keeps_same_value_and_original_spelling(unit,source_unit):
    data=metric(raw_value='325,269',value='325269',unit=unit,source_unit=source_unit)
    actual=WorkpaperMetric.model_validate(data)
    assert actual.source_unit==source_unit and actual.value=='325269'
    with pytest.raises(ValueError,match='magnitude'):
        WorkpaperMetric.model_validate({**data,'unit':'元'})
    with pytest.raises(ValueError,match='currency'):
        WorkpaperMetric.model_validate({**data,'currency':'USD'})


@pytest.mark.parametrize('unit', [12, ['万元']])
def test_malformed_monetary_change_unit_remains_a_typed_rejection(unit):
    with pytest.raises(ValueError):
        WorkpaperMetric.model_validate(metric(raw_value='减少2万元', value='-2', unit=unit))


def test_wrapped_point_wording_has_its_own_source_support():
    fact, _ = source_check(metric(name="毛利率变动", raw_value="减少29.68个百分点",
        value="-29.68", unit="个百分点", source_unit="个百分点", currency=None))
    assert fact.metrics[0].value is None
    with pytest.raises(ValueError, match="wording is absent"):
        source_check(metric(name="毛利率变动", raw_value="增加29.68个百分点",
            value="29.68", unit="个百分点", source_unit="个百分点", currency=None))


@pytest.mark.parametrize("raw,unit", [("突破2.8万亿元", "万亿元"), ("近2", "个百分点"), ("约4.9", "万户"), ("超5", "户")])
def test_null_qualified_original_gets_only_a_program_non_normalization_note(raw, unit):
    data = metric(raw_value=raw, value=None, unit=unit, source_unit=unit, uncertainty_reason=None)
    before = copy.deepcopy(data)
    actual = WorkpaperMetric.model_validate(data)
    assert data == before and actual.value is None and actual.raw_value == raw
    assert actual.uncertainty_reason.startswith("程序说明：")
    source_check(data, "报告期内，公司业务规模" + raw + "。")
    with pytest.raises(ValueError, match="wording is absent"):
        source_check(data, "报告期内，公司业务规模未披露。")
    with pytest.raises(ValueError, match="qualifier"):
        WorkpaperMetric.model_validate({**data, "qualifier": "exact"})


def test_exact_null_without_reason_and_changed_approximation_stay_invalid():
    with pytest.raises(ValueError, match="uncertainty reason"):
        WorkpaperMetric.model_validate(metric(value=None, uncertainty_reason=None))
    with pytest.raises(ValueError, match="preserve"):
        WorkpaperMetric.model_validate(metric(raw_value="近2.8", value="3.8", unit="万亿元", source_unit="万亿元"))


def test_legacy_valid_literal_alias_is_not_rewritten_on_read():
    data = metric(raw_value="2.19个百分点", value="2.19", unit="个百分点", source_unit="个百分点")
    actual = WorkpaperMetric.model_validate(data)
    assert actual.unit == actual.source_unit == "个百分点" and actual.value == "2.19"


def test_new_processing_identity_versions_signed_source_rate_binding():
    from research.company_profile.workpaper_llm import workpaper_processing_identity

    for real in (False, True):
        identity = workpaper_processing_identity(real=real)
        assert identity["source_binding_policy"] == "company_workpaper_source_literals.column-wrapped-amounts.v8"
        assert identity["semantic_reuse"] is False


# Two layouts observed in native monetary tables. Spaces are column positions,
# not an instruction to flatten the table or infer what any column represents.
BUSINESS_FRACTION = (
    "单位：元\n"
    "                    2025年                                                      2024年\n"
    "                    金额                占营业收入比重                          金额                占营业收入比重\n"
    f"{'服务业务':20}{'1,234,567,890.1':35}{'62.34%':25}{'2,345,678,901.2':35}63.45%\n"
    f"{'收入':40}{'1':60}2\n"
)
BUSINESS_GROUP = (
    "单位：元\n"
    "                    营业收入                                营业成本\n"
    "服务业务费              100.00                                  50.00\n"
    f"{'服务业务':20}{'1,234,567,89':40}2,345,678,90\n"
    f"{'费':40}{'0.11':40}{'1.12':20}32.83%     15.66%     17.34%     -0.96%\n"
)


@pytest.mark.parametrize("quote,raw", [
    (BUSINESS_FRACTION, "1,234,567,890.11"),
    (BUSINESS_FRACTION, "2,345,678,901.22"),
    (BUSINESS_GROUP, "1,234,567,890.11"),
    (BUSINESS_GROUP, "2,345,678,901.12"),
], ids=["fraction-left", "fraction-right", "group-left", "group-right"])
def test_business_amount_wraps_have_two_unique_columns_and_keep_original_source(quote, raw):
    _, source = source_check(metric(raw_value=raw, value=raw.replace(",", "")), quote)
    assert source.source_spans[0].quote == quote
    matches = [(text, start, end) for text, start, end in _wrapped_table_cells(quote) if text == raw]
    assert len(matches) == 1
    text, start, end = matches[0]
    assert text.startswith(quote[start:end]) and 0 <= start < end <= len(quote)
    assert not any("%" in text for text, _, _ in _wrapped_table_cells(quote))


@pytest.mark.parametrize("failure", [
    "unit", "header", "single", "cross_column", "ambiguous", "changed_digit",
    "changed_sign", "new_unit", "new_row", "intervening_header", "new_table",
    "trailing_word", "fragment_unit", "mixed_integer",
])
def test_business_amount_wraps_reject_unbounded_or_incomplete_shapes(failure):
    quote = BUSINESS_GROUP
    raw = "1,234,567,890.11"
    if failure == "unit":
        quote = quote.replace("单位：元", "单位未知")
    elif failure == "header":
        quote = quote.replace("营业收入", "项目甲").replace("营业成本", "项目乙")
    elif failure == "single":
        quote = quote.replace("1.12", "    ")
    elif failure == "cross_column":
        raw = "1,234,567,891.12"
    elif failure == "ambiguous":
        quote = quote.replace("0.11", "0.11 0.12")
    elif failure == "changed_digit":
        raw = "1,234,567,890.12"
    elif failure == "changed_sign":
        raw = "-" + raw
    elif failure == "new_unit":
        quote = quote.replace(f"{'费':40}", f"{'单位：万元':40}")
    elif failure == "new_row":
        quote = quote.replace(f"{'费':40}", f"{'其他业务':40}")
    elif failure == "intervening_header":
        quote = quote.replace(f"{'费':40}", "金额\n" + f"{'费':40}")
    elif failure == "new_table":
        quote = quote.replace(f"{'服务业务':20}", "\n另一张表\n" + f"{'服务业务':20}")
    elif failure == "trailing_word":
        quote = quote.replace("-0.96%", "-0.96% 新表说明")
    elif failure == "fragment_unit":
        quote = quote.replace("0.11", "0.11元")
    else:
        quote = quote.replace("2,345,678,90", "2,345,678,901.").replace("1.12", "12")
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(raw_value=raw, value=raw.replace(",", "")), quote)


@pytest.mark.parametrize("quote,prefix", [
    (BUSINESS_FRACTION, "1,234,567,890.1"),
    (BUSINESS_GROUP, "1,234,567,89"),
], ids=["fraction-prefix", "group-prefix"])
def test_restored_prefix_is_excluded_only_at_its_original_position_for_new_binding(quote, prefix):
    data = metric(raw_value=prefix, value=prefix.replace(",", ""))
    # Legacy reads preserve old fragments; new metric/prose binding rejects them.
    evidence = WorkpaperEvidence(evidence_id="table", document_version="v1", section_path=("经营",),
        physical_pages=(1,), source_spans=(WorkpaperSpan(page=1, start=0, end=len(quote), quote=quote),))
    fact = WorkpaperFact(fact_id="prefix", text="原保留事实。", subject_scope="consolidated_group",
        period="2025", evidence_ids=("table",), metrics=(WorkpaperMetric.model_validate(data),))
    before = fact.model_dump_json()
    _check_fact_source(fact, {"table": evidence})
    assert fact.model_dump_json() == before
    with pytest.raises(ValueError, match="absent"):
        _check_fact_source(fact, {"table": evidence}, check_units=True)
    with pytest.raises(ValueError, match="narrative"):
        prose_check("营业收入" + prefix.replace(",", "") + "元。", quote)
    # Another complete location with the same value remains valid.
    complete = prefix if prefix.count(",") == 3 and len(prefix.split(",")[-1].split(".")[0]) == 3 else prefix.replace(",", "")
    source_check(data, quote + "\n另一处金额 " + complete + "元。")


@pytest.mark.parametrize("spelling", ["2,095,400,31", "1,23,456", "1234,567", "1,234,"])
def test_incomplete_ordinary_groups_cannot_supply_new_numbers_even_without_a_table_header(spelling):
    quote = "表格续页\n原保留行 " + spelling + "\n"
    assert any(text == spelling for text, _, _ in _source_number_cells(quote, legacy_fragments=True))
    assert not _source_number_cells(quote)
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(raw_value=spelling, value=spelling.replace(",", "")), quote)
    # The valid spelling in another position supplies the value independently.
    value = spelling.replace(",", "")
    source_check(metric(raw_value=value, value=value), quote + "另一完整金额 " + value + "元。")


def test_saved_two_business_amount_candidates_are_source_ready_without_adoption_or_history_changes():
    import hashlib
    import json
    from pathlib import Path
    from research.company_profile.workpaper import CompanyProfileWorkpaper, workpaper_elements

    path = Path(__file__).resolve().parents[3] / (
        "data/research/company_profile_automation_probe_20261124/"
        "company_profile_common_core.v1/bp-work-721e6851edbaa279f67917e5.json"
    )
    original = path.read_bytes()
    paper = CompanyProfileWorkpaper.model_validate(json.loads(original)["workpaper"])
    before = paper.model_dump_json()
    sources = {e.evidence_id: e for e in paper.evidence}
    wanted = {"review-add:R4": "3119716159.11", "review-add:R5": "2095400319.12"}
    found = {}
    for finding in paper.quality_review.findings:
        candidate = finding.revised_fact
        if candidate is None or candidate.fact_id not in wanted:
            continue
        assert finding.resolution == "repair_rejected"
        assert candidate.metrics[0].value == wanted[candidate.fact_id]
        _check_fact_source(candidate, sources, check_units=True)
        # R5's damaged prefix also occurs on an unheaded continuation page.
        broken = "3,119,716,159.1" if candidate.fact_id == "review-add:R4" else "2,095,400,31"
        amount = WorkpaperMetric.model_validate(metric(raw_value=broken, value=broken.replace(",", "")))
        altered = candidate.model_copy(update={"text": "原金额。", "metrics": (amount,)})
        _check_fact_source(altered, sources)  # Historical read compatibility.
        with pytest.raises(ValueError, match="absent"):
            _check_fact_source(altered, sources, check_units=True)
        found[candidate.fact_id] = candidate
    assert found.keys() == wanted.keys()
    delivered = {f.fact_id for element in workpaper_elements(paper).values() for f in element.facts}
    assert not delivered.intersection(wanted)
    assert paper.model_dump_json() == before
    assert hashlib.sha256(path.read_bytes()).digest() == hashlib.sha256(original).digest()


@pytest.mark.parametrize('raw,unit,display', [
    ('410,196,473,001.11', '元', '4101.96亿元'),
    ('21,000,000.00', '元', '2100万元'),
    ('7,545,821.15', '万元', '754.58亿元'),
    ('-410,196,473,001.11', '元', '-4101.96亿元'),
])
def test_prose_magnitude_display_keeps_exact_source_metric(raw, unit, display):
    data = metric(raw_value=raw, value=raw.replace(',', ''), unit=unit, source_unit=unit)
    fact, source = source_check(data, '单位：'+unit+'\n营业收入 '+raw)
    fact = fact.model_copy(update={'text': '营业收入'+display+'。'})
    notes = _check_fact_source(fact, {'table': source}, check_units=True)
    assert notes and '程序显示说明' in notes[0]
    assert fact.metrics[0].raw_value == raw and fact.metrics[0].unit == unit


@pytest.mark.parametrize('failure', ['amount', 'sign', 'magnitude', 'period', 'unit_missing', 'unit_conflict', 'no_metric'])
def test_display_equivalence_never_guesses_source_unit_period_or_amount(failure):
    raw='410,196,473,001.11'
    fact, source = source_check(metric(raw_value=raw, value=raw.replace(',', '')), '单位：元\n营业收入 '+raw)
    fact=fact.model_copy(update={'text': '营业收入4101.96亿元。'})
    if failure=='amount': fact=fact.model_copy(update={'text':'营业收入4101.97亿元。'})
    elif failure=='sign': fact=fact.model_copy(update={'text':'营业收入-4101.96亿元。'})
    elif failure=='magnitude': fact=fact.model_copy(update={'text':'营业收入4101.96万元。'})
    elif failure=='period': fact=fact.model_copy(update={'period':'2024'})
    elif failure in {'unit_missing','unit_conflict'}:
        quote='营业收入 '+raw if failure=='unit_missing' else '单位：万元\n营业收入 '+raw
        source=source.model_copy(update={'source_spans':(WorkpaperSpan(page=15,start=0,end=len(quote),quote=quote),)})
    else: fact=fact.model_copy(update={'metrics':()})
    with pytest.raises(ValueError):_check_fact_source(fact,{'table':source},check_units=True)


def test_compound_fact_keeps_segment_and_total_subjects_during_display_conversion():
    fact, source = source_check(metric(raw_value='410,196,473,001.11',value='410196473001.11',
        subject_scope='business_segment'),'单位：元\n整车业务收入410,196,473,001.11\n合计656,243,812,081.18')
    total=WorkpaperMetric.model_validate(metric(name='合计收入',raw_value='656,243,812,081.18',value='656243812081.18'))
    fact=fact.model_copy(update={'text':'整车业务收入4101.96亿元，合计6562.44亿元。',
                                 'metrics':(*fact.metrics,total)})
    before=fact.model_dump(mode='json')
    notes=_check_fact_source(fact,{'table':source},check_units=True)
    assert len(notes)==2 and all('舍入展示' in note for note in notes)
    assert fact.model_dump(mode='json')==before
    assert fact.subject_scope=='consolidated_group'
    assert [m.subject_scope for m in fact.metrics]==['business_segment','consolidated_group']


@pytest.mark.parametrize('amount', ['29.68','2.21'])
def test_signed_point_value_uses_only_confirmed_wrapped_direction(amount):
    fact,_=source_check(metric(name='毛利率同比变化',raw_value='-'+amount,value='-'+amount,
        unit='百分点',source_unit='%',currency=None))
    assert fact.metrics[0].value=='-'+amount


@pytest.mark.parametrize('failure',['amount','percent','balance','opposite','unmarked'])
def test_wrapped_point_direction_never_supplies_another_rate_or_balance(failure):
    data=metric(name='变化',raw_value='-29.68',value='-29.68',unit='百分点',source_unit='%',currency=None)
    quote=TABLE
    if failure=='amount': data.update(raw_value='-29.69',value='-29.69')
    elif failure=='percent': data.update(unit='%',source_unit='%')
    elif failure=='balance': data.update(unit='元',source_unit='元')
    elif failure=='opposite': quote=quote.replace('减少','增加')
    else: quote=quote.replace('个百分点','')
    with pytest.raises(ValueError,match='absent'):source_check(data,quote)


FINANCIAL_TABLE=(
    '七、近三年主要会计数据和财务指标\n'
    '                                                                              单位：元         币种：人民币\n'
    '          主要会计数据                          2025年             2024年          本期比上年               2023年\n'
    '                                                                          同期增减(%)\n'
    '归属于上市公司股东的净利润                          292,480,928.      315,009,002              -7.15     422,906,942\n'
    '                                                   60               .14                               .83\n'
    '归属于上市公司股东的扣除非经                         261,834,633.      316,905,979             -17.38     391,005,407\n'
    '常性损益的净利润                                           40               .37                               .86\n'
)


@pytest.mark.parametrize('raw',['292,480,928.60','315,009,002.14','261,834,633.40','316,905,979.37','391,005,407.86'])
def test_comparative_financial_cells_rejoin_decimal_tails_with_original_coordinates(raw):
    _,source=source_check(metric(raw_value=raw,value=raw.replace(',','')),FINANCIAL_TABLE)
    assert source.source_spans[0].quote==FINANCIAL_TABLE
    cells=_wrapped_table_cells(FINANCIAL_TABLE)
    assert raw in [text for text,_,_ in cells]
    assert all(0<=start<end<=len(FINANCIAL_TABLE) for _,start,end in cells)


@pytest.mark.parametrize('failure',['digits','column','header','unit','single','alignment','integer'])
def test_financial_decimal_repair_rejects_changed_ambiguous_or_unmarked_fragments(failure):
    data=metric(raw_value='261,834,633.40',value='261834633.40')
    quote=FINANCIAL_TABLE
    if failure=='digits': data.update(raw_value='261,834,633.41',value='261834633.41')
    elif failure=='column': data.update(raw_value='261,834,633.37',value='261834633.37')
    elif failure=='header': quote=quote.replace('2025年','本报告').replace('2024年','另一列').replace('2023年','其他列').replace('本期比上年','变化')
    elif failure=='unit': quote=quote.replace('单位：元','单位未知')
    elif failure=='single': quote=quote.replace('.37','   ').replace('.86','   ')
    elif failure=='alignment': quote=quote.replace('常性损益的净利润                                           40','常性损益的净利润                              40')
    else: quote=quote.replace('261,834,633.','261,834,63').replace(' 40',' 3.40')
    with pytest.raises(ValueError,match='absent'):source_check(data,quote)


@pytest.mark.parametrize('failure',[None,'growth','missing_direction','changed','unit','no_rate_header'])
def test_signed_table_rate_can_support_only_explicit_same_magnitude_decline(failure):
    fact,source=source_check(metric(),TABLE)
    value='17.39' if failure=='changed' else '17.38'
    rate=WorkpaperMetric.model_validate(metric(name='同比变动幅度',raw_value=value,value=value,
        unit='元' if failure=='unit' else '%',source_unit='元' if failure=='unit' else '%',currency=None))
    direction='增长' if failure=='growth' else '' if failure=='missing_direction' else '下降'
    fact=fact.model_copy(update={'text':'经营情况，同比'+direction+value+'%。','metrics':(rate,)})
    quote=FINANCIAL_TABLE.replace('同期增减(%)','其他项目') if failure=='no_rate_header' else FINANCIAL_TABLE
    source=source.model_copy(update={'source_spans':(WorkpaperSpan(page=15,start=0,end=len(quote),quote=quote),)})
    if failure:
        with pytest.raises(ValueError,match='absent'):_check_fact_source(fact,{'table':source},check_units=True)
    else:
        _check_fact_source(fact,{'table':source},check_units=True)
        assert rate.raw_value=='17.38' and rate.value=='17.38'


@pytest.mark.parametrize("wording,unit", [
    ("，同比下降 28.32%。", "%"), ("；环比减少28.32％。", "%"),
    ("\n同比降低28.32个百分点。", "百分点"),
])
def test_explicit_period_rate_decline_can_support_signed_change(wording, unit):
    data = metric(name="收入同比变动", raw_value="-28.32", value="-28.32",
                  unit=unit, source_unit=unit, currency=None)
    fact, evidence = source_check(data, "公司营业收入100元" + wording)
    assert fact.metrics[0].value == "-28.32" and evidence.source_spans[0].quote.endswith(wording)


@pytest.mark.parametrize("quote,unit", [
    ("公司营业收入100元，同比增加28.32%。", "%"),
    ("公司营业收入100元，未同比下降28.32%。", "%"),
    ("公司营业收入100元，没有同比下降28.32%。", "%"),
    ("公司营业收入100元，同比下降28.33%。", "%"),
    ("公司营业收入100元，同比下降28.32个百分点。", "%"),
    ("公司营业收入100元，同比下降28.32%。", "元"),
])
def test_rate_wording_does_not_supply_wrong_sign_magnitude_unit_or_absolute_loss(quote, unit):
    with pytest.raises(ValueError, match="absent"):
        source_check(metric(raw_value="-28.32", value="-28.32", unit=unit,
                            source_unit=unit, currency=None), quote)


def prose_check(text, quote, metrics=()):
    evidence = WorkpaperEvidence(evidence_id="prose", document_version="source-v1",
        section_path=("管理层讨论",), physical_pages=(1,),
        source_spans=(WorkpaperSpan(page=1, start=0, end=len(quote), quote=quote),))
    fact = WorkpaperFact(fact_id="prose", text=text, subject_scope="consolidated_group",
        period="2025", evidence_ids=("prose",), metrics=metrics)
    _check_fact_source(fact, {"prose": evidence}, check_units=True)
    return fact


@pytest.mark.parametrize("text,quote", [
    ("医疗收入与成本均为0（同比-100.00%）。", "医疗 营业收入 营业成本 同比\n -100.00 -100.00"),
    ("医疗收入为零。", "医疗收入未列金额，其他业务收入0元。"),
    ("医疗收入为0。", "单位：元\n医疗收入 空白\n其他收入 0.00"),
    ("收入999元。", "收入100元。"),
    ("毛利率9.99%。", "毛利率10.00%。"),
    ("收入100万元。", "财务表\n单位：元\n收入100"),
])
def test_narrative_numbers_cannot_bypass_source_checks_with_empty_metrics(text, quote):
    with pytest.raises(ValueError, match="narrative|monetary unit conflict"):
        prose_check(text, quote)


@pytest.mark.parametrize("text,quote", [
    ("公司收入为0。", "公司收入为0。"),
    ("公司收入为零。", "公司收入为零。"),
    ("公司收入0.00元。", "财务表\n单位：元\n公司收入 0.00"),
    ("收入100万元，毛利率10%。", "财务表\n单位：万元\n收入100 毛利率10%"),
    ("公司收入同比下降28.32%。", "公司收入同比下降 28.32%。"),
    ("2025年公司有6G产品和零部件零售业务。", "公司经营零部件零售与6G产品。"),
])
def test_explicit_source_zero_and_source_only_literals_are_not_blanket_rejected(text, quote):
    assert prose_check(text, quote).text == text


def test_source_rate_direction_and_faithful_qualification_remain_supported():
    checked = WorkpaperMetric.model_validate(metric(name="收入同比", raw_value="-16.25",
        value="-16.25", unit="%", source_unit="%", currency=None))
    prose_check("公司收入下降约16.25%。", "收入变动比例 -16.25%", (checked,))
    prose_check("公司收入约100万元，口径未明确。", "公司收入约100万元，口径未明确。")


@pytest.mark.parametrize("absence", ["无收入", "没有营业收入", "未产生收入", "无成本", "未发生费用"])
def test_qualitative_financial_absence_cannot_borrow_another_column_zero(absence):
    quote = "单位：元\n板块 收入 成本 收入同比\n医药     0.00 -100.00\n其他业务收入0元。"
    with pytest.raises(ValueError, match="financial absence"):
        prose_check("医药板块本期" + absence + "。", quote)


@pytest.mark.parametrize("text", ["公司医药板块本期无收入。", "公司本期没有营业收入。", "公司本期未发生费用。"])
def test_explicit_scoped_financial_absence_keeps_original_wording(text):
    assert prose_check(text, text.replace("本期", "本\n期")).text == text


def test_nondisclosure_is_not_financial_zero_and_legacy_read_is_unchanged():
    text = "所读章节未列医药收入，不能据此认定无收入披露或收入为零。"
    assert prose_check(text, text).text == text
    old = WorkpaperFact(fact_id="old", text="医药板块本期无收入。",
        subject_scope="consolidated_group", period="2025", evidence_ids=("source",))
    quote = "单位：元\n医药 成本0元 收入同比-100%"
    source = WorkpaperEvidence(evidence_id="source", document_version="v1",
        section_path=("主营分析",), physical_pages=(1,),
        source_spans=(WorkpaperSpan(page=1, start=0, end=len(quote), quote=quote),))
    _check_fact_source(old, {"source": source})
    with pytest.raises(ValueError, match="financial absence"):
        _check_fact_source(old, {"source": source}, check_units=True)


@pytest.mark.parametrize("warning", ["不能据此认定无收入", "无法判断是否无收入", "空栏不代表无收入"])
def test_explicit_warning_not_to_infer_zero_is_not_a_zero_assertion(warning):
    text = "所读章节未列该业务收入，" + warning + "。"
    assert prose_check(text, "业务金额未列示，另有成本0元。").text == text


def test_legacy_read_keeps_original_narrative_but_new_source_binding_checks_it():
    quote = "单位：元\n医疗收入 未列金额\n收入同比 -100.00%"
    fact = prose_check("公司保留源文。", quote)
    old = fact.model_copy(update={"text": "医疗收入为0。"})
    evidence = WorkpaperEvidence(evidence_id="prose", document_version="source-v1",
        section_path=("管理层讨论",), physical_pages=(1,),
        source_spans=(WorkpaperSpan(page=1,start=0,end=len(quote),quote=quote),))
    _check_fact_source(old, {"prose": evidence})
    with pytest.raises(ValueError, match="narrative"):
        _check_fact_source(old, {"prose": evidence}, check_units=True)
