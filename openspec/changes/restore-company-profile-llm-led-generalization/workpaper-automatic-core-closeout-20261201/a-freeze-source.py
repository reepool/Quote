"""A-only original-source reference binding for six seen ordinary-path diagnostics."""
import hashlib
import json
from pathlib import Path

ROOT = Path('/home/python/Quote')
HERE = Path(__file__).resolve().parent
PRIOR = HERE.parent / 'workpaper-independent-core-prospective20-plan-20261130'
STOCKS = ('601688.SH', '000750.SZ', '000058.SZ', '600820.SH', '600977.SH', '000069.SZ')
sha = lambda path: hashlib.sha256(Path(path).read_bytes()).hexdigest()
CAUTIONS = {
    '601688.SH': '其他分部总部利息/参股权益与收入分析表其他金额不直接逐项等同；利息支出/中后台成本是费用。',
    '000750.SZ': '融资信用利息毛额/净额及研究公募佣金分开；市场环境客群不是本公司实有客户，母公司监管比率不当集团。',
    '000058.SZ': '电站合同能源收费与产品销售/工程交付分开；新能源合计不等于电站单项，物业服务不等于全部资产出租。',
    '600820.SH': '施工总承包与工程总承包设计采购责任不同；BT回购/BOT运营与工程款、租赁约定租金角色分开。',
    '600977.SH': '六文字业务板块与五行主营收入不同；影片票房不是上市公司收入，创新仍培育，票务/租赁与制片角色不同。',
    '000069.SZ': '旅游综合行业不等于全部门票/公园收入；签约销售不同会计收入，代建/受托管理不同于项目自有，保租赁和物业服务区别。',
}


def main():
    output = HERE / 'a-source-freeze.json'
    assert not output.exists()
    rows = []
    for stock in STOCKS:
        path = PRIOR / f'a-reference-{stock}.json'
        reference = json.loads(path.read_text())
        assert reference['reference_sent_to_model'] is False
        assert sha(reference['pdf']) == reference['document_version']
        conditions = reference['core_conditions']
        assert len(conditions) == 3
        rows.append(dict(instrument_id=stock, seen_report=True, source_pdf=reference['pdf'],
            document_version=reference['document_version'], reference_path=str(path), reference_sha256=sha(path),
            conditions=[dict(condition_id=c.get('condition_id', c.get('id')), question=c['question'],
                             reference_condition_index=i) for i, c in enumerate(conditions)],
            evaluation_basis='Reuse exact same-hash independently read original-PDF reference, not current output as a denominator.',
            main_A_original_pages_read_this_card={'600977.SH': [14, 15, 16, 26], '000069.SZ': [11, 20, 21, 112]}.get(stock, []),
            main_A_same_hash_reading_reused=('6.GI source audit and 6.GH/GF source reference' if stock in STOCKS[:4]
                                           else 'Original GF independent complete reference plus main-A original PDF re-reading this card'),
            high_risk_cautions=CAUTIONS[stock]))
    result = dict(task='6.GJ', status='source_conditions_frozen_before_any_new_real_send',
        authorization_reference='2026-12-01 user: 同意你的建议，授权去解决问题；ordinary automatic core closure',
        sample_kind='six_seen_failure_reports_development_diagnostic_not_new_formal_S2_or_S3',
        knowledge_cutoff='2026-11-25', fixed_reports=6, core_conditions=18, sources=rows,
        model_input_allowed=False, per_stock_human_questions_allowed=False, old_answers_or_safe_profiles_allowed=False,
        evaluation=['Assess the original first-read, complete automatic and independent guarded research layers separately.',
            'Each report has the same three substantive questions. Report real fulfilled/partial/missing conditions; no semantic keyword matching.',
            'Independently check all actual final assertions, metrics and repair candidates; unassessed is not correct.',
            'Supply-chain, optional numeric tails and autonomous features may be absent. Faithful uncertain relations remain limited.',
            'Reuse valid prior engineering evidence; replay is not new model quality evidence.',
            'All historical failures and frozen formal scores remain unchanged. No six-report percentage unlocks a new cohort or production.'],
        formal_reference_targets=dict(automatic_usable_first='18/20', automatic_usable_final='19/20',
            core_macro_recall='95%', reviewed_unique_accuracy='99%', known_wrong_reliable_display=0),
        new_model_calls_before_freeze=0)
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(dict(task='6.GJ', frozen_reports=6, core_conditions=18,
        model_inputs_from_A_reference=False, source_freeze_sha256=sha(output)), ensure_ascii=False))


if __name__ == '__main__':
    main()
