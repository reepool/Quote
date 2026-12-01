"""One human-readable first/R1 delivery, using the frozen render_workpaper.

No model/API/DB/publication. Require both groups terminal and locks released;
preserve original model objects and omit superseded or repeated empty shells.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import socket
import sys
import tempfile
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BAK = Path('/home/python/Quote/data/QuoteBak')
FIRST = BAK / 'company-profile-6gl-b-sz_3hz4l'
R1 = BAK / 'company-profile-6gl-r1-b-w2uk4pf_'
STOCKS = ('601688.SH', '000750.SZ', '000058.SZ', '600820.SH', '600977.SH', '000069.SZ')
R1_STOCKS = ('601688.SH', '000750.SZ', '600820.SH', '600977.SH')
OUTPUT = HERE / 'b-profiles.md'


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def denied(*args, **kwargs):
    raise RuntimeError('profile rendering forbids network/model construction')


def render():
    terminal = R1 / 'b-execution/group-result.json'
    if not terminal.is_file():
        return dict(state='pending_R1_terminal', output_written=False)
    with (FIRST / 'b-run.lock').open('rb') as first_lock, (R1 / 'b-run.lock').open('rb') as second_lock:
        try:
            for stream in (first_lock, second_lock):
                fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(state='pending_run_lock_release', output_written=False)
        previous_output_hash = sha(OUTPUT) if OUTPUT.exists() else None
        previous_output_bytes = OUTPUT.stat().st_size if OUTPUT.exists() else 0
        first_seal = read(HERE / 'b-original-run-seal.json')
        assert sha(HERE / 'b-original-run-seal.json') == read(HERE / 'b-resource-summary.json')['seal_sha256']
        assert all(sha(FIRST / p) == digest for p, digest in first_seal['original_manifest'].items())
        frozen = {root: read(root / 'b-integrity.json') for root in (FIRST, R1)}
        assert all(sha(root / p) == digest for root, files in frozen.items() for p, digest in files.items())
        original_paths = {p: sha(p) for root in (FIRST, R1) for p in (root / 'b-output').rglob('*') if p.is_file()}
        api = read(HERE / 'a-current-api-verification.json')
        second_seal = read(HERE / 'b-r1-original-run-seal.json')
        canonical_by_hash = {digest: HERE / relative for seal in (first_seal, second_seal)
            for relative, digest in seal['archive_manifest'].items()}
        first_summary = read(HERE / 'b-resource-summary.json')
        first_companies = {c['instrument_id']:c for c in first_summary['companies']}
        r1_companies = {c['instrument_id']:c for c in read(HERE / 'b-r1-resource-summary.json')['companies']}
        lines = ['# 6.GL 六份最新开发可读稿', '',
            '本文件只保本卡最新六家公司稿：深赛格/华侨城采用首次，华泰/国海/隧道/电影采用R1。由原 `render_workpaper` 及原分级 delivery 生成全部实际正文、指标、限用、审核意见与错误；来源全文以页码索引链接原 canonical 字节，不重复抄录。原模型、writer/raw/API均未改写。', '',
            '## 首次与后继：状态不改分', '',
            '首次A裁决保持：完整自动10/18＝55.56%，最后实际内容13/18＝72.22%；完成链114/116唯一已审对象完整支持＝98.28%。首次、R1、历史分数不拼，下面最新可读稿不是新的首发通过或生产发布。', '',
            '| 公司 | 首次 | R1 | 本文件采用 |', '| --- | --- | --- | --- |']
        for stock in STOCKS:
            old = first_companies[stock]
            new = r1_companies.get(stock)
            lines.append(f"| {stock} | {old['terminal_state']} / {old.get('review_status') or '无稿'} | "
                f"{(new.get('actual_latest_r1_record') or {}).get('quality_review_status') if new else '未重跑'} | {'R1；国海incomplete不能晋升' if stock == '000750.SZ' else 'R1' if new else '首次'} |")
        lines += ['', f"[首次独立裁决]({HERE / 'a-first-adjudication.md'})；[首次seal]({HERE / 'b-original-run-seal.json'})；[R1 seal]({HERE / 'b-r1-original-run-seal.json'})。首次完整稿、失败响应、修订关系及旧对象均由原件承载，不另留旧人读全文。", '',
            '## A最终裁决：本卡已结束', '',
            f"[R1最终独立裁决]({HERE / 'a-r1-adjudication.md'})：H/T/M完成链去重90对象，87完整支持、H两项/M一项局部支持，范围内支持率87/90＝96.67%，未过99%；G链不完整，排除完成链准确率。H2/T3/M3为8个充分核心条件，G失败三条件在固定四股分母记0，即8/12，仅已见后继诊断。S/O保首次，不拼新首发成绩。", '',
            '主研究0写，本卡到数结束、不再续呼；未授权新20/100或生产。局部限用、未完成和原失败全部保留。', '',
            '## 已知局部使用限制', '',
            '- **华泰最新R1/v7，bp-work-1c257a522edee5e6891a8a51 / F11.metrics[0]**：登记投资顾问3,906及2025年末有据，但p6释义及p39指本公司/issuer；模型仍写consolidated_group，属于真实错主体。**不得按集团人数使用，也不得据此作集团口径比较**；保留原值/原文，未自动改标签。',
            '- **华泰最新R1/v7，同记录 N06**：分层客群实际在p38/39，当前只绑p31/32/33/49，分层子句引用不齐；其余有据客户/渠道内容保留。**C3仍partial**：F09其他8.75%没有解释总部资金利息、参股基金损益的收益归属；四主线已有基础保留，此项本来就在原合同，不再追加模型。',
            '- **国海最新R1/v7，bp-work-3d778cc72098fcd3b0f2105a / bs-n01**：只绑p28，未闭合p29—31展开的业务列表，该对象引用限用；同稿ps-n01正确绑定，可支持C1/C2，不连坐公司。rm-n01已新增公募佣金，但信用融资仍未解释利息对价，**C3仍partial、自动链incomplete**，不能拿明确gap代替答案。',
            '- **国海最新R1/v7，同记录隔离项**：ccm-n01（行业增长点误升为已有客群/局部地区引用）、oi-n01（行业/2026展望误作2025公司AI应用）、od-02.metrics[3]（IB提升80%不能独立确定同比/基期）、mc-01（模型保守日期判定）均已被模型整条隔离，不人工复活。mc-01原文支持公司自1月1日执行，独审并未把它判成已证伪造日期，仍不改模型隔离结果。',
            '- **深赛格采用首次/v6**：active gap“毛利率比较未提供成本金额拆分”过宽，已选p20存在五行业成本；原gap保留，不能据它断言报告无成本。',
            '- **华侨城采用首次/v6 / O-N01**：在建/出租叙述在报告有据，但当前绑定p11/p20不能闭合这些子句，引用局部限用。',
            '- **隧道最新R1/v7 / RM-02**：p110已支持PPP对价、运营收费和确定现金权利，C3充分；active gap“未披露PPP项目回报机制”过宽，只能限缩理解为具体合同参数/费率未核，不能否定已成立机制。“近年来58项”的精确截止未知仍限用。',
            '- **电影最新R1（原generation v6）/ RM-N2**：制作完成交付子句仍欠p139续引，独立引用限制在后继继续成立；MC-N1引文已经真实修订，不因此宣称全稿全准。',
            '- **仅首次历史ID，不套最新R1**：国海first cm-003.metrics[2]的80%有据而comparison_basis=2024未独立明确；最新R1对应审核见od-02.metrics[3]，不是cm-003。原首次失败和原引用不足不倒改。', '',
            f"[R1金融独立源审]({HERE / 'a-r1-independent-financial.json'})；以上只约束精确ID/版本，不将首轮ID套到新稿。", '',
            '上述说明来自 A 的源核裁决，不修改原模型、API、gap、引用或数值；原 renderer 的审核/限用标记与这些独立限制须同时阅读。', '',
            '## 现有 API 与交付边界', '',
            f"A 已记录现有六家 API direct/no-proxy 全200：{api['all_six_current_profiles_http_200']}。这是原99家研究库可读证据，不表示 GL/R1 已发布。主555文件保持，本卡无主写、服务重启或额外模型重跑。", '']
        rendered, rendered_ids, counts = set(), {}, {}
        previous_cwd = Path.cwd()
        previous_log = os.environ.get('QUOTE_DEV_LOG_DIR')
        with tempfile.TemporaryDirectory(prefix='company-profile-6gl-b-render-', dir=BAK) as temporary:
            os.environ['QUOTE_DEV_LOG_DIR'] = str(Path(temporary) / 'logs')
            sys.path.insert(0, str(R1 / 'snapshot'))
            os.chdir(R1 / 'snapshot')
            try:
                from research.company_profile.reads import CompanyProfileReadService
                from research.company_profile.workpaper import render_workpaper
                from research.company_profile.workpaper_review import workpaper_hash
                from research.company_profile.workpaper_delivery import project_workpaper_delivery
                from utils.llm import LlmClient
                with patch.object(LlmClient, '__init__', denied):
                    for stock in STOCKS:
                        root = R1 if stock in R1_STOCKS else FIRST
                        label = '同卡R1后继' if root == R1 else '首次普通整组'
                        group = read(root / 'b-execution/group-result.json')
                        results = {r['instrument_id']: r for r in group['results']}
                        reader = CompanyProfileReadService(root / 'b-output')
                        records = {record.work_id: record for record in reader._validated_snapshot()[0]}
                        lines += [f'## {stock}｜{label}', '', f"原任务 `{group['task']}`；终态 `{group['state']}`；停止原因 `{group.get('stop_reason')}`。", '']
                        layer_count = 0
                        for stock in (stock,):
                            result = results.get(stock, {})
                            lines += [f'### {stock}', '',
                                f"执行 `{result.get('state', 'not_started')}`；自动源审 `{result.get('review_status') or '未完成/未取得'}`；错误 `{result.get('failure_code') or result.get('error_type') or '无执行错误记录'}`。", '']
                            try:
                                profile = reader.research_profile(stock)
                            except FileNotFoundError:
                                lines += ['无可读稿；核心条件计0/3，准确率不可评，不以空导出视为交付成功。', '']
                                continue
                            active = {entry['reading_work_id'] for entry in profile.get('facts', []) if entry.get('fact')}
                            displayed = 0
                            for reading in profile['readings']:
                                if reading.get('superseded_by_review_work_id') or reading['work_id'] not in active:
                                    continue
                                record = records[reading['work_id']]
                                digest = workpaper_hash(record.workpaper)
                                if digest in rendered:
                                    lines += [f"当前内容复用前文记录 `{rendered_ids[digest]}`；不重复渲染旧稿或 superseded 壳。", '']
                                    continue
                                rendered.add(digest)
                                rendered_ids[digest] = record.work_id
                                delivery = project_workpaper_delivery(record.workpaper)
                                visible = sum(bool(entry.get('fact')) for entry in delivery['facts'])
                                if visible == 0:
                                    continue
                                guide = record.workpaper.generation.section_guide_version if record.workpaper.generation else None
                                record_path = next(path for path in (root / 'b-output').rglob('bp-work-*.json') if path.name == record.work_id + '.json')
                                canonical_hash = sha(record_path)
                                canonical = canonical_by_hash[canonical_hash]
                                assert sha(canonical) == canonical_hash
                                actual = (r1_companies.get(stock, {}).get('actual_latest_r1_record') or {})
                                lines += [f"实际内容记录 `{record.work_id}`；生成 guide `{guide}`；原分级可见对象 {visible}。", '',
                                    f"[全部原对象/指标/隔离项/审核与证据原件]({canonical})；SHA256 `{canonical_hash}`。", '']
                                if actual:
                                    lines += [f"实际最新审核 `{actual.get('quality_review_status')}`；origin `{actual.get('origin')}`；审核调用 {actual.get('review_call_count')}。", '']
                                if stock == '600977.SH':
                                    lines += ['原result的deadline_exceeded指旧祖先；最新R1 q=completed_with_open_findings/calls3成立。生成仍旧v6，R1只源核/修订/终核，不重算首次。', '']
                                if stock == '000750.SZ':
                                    lines += ['R1 incomplete、累计10物理到限，当前有内容不等于候选已终核或自动链完成；首次C3不足与原失败保持，不再重跑。', '']
                                    lines += ['最新R1使用限制：bs-n01引用限用，ps-n01支持C1/C2；C3信用融资利息角色仍partial。ccm-n01/oi-n01/od-02/mc-01四条已由模型隔离，不人工复活；first cm-003不是本轮ID。', '']
                                if stock == '601688.SH':
                                    lines += ['最新R1使用限制：F11.metrics[0]为本公司/issuer登记投顾3,906，原group标签错误，不得作集团人数/比较；N06分层客群引文不齐。C3其他8.75%的总部利息/参股基金收益角色仍partial，四主线基本内容保留。', '']
                                body = render_workpaper(record.workpaper, delivery=delivery)
                                source_heading = '\n## 来源\n'
                                assert source_heading in body
                                body = body.split(source_heading, 1)[0].rstrip() + '\n'
                                anchors = {}
                                for evidence in record.workpaper.evidence:
                                    key = evidence.evidence_id.lower()
                                    anchors[f'### {evidence.evidence_id}'] = f'{record.work_id}-{key}'
                                    body = body.replace(f'(#{key})', f'(#{record.work_id}-{key})')
                                source_index = ['## 来源索引（全文见原件）', '',
                                    f'[原始workpaper.evidence及source_spans]({canonical})；按下列evidence_id定位，原引文和页码未经改动。', '']
                                for evidence in record.workpaper.evidence:
                                    source_index += [f'### {evidence.evidence_id}', '',
                                        f"物理页 {', '.join(str(span.page) for span in evidence.source_spans)}；{len(evidence.source_spans)}段；{' / '.join(evidence.section_path)}；[原始证据]({canonical})。", '']
                                body += '\n' + '\n'.join(source_index)
                                # Nest headings and namespace anchors only; prose and values stay renderer output.
                                nested = []
                                for line in body.rstrip().splitlines():
                                    if line in anchors:
                                        nested += [f'<a id="{anchors[line]}"></a>', '']
                                    nested.append('###' + line if line.startswith('#') else line)
                                lines += ['\n'.join(nested), '']
                                displayed += 1
                            if not active:
                                lines += ['没有实际可见对象；不渲染历史空壳，也不据此判断原文没有披露。', '']
                            layer_count += displayed
                        counts[stock] = layer_count
            finally:
                logging.shutdown()
                os.chdir(previous_cwd)
                if previous_log is None:
                    os.environ.pop('QUOTE_DEV_LOG_DIR', None)
                else:
                    os.environ['QUOTE_DEV_LOG_DIR'] = previous_log
        assert all(sha(p) == digest for p, digest in original_paths.items())
        assert all(sha(root / p) == digest for root, files in frozen.items() for p, digest in files.items())
        main_manifest = read(FIRST / 'b-protection.json')
        assert len(main_manifest) == 555 and all(sha(p) == digest for p, digest in main_manifest.items())
        assert previous_output_hash is None or sha(OUTPUT) == previous_output_hash
        temporary_output = OUTPUT.with_suffix('.latest.tmp')
        with temporary_output.open('x', encoding='utf-8') as stream:
            stream.write('\n'.join(lines).rstrip() + '\n')
        temporary_output.replace(OUTPUT)
        return dict(state='rendered_original_workpapers', path=str(OUTPUT), sha256=sha(OUTPUT), rendered_records=counts,
            before_bytes=previous_output_bytes, after_bytes=OUTPUT.stat().st_size, old_human_copy_retained=False,
            source_fulltext_replaced_by_canonical_links=True, empty_or_superseded_shells_not_rendered=True,
            model_or_API_changes=0, main_writes=0, temporary_logs_removed=True)


if __name__ == '__main__':
    assert os.path.ismount(BAK) and all(os.environ.get(k) == str(BAK) for k in ('TMPDIR', 'TMP', 'TEMP', 'SQLITE_TMPDIR'))
    with patch.object(socket, 'getaddrinfo', denied), patch.object(socket.socket, 'connect', denied), patch.object(socket.socket, 'connect_ex', denied):
        print(json.dumps(render(), ensure_ascii=False))
