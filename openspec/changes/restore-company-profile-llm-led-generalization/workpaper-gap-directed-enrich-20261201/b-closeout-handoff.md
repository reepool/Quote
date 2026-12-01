# 6.GI B并行机械收尾交接

整组终态后已生成 `b-resource-summary.json` 和 `b-original-run-seal.json`。三股原TaskService均completed，原始inline增量各一份、全部未附A UseReview。三份canonical的精确路径/hash见resource summary，不重跑前段、不构造整家公司后继。冻结源码/CARD/plan/operator未改，新收尾helper不在runtime冻结表。

| 公司 | 物理 | 账本/供应商total usage | 恢复 | 自动源核状态 |
| --- | ---: | ---: | ---: | --- |
| 华泰601688.SH | 3 | 117296 | 0 | completed_with_open_findings |
| 国海000750.SZ | 5 | 106260 | 0 | completed |
| 深赛格000058.SZ | 3 | 75176 | 0 | completed_with_open_findings |

合计11物理/298732账本，11次usage均已知、费用unknown，业务墙钟555.225秒。各股前3次均为官方DeepSeek选章、官方DeepSeek抽取、既有Scorpio/Grok初核；finish_reason均stop。国海多出的两次是合同内修订/终核，不是恢复。开放的scope/不确定意见与程序失败分开，不把原文限用判成未完成。以上只报执行/资源，不是A对四个子问题的语义结论。

原模型稿/原核验/原始wire等已封存，原552和GFGH 504制品保持。执行根 `/home/python/Quote/data/QuoteBak/company-profile-6gi-b-run-T7eQ3pmc` 仍保留，待A完成独审、持久材料/发布核齐后明确同意清理；B未清此根。

## A发布输入（精确格式）

`b-publish.py` 的 `check` 仅在新的QuoteBak根加载本报告必要lineage，使用原writer/read/query/export进行预演。`publish` 才会写主根，必须由A明确授权后调用。B当前0主库写入、0新增模型、无重启、无提交/推送。

A审批JSON：

```python
approval = {
    "task": "6.GI", "authorized": True, "source_review_complete": True,
    "b_plan_sha256": "a2683fd38d8a115bf487278bbd6d5d0fda1fed265b23bd64026af27f3ef99b80",
    "publisher_sha256": "101e3cc5863f4fb4f931c64b91900c20191160e5b129f7c11480592596d45b4e",
    "original_run_seal_sha256": "3ce8ec62b56df1659f576077d92316071e0decf8482bc23115210eef2a68d10c",
    "targets": [{
        "instrument_id": stock,
        "raw_record_path": resource_company["raw_records"][0]["path"],
        "raw_record_sha256": resource_company["raw_records"][0]["sha256"],
        "audit_path": str(audit_path), "audit_sha256": sha(audit_path),
        "before_profile_sha256": plan_row["before_profile_sha256"],
        "use_review": A_use_review,
    }],
}
```

`targets` 可含A实际批准的1—3家公司，正常整批一次给齐；其中每个 `A_use_review` 是现有严格UseReview对象，`report`等于当前原报告、`reference_sha256`等于对应已完成A源审文件hash。全部本轮实际对象须有精确fact hash/evidence绑定的独立使用决定，保留source_only/withheld和主体/指标限用。A源审原件与最终UseReview可分开，避免审核文件hash自引用。

`gap_decisions` 沿原B交接字段；每公司只对原API冻结的那个gap最多一项，稳定声明hash已在plan row的 `target_gap_sha256`。A明确resolved/partial/unresolved及真实支持事实，国海两问题分别判断；partial保剩余问题并不关闭原双题gap。没有可靠精确判定时可不附gap_decision，不影响有用内容交付。源支持允许定性和subject/数字保真限用，不能用source_only/withheld/未final修订支持闭合。

## 命令与机械证明

全部先 `source /home/python/Quote/scripts/quote_dev_env.sh`。A决定并保存审批后：

```bash
/home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/b-publish.py check --approval /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/a-publication-approval.json --result /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-gap-directed-enrich-20261201/b-publication-check.json
```

仅在A批准实际写入后，将动作改为 `publish`，结果文件用新的 `b-publication.json`。不重用已有result路径以覆盖失败。helper先预演所有批准目标，再写第一条主记录；主根只追加A绑定安全增量，不追加原raw，不替换原公司root，也不重写模型的正文/数字/核验。

预演必须证明：原old事实与原source_only等逐条不变、新支持可读、只对A指明gap更新状态、其他同要素缺口保留、partial不关闭、query/export/新实例及聚合API投影一致。真正发布后再对主根重复三读一致、原552/504/本轮原始seal不变，交 `b-safe-api3.json` 作为A最后actualHTTP完整对照的一套权威JSON。真实HTTP与服务加载由A处理，B不联网或重启。

9项新机械检查19.28秒通过，另1项限用接点10.07秒通过：已核定性机制即便主体仍unclear/limited，也可按A显式源判关闭特定问题；原主体限制本身仍保留。均为控制数据工程证明，不是B新增真实语义判定。原15direct/29compat、HEAD旧query-ID断言失败和ASGI未完成继续按原结果保留。

本轮B新测试私有根清理及有限Review见 `b-closeout-readiness.json`；活跃/已终态但待A确认的真实运行根和A根不动。达成后只剩A源判、批准的原writer安全发布及最后actualHTTP，不再扩模型字段、样本或回归平台。
