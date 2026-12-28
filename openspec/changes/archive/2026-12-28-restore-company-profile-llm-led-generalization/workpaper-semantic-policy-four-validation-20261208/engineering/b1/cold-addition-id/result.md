# HI终态后的单根因冷修：新增条目ID碰撞

冷态工程修复完成，待A有限审核；没有对HI原四份实际运行补窗/重跑、修改冻结app或原runtime、绑定metadata、主139/649和新模型。原保隆8calls/230724账及incomplete保持，原23physical/613050组账不改。本修复不声称产生真实新增事实或改变原实效成绩。没有commit/push。

## 原因及最小修复

真实006 macro的`macro-01`指直发/仓储的主营收入规模，`macro-02`指TPMS同时服务OEM/AM。旧HG底稿已经有`review-add:M:macro-01`仓储定性及`review-add:M:macro-02` DILL角色，两组不是同一含义。原程序机械派生相同target ID而拒绝新意见；这是程序ID分配问题，不是OD-F02/03行业目标未被本轮模型识别。

仅显式选择新`review_owner_binding_policy="unique_existing_fact_id_and_review_local_additions.v2"`才生效，沿既有`workpaper_review_owner_binding_policy`单flag传递，不新建字段体系或框架。旧V1及省略策略保持。

V2对本次合法material omission的新增target若撞已有fact，使用准确seed的hash与finding ID产生确定性`:local-<digest>`后缀，并避让已有facts、当前已分配target和当前其他finding默认ID。既有fact和已有关联ID不改，不做语义合并。相同seed的普通接续可重建同一映射；新增候选ID只在受控repair/own-final中采用。

同一局部映射贯穿补充关联、repair_targets、坏源隔离、候选暂存、终核initial_findings选择及采用；保原错source/超界/自身终核检查。已有recovered-repair的V2目标取自己已经保存的revised_fact ID，以免恢复时重造旧碰撞ID；旧策略该分支不变。旧saved-wire/response计划仍只V1，直接V2 saved-wire明确拒绝，不把旧成功wire改用新合同。没有改变任何共享schema、语义prompt或供应商配置。

## 文件

- `research/company_profile/workpaper_review.py`：新枚举常量、版本选择、review-local新增ID及现有目标消费映射。
- `research/company_profile/workpaper_llm.py`：原identity生成接受显式V2。
- `research/company_profile/task_entry.py`：原可选plan Literal接受V2；省略/null序列化不变，saved响应计划仍约束V1。
- `tests/unit/test_research/test_company_profile_6hi_review_addition_ids.py`：6项直接case；加复用原计划hash兼容2case，共8个不同case。
- 本目录[original-macro.json](original-macro.json)：紧凑真实006响应/原receipt及response hash，不保存完整重复request/source。测试父稿复用持久HG原workID `bp-work-fb197e09f2141451ebe8e550`，无QuoteBak实际run路径依赖。
- [proof.json](proof.json)：本次工程结果及原existing ID的内容hash。

## 实际验证

真实macro内容SHA256为`d8433bb3fccde32d599e4a2d267b9b9d4b3be055afd6a4921ba09defe2ba2eca`，与原006精确一致。初核分片覆盖及后续repair/final均为受控传输夹具，非新模型返回。

V2分配：

| finding | 新target ID |
| --- | --- |
| M:macro-01 | review-add:M:macro-01:local-f9ac81fd44f89991 |
| M:macro-02 | review-add:M:macro-02:local-e59af4b95b5f77d4 |

同seed两次分配完全相同；42原fact逐字段不变，受控新增2条经过一次合并repair及自己的own-final后得到44条测试结果。未写原writer/主API，不作为实际新补充交付。

V1和省略策略均保留原2个collision拒绝/incomplete，不发生repair或覆盖旧fact。坏source及越界候选均不能进入own-final或晋升，原42条保持。V2 plan/identity可显式选择，V2不承接旧saved-wire。旧v1/v2省略/null计划的固定hash测试通过。

所有命令先`source scripts/quote_dev_env.sh`，本轮TMPDIR/TMP/TEMP/SQLITE_TMPDIR统一QuoteBak。实际运行：

```bash
QUOTE_HI_COLD_ID_PROOF=/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-semantic-policy-four-validation-20261208/engineering/b1/cold-addition-id/proof.json /home/python/miniconda3/envs/Quote/bin/python -B -m pytest -q tests/unit/test_research/test_company_profile_6hi_review_addition_ids.py --basetemp=/home/python/Quote/data/QuoteBak/company-profile-6hi-cold-id-OhArPjvN/tests -o cache_dir=/home/python/Quote/data/QuoteBak/company-profile-6hi-cold-id-OhArPjvN/cache --tb=short --show-capture=no

QUOTE_HI_COLD_ID_PROOF=/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-semantic-policy-four-validation-20261208/engineering/b1/cold-addition-id/proof.json /home/python/miniconda3/envs/Quote/bin/python -B -m pytest -q tests/unit/test_research/test_company_profile_6hi_review_addition_ids.py::test_v2_real_macro_collision_gets_deterministic_local_ids_and_own_final tests/unit/test_research/test_company_profile_review_owner_hint.py::test_absent_selection_preserves_old_plan_hash_and_new_identity_is_distinct --basetemp=/home/python/Quote/data/QuoteBak/company-profile-6hi-cold-id-OhArPjvN/final-compat -o cache_dir=/home/python/Quote/data/QuoteBak/company-profile-6hi-cold-id-OhArPjvN/cache --tb=short --show-capture=no

/home/python/miniconda3/envs/Quote/bin/python -B -m ruff check --select F research/company_profile/workpaper_review.py research/company_profile/workpaper_llm.py research/company_profile/task_entry.py tests/unit/test_research/test_company_profile_6hi_review_addition_ids.py
git diff --check
```

结果：首命令6通过/18.38秒；第二命令3通过/15.29秒，其中1项是改进proof后的相关复验、2项是旧hash兼容；不是9个不同case。Ruff F与diff-check通过，无当前失败。未跑HH15、host生命周期或四份longmock。

## 边界、保护及清理

0新供应商HTTP/真实模型响应/付费usage/补窗/主写/重启。测试控件的no-op/repair/final都是夹具，不能证明真实新增文字/数字有源或模型语义改善。A继续负责原文审核及HI实际23次运行的归档、成绩和安全研究交付；冷修只供之后显式新策略，不热改原冻结合同。

只读检查确认：冻结app内原`workpaper_review.py`、`workpaper_llm.py`、`task_entry.py`三文件仍匹配原seal；原保隆owner-result的review_status仍为incomplete。B1未编辑冻结目录/绑定metadata/原结果。既有dirty核心、B2 operator和其他团队内容保留未触碰。

已扫描本人精确测试根`/home/python/Quote/data/QuoteBak/company-profile-6hi-cold-id-OhArPjvN`无活跃句柄，仅删除可重建测试临时/cache共1,729文件字节，根已不存在。原HI两个运行/host根、A/未知归属目录及正式source/native均未清；必要紧凑证据只保本目录一份。没有提交或推送，留A统一审核/隔离Git。完成定义限于这个P1的显式新策略和直接回归，不保证LLM下一次一定写出/通过这两条补充。
