# 6.HH B1交接

B1完成，待A有限独审；没有当前未解决的失败。源码直接编辑共享工作区，未commit/push，未改OpenSpec主文档。开始/当前HEAD为`85d5b012562c1801decbd1a00b4225101bda32b0`。本交接只覆盖B1；A/B2另已完成主API发布，不把已授权的139家649文件增长当作B1回归。

## 实际选择与接点

在原`CompanyProfileTaskPlan` v2中显式设置：

```json
{"workpaper_semantic_boundary_policy":"company_profile_semantic_boundary.v2"}
```

省略或null不序列化此键；v1不允许显式启用。新标识进入原processing identity/hash及实际payload。普通first_read/run、selection/extraction（含原分阶段抽取）、initial/shard/macro/repair/own-final均接入；不是改全局旧提示常量。

新说明明确business_segment只表示公司自身业务/产品/行业分类经营行；外部行业统计可保有源正文，无法忠实表达主体时用既有unclear及原因，每个受影响指标独立限用。所选材料未获取不能扩大为整份报告未披露。程序不正则裁决开放语义，不新增主体枚举、公司规则、必填信息或审核轮次。

schema在原provider实际构造wire_schema后，只有新标识才深拷贝并覆盖subject_scope的description；类型、枚举、校验和旧schema不变。实际普通五阶段与v19稳定前缀/分片载荷已捕获，澄清不仅存在于system提示。

原enrich owner从当前同报告有效读取血统取workID/hash/reading_scope，送入targeted_reading.prior_reading_scopes；不送旧facts/人工答案/UseReview。按问题寻找互补证据，允许有理由的重叠，不强制财务附注/付费方/费率/供应链。原source-gap单次跟进直接复用该路径，不增加循环。保存review和独立enrich可以继承父稿新策略；保留已成功审核阶段时禁止悄悄升级原合同。HTTP模板经原_plan及磁盘重载保留显式选择，未创建或提交HTTP任务。

## 文件清单

| 文件 | 当前改动 |
| --- | --- |
| research/company_profile/workpaper_semantic_policy.py | 75行局部指令、版本解析和请求schema说明覆盖 |
| research/company_profile/task_entry.py | 可选v2字段、旧序列化保持、保存review/enrich策略解析及执行接线 |
| research/company_profile/workpaper_llm.py | 原选章/抽取请求及补读上下文 |
| research/company_profile/workpaper_review.py | 原初核/分片/宏审/修订/终核请求 |
| research/company_profile/operations.py | 保存策略兼容及原enrich父读取范围传递 |
| research/company_profile/stage5_provider.py | 原请求schema局部compose，旧模型schema不变 |
| research/company_profile/http_tasks.py | 显式模板策略可见，默认状态形状不变 |
| tests/unit/test_research/test_company_profile_6hh_semantic_boundary.py | 15个不同定向case，复用既有原入口与传输夹具 |

两dirty核心及dirty tests、utils/13配置、主目录均未由B1编辑；其他既有/并行改动保留。

## 验证及失败轨迹

当前15个不同定向case均已分别通过；复用同快照有效结果，并非声称最后一次15项整套重跑。普通配置任务的首读→保存计划重载→源核→修订→终核，v19两分片+宏审+修订+终核，同一run的source-gap→fresh enrich→源核、非空内容及原三读一致已成立。错误数字/错引用仍不能进入采纳终核。

以下为实际执行命令；所有命令先`source scripts/quote_dev_env.sh`，使用`/home/python/miniconda3/envs/Quote/bin/python -B`。测试文件记为`T=tests/unit/test_research/test_company_profile_6hh_semantic_boundary.py`。测试指定了本轮QuoteBak根下的basetemp及cache_dir；该临时根现已清除。

```bash
QUOTE_HH_B1_PROOF=/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-semantic-boundary-api-delivery-20261208/engineering/b1/request-proof.json /home/python/miniconda3/envs/Quote/bin/python -B -m pytest -q "$T" --basetemp=/home/python/Quote/data/QuoteBak/company-profile-6hh-b1-kFA2pQYa/final-tests -o cache_dir=/home/python/Quote/data/QuoteBak/company-profile-6hh-b1-kFA2pQYa/pytest-cache --tb=short --show-capture=no
```

该次13项为11通过/2夹具失败：新增独立enrich计划用了默认报告hash；保隆真实较大packet超过小型夹具的合成120k上下文限制。均仅修验证夹具，未放宽生产预算/来源约束。此前捕获器重复包装、稳定前缀分消息与动作名误识别、dummy credentials和cacheprovider启动问题也已修正，不是供应商/模型失败。

随后使用相同命令选项，仅改以下selector与basetemp尾目录；对应当前变化的最新结果为：

| pytest selector（均在$T） | basetemp尾目录 | 最新结果 |
| --- | --- | --- |
| ::test_configured_two_stage_saved_review_inherits_policy_through_own_final | configured | 1通过，53.88秒 |
| ::test_real_hg_drafts_reach_new_source_review_wire_without_answers | hg-drafts | 2通过，22.68秒 |
| ::test_omission_matches_starting_head_five_actual_payloads、::test_omitted_and_null_keep_serialization_hash_and_identity、::test_retained_stages_cannot_silently_upgrade_old_contract、::test_http_template_persists_explicit_v2_selection_without_sending | final-compatibility | 6通过，6.23秒 |

其余6项（focused、source-gap、两个源硬检查、天健/江苏两个实际范围）复用同生产源码快照在13项运行中的有效通过结果，不重复宽测。源核语义由受控输出代替，测试通过不代表模型理解提升。

另外直接调用旧GK v1形状测试和GW两项兼容均通过。GL两项历史固定哈希测试的抽取项仍不匹配旧常量；未修改旧预期。已分别动态加载开始HEAD的llm/review代码，捕获旧默认及v6各五阶段实际载荷，与本轮省略策略逐字相等，证明该差异先于本轮存在。对应实际hash见request-proof.json。

最后执行：

```bash
/home/python/miniconda3/envs/Quote/bin/python -B -m ruff check --select F research/company_profile/workpaper_semantic_policy.py research/company_profile/stage5_provider.py research/company_profile/task_entry.py research/company_profile/workpaper_llm.py research/company_profile/workpaper_review.py research/company_profile/http_tasks.py tests/unit/test_research/test_company_profile_6hh_semantic_boundary.py
git diff --check
```

均通过。operations.py未扩大静态检查到其既有无关unused-import。有限自审及A已阅主要diff暂无新增业务阻塞；未做旧302全套或新模型验证。

## 实际保存材料与资源

唯一请求证据为[request-proof.json](request-proof.json)，只保必要hash、实际schema主体说明、范围和夹具阶段说明，不复制完整源正文/数据库。含开发中间传输捕获及最终有效摘要，均为受控传输；HG-issue-source条目指定最终原对象与发送数。

- 第一创业原workID `bp-work-6baacf2cbefc1af60d2da50c`，F-REV-004/005连同原源进入新版实际审核请求：1捕获/0受控回复。
- 保隆原workID `bp-work-fb197e09f2141451ebe8e550`，OD-F02/03实际进入新版分片请求：4捕获/前3受控回复；到目标时终止，不生成新语义意见。原事实均未改写。
- 天健保留原5—31/182—185及此前补读范围，761个报告内标题；江苏保留原父范围及28—32补读范围，559个标题。实际选章请求含具体问题+这些范围，不含旧答案；没有返回新选章结果，不能称已选中105页或补齐缺项。
- 新供应商HTTP=0、真实模型响应=0、实际新增供应商usage/费用=0；测试里的预算预留、usage及回复是显式夹具，不是实测消耗。未验证真实新策略的漏检率/召回/准确率，不改变HG355/359、31/33和旧失败。

## 清理与权限

开始未发现本人可确认无依赖的前轮残留，A/未知归属目录未动。末端扫描本轮精确临时根无活跃句柄、无同用户进程读取拒绝后，已删除`/home/python/Quote/data/QuoteBak/company-profile-6hh-b1-kFA2pQYa`，释放21,220,995文件字节；仅为可重建测试库/源句柄临时文件/缓存，根已不存在。正式PDF/native/cache、HG/HC/HE原件和共享日志均未清。需要的证据保留上述单文件及本交接。

B1不主写、不联网、不重启、不commit/push。A可在本快照上有限独审、同步主文档并隔离提交；无需为本卡再跑模型或重复整套旧验证。活跃开发时间仅能估算，未单独精确计时；所有业务/语义真实运行时间为0。
