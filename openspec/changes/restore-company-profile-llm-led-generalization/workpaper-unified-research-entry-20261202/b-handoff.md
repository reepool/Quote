# B3 GM 普通 HTTP 隔离交接

当前：初始源码/config/env快照、三份官方metadata及独立ResearchStorage已准备；三份原默认PDF解析cache均实际命中，0复制PDF/cache/历史答案/主库。等待A确认B1/B2 owner hashes后一次finalize，未启动服务或网络，未发模型，未执行Git。用户提供基线9d14cd38；initialdirty/parallelfutures与所有产品owner均未修改。

已完成离线config核对：LLM enabled、双池6个许可成员credential-present全true、HTTP token-present=true，root0700/env0400；见b-configcheck.json。3个B3脚本语法通过。一次额外ASGI GET检查挂起后已中止，未计通过、0业务POST；不再扩该测试，非空普通HTTP证明复用B1。最终check只核真实service构造、0提交、有限policy和root，不模拟模型。

私有根：`/home/python/Quote/data/QuoteBak/company-profile-6gm-b3-yudp_tfy`，root0700、env0400。源/参考由a-source-freeze.json约束，参考正文不进入快照或模型输入。GL两B根已逐路径核不存在，A旧根按A确认及6gl-a目录匹配均无；无他人物清理，本轮释放0字节。保留本根至A独审及必要原件单套封存后再清，不自动删根。

## A最终owner绑定

A在`a-owner-freeze.json`写`owners`（repo相对路径→已确认SHA256）及`plan_fields`：

```json
{"owners":{"research/company_profile/task_entry.py":"<B1确认hash>","research/company_profile/http_tasks.py":"<B1确认hash>","research/company_profile/workpaper_llm.py":"<B2确认hash>"},"plan_fields":{"section_guide_version":"company_profile_section_guide.2026-12-02.evidence-review.v8"}}
```

如B2实际改变workpaper_review/workpaper_sections/workpaper等直接owner，一并列其确认hash；只吸收所列owner，不重新复制shared源码/config/env。工具另刷新本人的b-runtime/b-client。没有provider/identity/phase替换，没有旧b-stage。两个动作仍通过原HTTPservice→execute_configured_task→CompanyProfileTaskService→公共池→原writer/read。

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-unified-research-entry-20261202/b-prepare.py --owner-freeze /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-unified-research-entry-20261202/a-owner-freeze.json
```

产生b-ready.json和b-execution-freeze-draft.json：普通route列表、safe成员/host/resource/模型/思考/超时/floor/secret-present、预算、源码/配置/secret文件指纹及root权限；不存secret值。后者仅执行绑定草案，非追加许可。A沿已授权整卡写a-execution-freeze，不再次向用户请批。

## A获准网络环境中的顺序命令

同一获准环境先做DNS/TLS；只对冻结成员host核连通，不发模型请求：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/data/QuoteBak/company-profile-6gm-b3-yudp_tfy/snapshot/b-runtime.py preflight
```

A复制执行草案为a-execution-freeze.json，保所有hash，填现有授权reference、`authorized:true`、`network_preflight_sha256`（本人根b-network-preflight.json的SHA256）。这只冻结当前已授权执行，不扩模型/资产/次数/预算。

启动命令（A运行，B3不启动）：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/data/QuoteBak/company-profile-6gm-b3-yudp_tfy/snapshot/b-runtime.py serve
```

仅bind127.0.0.1:0，系统分配可用端口且不使用8000；b-endpoint.json存base URL/pid，令牌仅本地.env、Authorization header，不进URL/日志/文档。原router挂/api/v1，不装主app或data_manager，不改quote-system/主API配置。另一获准终端运行：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/data/QuoteBak/company-profile-6gm-b3-yudp_tfy/snapshot/b-client.py run
```

固定H→G→M，每公司first_read→review_batch，一请求一家，request_id固定`6gm-<股票横线代码>-<action>`；POST仅一次，状态GET轮询不是业务重试。最多6次提交，拒绝的复核不能挪名额；无稿复核走原409。每阶段原3000秒/100万保守账/6物理/3恢复、每逻辑3、有价5元；整组18000秒/600万/36物理/有价30元，无价unknown。首次POST前创建不可复用组marker；新POST前必须剩余≥3000+30秒，否则not_started_deadline。原owner锁串行，无新增业务并发。实际最新stock reading的typed execution_failure相同且连续两家才停未提交；成功状态清空失败，未知不借别股/祖先充数。

组绝对截止由server watchdog触发正常shutdown→原close/TaskControl.request_stop，不改预算或另造共享预算；在途按原owner有限收尾。client结束后A对本临时服务发送SIGINT（前台Ctrl-C即可）；等b-server-closed.json确认真实workers已join。不可热修/重开组/换ID/增窗/第4家/第7请求。

## 后处理与单套证据

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -I -B /home/python/Quote/data/QuoteBak/company-profile-6gm-b3-yudp_tfy/snapshot/b-client.py collect
```

收集前必须服务已关闭。原query/export/fresh与最后实际HTTP批量核同投影；原export生成的重复正文只保hash/一致性回执，完成单套归档后清该次export副本。保每阶段目标stock的GET result、详情hash回执，最终批量一套、原canonical/wire/plan/checkpoint/失败/ledger。DB/config/env不归档。首读与自动核后按阶段分开，A人工研究保护另交，不修改原结果或评分。全部失败也保原请求/状态/失败/账，不能宣称有稿或质量通过。

B3只做接线与一致性，不做语义评分/业务修复。A审核后按原卡保必要一套和最小源码差异/安全配置指纹，再清本人运行根。具体质量、实际模型归属和资源以原回执及A独审为准；当前新真实公司数0。
