# 6.GN：只读窗口查询及 Postman 使用交付

开发、直接验证及**用户重启后的主服务加载核验已全部完成**。新增 `GET /api/v1/research/company/annual-profile-tasks` 复用原鉴权和原有限账本，区分当前代码支持的 v6/v7/v8 与实际安装策略，显示允许动作/股票、额度、排队/运行数量及 ready/exhausted/closing/inactive。GET 不构造执行服务、恢复任务或调用模型；已有 task_id 的 status/result 形状和历史窗口归属保持。

可直接导入[Postman 集合](../../../../docs/research/company_profile_readonly.postman_collection.json)，六项仅为目录、单股、批量、补读计划、窗口状态和历史任务读取，无处理任务 POST。任务查询使用原专用 Bearer，集合中令牌留空。具体语义见[原使用说明](../../../../docs/research/company_profile_http_tasks.md)。

## 验证及实际主入口

B 窄测试 16 passed / 1 warning / 18.87 秒；覆盖四态及优先级、v1/v2/显式指南、冷 GET、未安装/错误配置/鉴权、重复 GET 文件内容及 mtime 零写、旧窗口 status/result。仅替换外部调用的禁止点，未造新 LLM 处理链。一次 cacheprovider 参数冲突在收集前退出，纠正后才有最终通过；不把此结果称为语义或规模验收。命令：

```bash
source scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -m pytest \
  --confcutdir=tests/unit/test_research \
  --basetemp="$TMPDIR/company-profile-6gn-b-g7W03Apd/pytest" \
  -o cache_dir="$TMPDIR/company-profile-6gn-b-g7W03Apd/cache" \
  tests/unit/test_research/test_company_profile_6gn_window_status.py -q
```

A 有限源码审核未发现本卡阻塞问题；OpenSpec strict、改动 diff 检查及 Postman JSON/六请求范围检查通过，`ruff check --select E9,F63,F7,F82` 对两个 owner 和新测试通过。未重复运行已通过的 GM 语义/工程套件，非本卡的既有 dirty 不处理。A/B活跃时间未精确计时，不以18.87秒测试时间代替开发/审核成本。

[部署前实际回执](before.json)：目录 99、山东高速详情和四股批量 200，缺项计划 200 / `execution_started=false`；原 FP 任务 status/result 200、completed / 1 accepted / remaining 0，无 queued/running。新 GET 旧进程 405。dotenv 实际安装的是旧 v1 王府井一次 enrich；不能用代码已支持 v8 代表当前策略已使用双池或获新额度。

按原服务加载授权，A 最初仅尝试一次 `sudo -n systemctl restart quote-system`，返回 `sudo: a password is required`，当时未发生重启。这是服务器操作权限问题，非审批自动拒绝或模型故障，原记录保留。随后用户完成重启，实际服务启动于2026-12-02 23:07 HKT，MainPID=3832803、active/running；A未改dotenv、策略、共享配置或安装标记。

[重启后实际回执](after.json)证明新GET从405变200，返回exhausted/accepting_submissions=false、原v1策略、1已受理/剩余0/排队0/运行0，并单列v6/v7/v8代码能力。旧任务status/result仍200/completed、原策略hash/额度不变；新进程也加载GM的保存稿作者/复核元数据，不能要求旧进程所有任务元数据字节相同。目录99、山东高速完整详情及四股批量投影hash均与前置一致，缺项计划200且execution_started=false。555文件、dotenv、策略文件、任务数据库、双root安装pin及两份既有脏依赖逐hash不变。没有新任务、模型调用或生产权限扩大。

## 边界及清理

本轮新公司处理、付费、模型调用和任务提交均为 0，不导入 GM 三稿覆盖原研究库，不激活后继窗口、不改失败分数或开启新 20/100/生产。现有研究内容及缺项继续可用；正式质量仍未通过，本卡不声称理解质量提升。

B 测试根已清 90 文件、577558 逻辑字节，保留 0；A 前轮基线和隔离补丁六文件清理1280601字节，另清OpenSpec apply临时结果303382字节。本次实际核验后清check_live.py及收尾基线/隔离补丁共5文件1067891字节，两个本人临时根移除，不保开发库、凭据或无依赖脚本。保护依据同时见[离线保护](offline-protection.json)及本次after。正式源/并行及既有dirty不动；原开发提交cd349286已推送，本次只追加部署回执/完成状态并正常commit/push。

6.GN到此结束。下一主线是核心业务赚钱方式的自动覆盖和源审完成率，不再扩接口/状态层；按已存原文和真实payload证明供源或执行原因，再实施公司无关的最小优化，形成有实际变化与退出条件的后续卡。新的付费或正式验收必须另冻资源范围，普通缺项和供应链继续可缺，旧质量结论不回算。
