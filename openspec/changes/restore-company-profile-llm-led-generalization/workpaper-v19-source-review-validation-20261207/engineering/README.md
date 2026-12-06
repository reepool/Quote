# 6.GY B2 离线可执行交接

2026-12-07。准备完成，全部计划为 `planned`，没有本卡真实模型调用或新外呼授权；本目录不是验收结果。B2未修改生产源码、共享配置、旧冻结制品或主119家/601文件，未commit/push。

## 输入与计划

`prepare_operator.py` 的 `prepare(root, config)` 只从6.GX `execution/original-execution.tar.gz`读取六个 `companies/<stock>/output/company_profile_common_core.v1/<originalworkid>.json` 原初核seed和远大两个原父记录。它校验GX原manifest的作者generation、workpaper/evidence/source hash，原PDF及native cache只读引用，不复制PDF或整库。原seed保持v10，旧审核不带入；远大两父只供读取谱系，不当模型答案。

| 股票 | 事实 | K | 最低物理 | 含恢复建议物理 | token工程建议 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 远大000626.SZ | 7 | 1 | 4 | 10 | 1,600,000 |
| 杭州600926.SH | 78 | 8 | 11 | 17 | 3,900,000 |
| 中际300308.SZ | 44 | 5 | 8 | 14 | 3,300,000 |
| 金域603882.SH | 20 | 2 | 5 | 11 | 2,700,000 |
| 芒果300413.SZ | 73 | 8 | 11 | 17 | 3,900,000 |
| 中联000157.SZ | 23 | 3 | 6 | 12 | 3,100,000 |
| 合计 | 245 | 27 | 45 | 81 | 18,500,000 |

六typed `CompanyProfileTaskPlan.v2`见 `plans/`，新增显式 `workpaper_review_policy=company_profile_workpaper_review.v19.focused-source-review`、`focused_review_shard_size=10`，保持原v10与高输出模式、`source_gap_follow_up=false`。新run_id及保存计划request_id均为6gy，不续GX预算。每逻辑最多一次恢复、每公司最多六次；小稿逻辑数少于六，不能耗尽六次恢复。A已确定发送前工程上限采用上表18.5M、每股12000秒、组36600秒/并发至多2，物理81；有价每股10元/组60元，无价unknown，全部仍待具体新外呼授权。

`input-manifest.json`记录来源/最终计划hash和现有owner确定性分片；`reference-presence.json`证8目标+24对照与GX逐对象相同。独立参考仅本地比较，未送模型，内容不改。最初5M/公司只是工程预演，已按A指令将六planned预算改成上表数值；旧候选hash及预算保在 `superseded-5m-candidate-metadata.json`，manifest逐股含 `changed_from_engineering_ceiling`。`final-preparation.json`仅零调用验证typed计划/min helper/cap覆盖已观察预留及全目标长度情景；原5M受控结果不改、不重跑。授权时还须冻结最终批准引用和计划hash。

## 已完成的唯一受控链

命令（先继承统一开发环境）：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-source-review-validation-20261207/engineering/controlled_verify.py
```

一次78事实原稿经原configured入口→TaskService→8分片+1宏观+一次非空repair/own-final→writer/query/export/fresh通过。仅替换外部transport，原事实原样作为受控候选，不作语义评分；package bootstrap只避免无关再导出启动，业务owner和注册真实asset/source路径未替换。旧utils再导出依赖在发送前补齐，前两次脚本启动在storage导入前退出，未启动configured任务或发送；只有一次实际78条受控链。

`controlled-result.json`、`controlled-ledger.json`、`controlled-wire-bindings.json`保留调用、hash、模型归属、11次原物理预留与结果。原v10作者/evidence/reading_scope保持，实际审核身份v19，下游review.calls完整11条，宏观/repair/final从token-0的前两个消息逐字一致；只证明可缓存前缀，不证明供应商命中或跨模型缓存。受控query/export/fresh完全相同。

实际片范围见 `specific-source-boundaries.json`：杭州oi-n03第5片含定义p8后为8/21/31/42/50/229/231，不含业务相邻p51；远大第1片含定义p5/6后为5/6/11/13/27/28/30，不含p12。片内仍共享其他事实所绑定的证据，不能泛化为保证杜绝跨事实借证。

上游8项定向测试由B1核查，本目录不重写算法、不扩展或重复测试。受控证明不代表模型实效或新准确率达标。

## 预算依据和边界

杭州11call实际reserved_input+reserved_output为1,684,235；最大六个不同逻辑请求各恢复一次追加1,134,301，合计2,818,536。60000输出升至所有许可profile共同cap65536，再留94,112。有效floor为16384/32768，60000高输出请求已覆盖floor。

`budget_estimate.py`复用实际网关payload、原确定性source/shard、原owner draft/feedback函数，采用既有账本的UTF8 payload bytes+256+effective cap；没有新token平台或推测单价。其他五份也按原稿逐片载荷估算，修订/终核用“所有原事实都是目标且候选等长”的保守容量情景；再按最大六个不同逻辑恢复、四个full-packet可变位置各128KiB、每次4KiB反馈余量，向上取整到十万。杭州该全目标情景含恢复为3,241,364，含明确可变余量建议3.9M；六份合计18.5M。

这是有具体长度情景的工程估计，**不是对任意LLM修订长度的数学上界**。真实新增遗漏、解释、改写及schema反馈长度可变；物理ledger仍是硬上限，可能到限未完成。未知单价费用unknown，缓存不抵扣预算；A可据此裁决最终保留额。

## 最窄运行依赖与待发送事项

`dependencies_for_one(code, config_dir=...)`只构造一股的私有storage、注册原asset、校验seed/PDF/native cache并返回原page_source与LLM config。`execute_one(plan_file, storage=..., page_source=..., llm_config=...)`只转发一次原 `execute_configured_task`，拒绝planned计划，无批量循环或自动新窗口。

待A：独立冻结参考/代码/配置及最终批准引用，取得本卡具体新授权；仅获准联网环境同进程dotenv、DNS/TLS/接线预检后执行。A负责组绝对clock、最多2在途、累计账本和停止决策。B2没有真实runner、没有重新抽取/选章或新补读能力；父稿、手工参考和旧审后答案不送模型。

待执行输入仅留 `input-manifest.json.runtime_root` 下六个原seed与远大两个父记录。批准后由A消费，结束/放弃后核无引用清理；原PDF/native cache和GX权威归档保持只读。受控DB/cache/export/checkpoints与重复输出已用完，清理范围/字节见 `cleanup.json`。

注意：本轮早期OpenSpec CLI状态命令尝试默认PostHog遥测，DNS被受限环境阻断；无业务或LLM联网请求。之后Python准备、受控链和预算计算均装有socket审计拒网钩子，受控链记录的网络尝试为0。未进行网络预检或付费调用。
