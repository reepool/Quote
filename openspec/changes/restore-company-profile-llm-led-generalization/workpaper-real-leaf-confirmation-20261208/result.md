# 6.HD 真实登记入口修复确认与条件交付准备

2026-12-08。当前授权只覆盖零模型入口验证及必要实现，不覆盖新的真实付费处理。沿产品 v9、验收 v2 与 A/B v3，原 HC 首发失败、277901 未知预留和所有旧成绩保持。

## 已证实的业务断点

皇马 603181.SH 与泰凯英 920020.BJ 均以当前封存的真实 leaf 执行：原登记 owner、原 TaskService、真实报告身份构造、send_guard、原回执和预算逻辑保持，只将已有 LlmClient transport 注入点替换为不转发的最低 HTTP delegate。三许可域名真实 DNS/TLS 成功；两股各捕获一次请求，报告 ID 分别为 `asset_7f945179da482a61765875cc318ddcac`、`asset_27bac67dafb588fe820e29bb2c42db38`，与实际登记资产及原文 hash 相符，不再误用公告号。

两次原回执的 request 与捕获 payload 完全一致，预算均先准入并在捕获终止后记录 failed_or_cancelled。它们是测试预留 146624、131277，**不是供应商实测用量，也不与 HC 原 277901 合并、冲销或成为新额度**。模型 HTTP、模型响应与可读画像均为零；没有测试答案或完成稿。原重复 leaf marker 拒绝再入，错误公告号/文档版本仍由原守卫拒绝。

原 harness 两次都返回 `capture_failed`，记录不改写。根因有二：递归 JSON glob 把原 owner 的 pending checkpoint 算成画像；`sys.setprofile` 仅观察主线程，漏记工作线程的守卫/回执/预算调用。A 在原封存应用下独立读取两股 `query.profiles=[]`，逐核实际 request/ledger/hash 和保持不变的构造链后，分别给出独立入口通过结论。它不是把缺失的调用事件补造出来。harness 仅前瞻修正画像判定和线程观察，并以针对性离线例复验，不为修日志重跑这两股。首份 A 读取脚本的相对路径被原 bootstrap 改 cwd 影响，改绝对路径后复验；这也不是模型/业务错误。

独立证据见 [皇马](real-leaf-603181.SH.json)、[泰凯英](real-leaf-920020.BJ.json)。原始失败摘要、当时 seal、测试标识、预检、请求回执与账本只归档一套；无 DB、PDF、凭据、整套源码或 native 副本。

## 条件交付实现与使用边界

原薄 dispatcher 新增显式 `repair_delivery_first_two_then_rest`：先原两股，真实完整链、原查询/导出/新读及预算一致后等待 A 对实际当前稿的独立原文核验。A 的本地放行记录须绑定本次 seal/group/approval、两股报告/源/current work/workpaper、终态/账本和实际源审文件 hash，才继续原十八股。A 判断语义；程序不把模型同意当真值，也不新增首稿 99% 或全字段必填门槛。组时钟持续累计，失败、unknown、BLOCK、过期/漂移放行或无完整公司窗口均停止后续；ordinary 旧 scope 保持。

完整名单、资源、放行形状和限制见 [conditional-plan](engineering/conditional-plan.json)。[新 prospective manifest](engineering/prospective-manifest.json) 已冻结当前 302 文件身份与原 cohort/计划索引/参考；原 seal 显式接受这个当前输入，不再要求改写 HC 历史清单，默认旧行为保持。实际私有运行根及付费授权均未创建，批准后只恢复三份已归档 native，不重解析/复制全库。捕获 adapter 为 `f23d9a75…`，最终 `bd6231c4…` 仅再补封存输入接点；A 比较 leaf、guard、身份构造、verify、dispatch 和 phase2_gate 的函数 AST 均完全相同，未为准备封存再跑两股。

本次不是新未见 S2，不重判 HC 首发；金融仅银行/证券，无未见保险。95% 核心召回、99% 已审准确率、18/20 首次及 19/20 最终可用目标与已知错误隔离保持，但当前 **没有真实模型质量成绩**，不能据此进入 100 家、主 API 发布或生产。供应链、普通补充仍可缺。

## 验证、清理与交接

验证命令均沿 `source scripts/quote_dev_env.sh` 与 Quote Python：`engineering/test_capture_leaf.py` 7/7；`engineering/test_conditional_dispatch.py` 13/13（A 实跑 50.496 秒，含新封存清单接点）；针对性 Ruff F、`git diff --check`、OpenSpec `validate ... --strict` 通过，CLI 遥测关闭。有限独审确认两项 harness 缺陷属于应修问题；A 收尾再发现 NFS 上打开 lock 时删除整个根导致 OSError，已修为锁内删内容、关闭后删锁与空根，并新增实际 CLI 回归。修后无剩余已知阻塞。测试 standalone 装载问题已修，不降低断言或篡改真实结果。

主研究 119 家 / 601 文件逐 hash 不变，共享 13、既有两核心 dirty 文件、GZ/HB/HC 原档与旧质量结果均与开始基线一致；其他既有工作区改动不纳入本次提交。原捕获证据 [original-captures.tar.gz](original-captures.tar.gz) 共 13 项、约 140 KiB，SHA-256 `8c744335a2417f55db581d39640e1243b36fe94ac4816dc1b01dcff2b58c6fa2`；无全库、凭据或来源全文重复归档。两份约 15 MiB 的本人 app/native/测试库/日志根已清，约释放 30 MiB；首根旧清理失败遗留空目录已用确切路径 rmdir 移除，第二根通过修后 CLI 清理。原测试 authority 在捕获 finally 已撤除，0活跃任务/残留运行许可；当前只保必要持久证据和拟议元数据，批准前不建立付费根。A 本轮约 1.5 MiB Git 基线备份与核验脚本用于隔离暂存，完成提交前后删除，不留第二份证据或新清理平台。

后续只有一次具体新授权后，才可按同名单条件计划执行：每股 18000 秒 / 15000000 保守账本 / 35 物理含 8 恢复、每逻辑最多 1 恢复 / 2700 秒；整组 180600 秒 / 300000000 账本 / 700 物理 / 160 恢复、最多 2 在途。有价部分每股 10 / 组 200 元，无价总费用 unknown，不承诺人民币总额；现有双池仅接收公开目录、所选原文和公开派生稿，独立参考不送模型。先两股过实际完整链及 A 源核才发余十八，不热修、不追加窗口/公司/额外付费补救，不充值/改共享配置/启主库或生产。HC 原失败不回算，不能借旧余额启动。
