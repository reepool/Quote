# 6.HC B2 准备交接

源码稳定，准备完成、待 A 末审及之后具体整组批准；真实 0/20，质量未评。不改 v11/v19 语义，实际变化仍是 HB 有限托管／保存前缀能力。本轮仅 engineering 增量，未提交、暂存或推送。

唯一当前 planned seal：`/home/python/Quote/data/QuoteBak/company-profile-6hc-b2-seal-qjrrCK0p`，SHA-256 `56fd0d91eda1d50d6e458807e01fd2dad0f8ae1b0d55565712b60916db60cf82`。详见 [readiness.json](readiness.json)。A 可在同 root 追加非授权 `a-final-freeze.json`；它绑定该 seal、20/60、`human_references_excluded_from_model=true` 及原 reference-freeze 中全部 repo-relative path 转绝对路径后的 `reference_files` hash 映射，不复制参考正文进 app。没有随后具体 `approval.json`，start/leaf 拒绝运行。普通首发与新增付费后继分开，未批准任何后继。

验证：一次实际 HB 瞬态 host 正常退出，旧 GR fixture 经原 configured run 完整 12 mock 请求、一次 core enrich、非空修订／自己终核及 query/export/annual/fresh 成立，见 [controlled-host-result.json](controlled-host-result.json)，未重复跑。11 个新边界短 case 通过；A 指出的 submitted 后终态 unknown 续派问题另补唯一直接 case，保 unknown、停未派并让另一在途正常收尾。最后依赖变更只做封存自身入口检查：实际动态导入封存 GZ helper／HB operator，命令使用封存 dev-env，20 typed planned／route／native hash 全通过；root 内 `inspection.json` 为有效回执，hash 见 readiness。0 模型、0 凭据装载及0网络的封存检查不等于真实质量或长时 SLO。

资源：每股 18,000 秒／15M 保守账／35 物理含8恢复／每逻辑≤1恢复及2700秒；一次固定20提案 300M／700物理／160恢复／180,600业务秒、最多2独立叶进程在途。公司 RuntimeMaxSec 18,090、组180,720、stop grace30秒，另披露启动及stop/post余量。5个实际profile／7个route成员的有效floor/cap/high/xhigh及whole/K/macro/一次修订final+一次enrich组合估算见 [resource-proposal.json](resource-proposal.json)；价未知不承诺组人民币总上限，旧 grant 不迁移。有限2在途机制已机械验证，未声称真实双股供应商吞吐已测。

有限 Review 修复均为当前执行阻塞：unknown提交／未知终态须停派、原 failure_key 接线、封存 helper 缺件及 host/env 路径闭合；HB旧源码／共享业务owner不改。其余仅 dict()/nested-with 风格后置。Ruff（忽略该两类风格）、OpenSpec strict 通过。旧 GZ 同hash部分按 [reuse.json](reuse.json)复用；HB已改变的owner明确不冒称同hash，而由这一次当前完整链证明。仅metadata/cohort变化不重跑语义。

准备失败轨迹：系统`/usr/bin/python3`缺pydantic后改用已有Quote环境；typed plan初用严格Python对象校验，改为原owner支持的JSON roundtrip；首次collect早于host终态仅报告未终结，随后读取同一unit成功回执，没有重启/重复请求。请求依赖版本warning属既有非阻塞项。修复前的中间seal身份由cleanup保留hash，不保多份过时app。

保护与限制：[protection-result.json](protection-result.json)核主119/601、shared13、旧GZ/HB保持；另有他人并行商品模块变动，不由本任务产生。开始的OpenSpec遥测DNS失败已如实列入readiness，此后禁遥测和socket审计；不能把整轮称为零DNS尝试。主API只交 [api-load-manifest.json](api-load-manifest.json)，0写／0重启。固定知识截止仍为2026-12-07，未因跨日刷新。

清理见 [cleanup.json](cleanup.json)：实际短host已inactive/dead/MainPID0，临时库／PDF／响应和host marker用后清；旧planned seals均无授权／业务entry，核hash和占用后回收；B1三新native470541字节复制到当前seal并hash一致，原临时根已清，source/cache-index原provenance路径不改。只保当前待批seal，取消或实际执行完成并归档后清。开发活跃时间约35–40分钟，精确等待/活跃拆分未知；正式复验次数0。
