# 6.GO 同进程跨循环执行接线发现

国海原first_read的真实选章已返回，选入`40、利息净收入`、`41、手续费及佣金净收入`及投资收益短节；随后`drain.semantic.errors`记录`RuntimeError: <asyncio.locks.Lock ...> is bound to a different event loop`，没有发出抽取请求，没有形成底稿。原result为incomplete、队列semantic/retry_due，预算和实际导航响应保留。

原`stage5_provider._run_complete`在未传runner的同步调用中使用`asyncio.run`；`LlmClient`缺省持有进程级pool/provider协调器，pool中有`asyncio.Lock`。本次薄工具在同进程并发三个TaskService，导致不同同步调用线程/循环竞争同一协调器；这是本次并发执行接线与公共客户端循环所有权的组合问题。单线程受控传输及此前串行HTTP观察不能证明该并发方式成立，不归因于LLM漏读或此次超时优化。

A在不改在途代码的前提下，将尚未使用且无底稿不可执行的国海review_batch入口，等额改为独立进程的一次原run完整链。新进程使用相同封存业务代码、配置和公开来源，未装载旧国海答案；既有同公司和整组预算/次数/截止不增加。原首次失败保持，补救与首发分列。具体授权接线见任务卡的A改绑段及`a-corrective-freeze.json`。

该做法只验证当前开发运行的进程隔离，不声称主服务的任意多循环并发已经修复。后续并行批次须使用同一公共网关事件循环或独立工作进程，不能直接复制本次同进程多TaskService的并发方式。若需公共网关支持跨线程/循环共享异步状态，应由公共网关owner处理；本卡不越界修改utils/llm，也不新建重试或协调器平台。
