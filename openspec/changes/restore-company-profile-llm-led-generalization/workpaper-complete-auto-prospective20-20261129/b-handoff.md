# 6.GA B 运行准备交接

## 本轮末端交付（2026-11-29）

测试范围后续增补：按A指令仅将新测试的catalog股票选择改为排除本卡manifest固定20后断言原59。已在79股根上仅单跑该项：1 passed/169.57秒，其余47项及应用hash复用，不重跑48。最终test SHA256=`af87922f3e6a9f5db3624c9eb7e4b5098785893a93bd14bfd220babe52f65bb5`；独立回执见 `b-original59-scope-followup.json`，临时测试根已清除。原48回执与首发API未改，A发布/阶段not_passed裁决不由B改变。

已完成B收集及A在401文件封存后明确授权的最小P1。实际20/20执行结束，98物理、3325098保守账本、0恢复、4066.186581业务秒、source-idle0；98份业务回执均HTTP200，费用unknown，审核助手通道503不混作业务失败。质量/固定分母及安全交付裁决仅由A负责。

唯一证据入口：资源及实际wire指针 `b-resource-summary.json`，每股first/automatic原record/API/hash与分模型usage `b-final-run-receipt.json`，实际阅读范围/字符及作者指针 `b-source-selection.json`，原版20股query/export/fresh及原自动快照等值 `b-read-consistency.json`，20库必要原owner rows `b-owner-rows.json`。汇总不复制workpaper或source_text；原raw/checkpoint/wires保持唯一权威实物。

P1仅修改 `research/company_profile/workpaper_delivery.py`（21新增行）及新直接测试 `tests/unit/test_research/test_company_profile_rejected_candidate_gaps.py`：真正未采用且当前不可见的事实/候选以原fact/finding/evidence和已有拒绝原因公开具体gap，不露坏值、不复活正文、不新增调用、不更改原模型/审核/源/hash。已final采用或仍可见不造gap，普通omission可同时有gap和建议获取，不把两种投影当两条质量对象。13新增加35相关delivery/read用例合计48 passed/165.94秒/6 warnings；立讯mc-001、宁沪建造收入真实保存材料的API/query/export/fresh通过，原59与精确旧实现对照的全部facts/metrics/evidence/authors/limits保持，仅gap/suggestion可增，不宣称完整profile bitwise相同。具体hash/命令/Review见 `b-postrun-gap-fix.json`。未修其他数值消费或模型语义问题，未重评原分数；服务重载/发布由A另行处理。

组后原因按最多三类收敛：原数字/单位源消费、模型源核未采用、具体缺项消费不可见。保存目标回放及原文件JSON指针见 `b-saved-rejection-diagnostics.json`；4股（宁沪、金陵、工商、光大）存在数值源拒绝后整条事实不在当前正文，不等于4股基本业务均失败；核心影响沿已有A独审，宁沪实际主干缺项、工商3/3支持分列。没有全报告扫描/PDF重读或新模型。原自动层拒绝候选及API缺项映射见 `b-rejected-candidate-api-gaps.json`，不以修复后gap回算原首发。

清理见 `b-terminal-cleanup.json`：在资源/owner/query证明落盘并先报A后，核独占锁、文件hash和可见/proc无其他占用，删除20本人DB目录及两轮测试目录（36544937字节）；此前删除重复导出16580628字节。必要原PDF/解析缓存、401首发及旧FY393/FZ79、原459研究文件和20既有dirty不动。本轮无Git操作，无模型新增。下文保留当时准备状态/失败轨迹，不作末端当前状态。

状态：最终20家离线 prepare 已完成，`b-plan.json` SHA256=`73c5e6c526e62dd06fefb460ee8db0c669eda9e538de342bfb42242761c851c3`；等待主A冻结后从获准联网环境执行唯一 run。20份官方元数据/PDF/hash/共享原解析owner缓存均已就绪，未构造client或模型发送。本轮不做 Git，不改应用/共享文档/旧制品/主研究根；A后续显式授权原owner为缺失缓存写入共享派生位置。

直接复用 FY `run_company/shared_phases/GroupState`、FN `original_phases/seed_official_frontier/bound_config` 和 FZ `identity`。语义循环仍在原 TaskService；同股首读、保存 review plan、review_batch、一次必要模型合并修订/终核共享原 client/budget/deadline。显式 v3 grouped-decimal、source_business_roles.v1，保 v22/v16/subject 限用。保守知识截止继承原 helper `2026-11-25`，本次执行日期为 `2026-11-29`。

## 输入与冻结

最终 manifest 沿 FY `companies[]` 平铺 schema，每股含 `instrument_id/group/pdf_sha256/pdf/page_count/asset_id/fiscal_year/report_period/source/source_announcement_id/published_at/content_hash`；四类各5。A负责未见资格，包括私有真实运行历史；B只对最终20逐份核官方元数据、PDF及共享缓存，不遍历市场缓存，不读源正文调参。manifest SHA256=`ef9d7df09add131c1f8f7a087eaaee2ff5a661c2af079e14722b0b3473b2bf34`，未改动。20份缺失原缓存已沿shared native parser生成，参数与正式入口一致；601211整体`ocr_required`保留，实际选章可读性/未读范围不得冒称全文完整。

每股文件名 `a-reference-<canonical stock>.json`，沿 FY 格式：

```json
{
  "instrument_id": "000000.SZ",
  "status": "source_frozen_before_new_model_input",
  "pdf_sha256": "<PDF hash>",
  "report": {
    "content_hash": "<同一PDF hash>",
    "source": "<manifest同值>",
    "source_announcement_id": "<manifest同值>",
    "published_at": "<manifest同值>",
    "report_period": "2025-12-31"
  }
}
```

独立参考正文可加在该文件中，但只核元数据/hash，不作模型输入。未就绪公司跳过调度、可等待，未创建公司预算/尝试；纯空闲等源时间单列、不计业务秒。首次调度把参考hash放入排他 started marker，此后每次物理发送重核。A须保持已调度参考不可变。预算/失败/未启动最终均保固定20分母。

整组 `a-execution-freeze.json`：`task=6.GA`、`authorized=true`、非空 `approval_reference`、精确 `plan_sha256`、`method={path,sha256}`，`runtime_stop_file` 为本目录 `a-stop.json`。合同/标准及完整名单、代码先整组冻结；每股参考由 A 在该股发送前独立冻结。`a-stop.json` 出现即停新派发；`stop_sends=true` 同时停发送，普通在途保原限收尾。

## 验证与边界

旧102+7、FZ5和发布读取9项按当前精确源hash复用。新增3检查通过（7.19秒，1已有依赖warning）：未就绪首股不阻后续、连续同根完整链失败停新派但不取消在途、真实 operator 调度路径固定20只派一次并拒第二组。公司业务在该调度检查中替换为受控函数；原非空TaskService业务链证明复用既有回执，不把模拟算真实语义/吞吐。首次命令禁用pytest cache插件导致现有cache_dir配置报错、0测试；已恢复项目默认插件后通过，不隐藏失败。

模型依赖构造、DNS/TLS被替换为抛错时，实际配置读取/身份/保护核查通过：Flash600物理/Grok1200物理/2450逻辑、Grok high、抽取12000/复核16384，原客户端尚未构造，业务网络/模型0。OpenSpec CLI曾自动尝试遥测DNS，被受限沙箱以EAI_AGAIN阻断；后续不再运行该CLI。故本轮不能笼统声称“从无任何网络尝试”，业务发送仍为0。

准备失败轨迹保留说明：压缩前一次离线prepare因“必须已有cache”的过严断言停在首股，无计划/调用；获A明确允许shared parser后，首次适配因官方asset对象未带archive_path而在解析前退出，按已核PDF路径最小补参后20份完成。均未消耗模型尝试，未改A文件或原正式成绩。

质量唯一首发对象是A介入前首次完整自动稿；首读仅诊断。18/20、95%/99%、分层/资源/已知错误零外放及缺项沿A合同，不追加补救发送/21家/确认组/100。普通局部错和补充缺项不停止其他公司；同typed核心执行根因连续两家公司完整链失败时停未启动，认证/污染/版本破坏停发送。

## 命令与后续

离线 prepare（B在最终manifest就绪后执行）：

```bash
bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-complete-auto-prospective20-20261129/b-complete-auto-operator.py prepare --temp-root /home/python/Quote/data/QuoteBak/company-profile-6ga-b-zXBzPXe5
```

A冻结后的唯一正式命令（主A获准联网环境；同进程DNS/TLS预检后才创建一次性整组标记）：

```bash
bash /home/python/Quote/scripts/quote_dev_env.sh /home/python/miniconda3/envs/Quote/bin/python /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-complete-auto-prospective20-20261129/b-complete-auto-operator.py run --freeze /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-complete-auto-prospective20-20261129/a-execution-freeze.json
```

新工作纸 `raw20/execution/plans` 是唯一运行写根。排他flock加持久组marker，公司另有排他marker。20股每股≤1M账本/10物理/CNY10已知价格部分，因此整组≤20M/200/CNY200已知价格部分；无价unknown，不宣称人民币总费用。每股6000业务秒/3恢复每逻辑1，组30600业务秒，并发≤4。

B组后持续收集真实回执/资源/实际选章与作者、原query/export/fresh、缺项及必要owner rows到本目录B文件；原首发封存，不重写或热修。待A独审及必要证据持久后清本人DB、重复导出和测试产物。

清理：已核FY五个结束根及FZ本人结束根均不存在，开发前释放0字节。A本轮根/20既有dirty/459研究文件/FY393/FZ79受保护；不清理未知归属历史内容。本人唯一临时根为上述6ga-b目录，保留作本次运行隔离DB，结束后清理。基线只存路径/hash，未复制主DB或旧答案。

交接前已删除本人 `offline-tests` 可重建fixture目录，表观21852字节；3项测试结果、脚本hash及当前源hash已持久到 `b-readiness.json`。不删除PDF/shared解析缓存或运行根。正式run尚未由B启动，A自行创建冻结文件；metadata guard使用离线模拟授权已通过，不等于实际发送许可。
