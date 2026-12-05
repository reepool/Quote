# 6.GV P1 B4：v10 review seed fallback 离线修复

状态：离线修复与真实保存输入验证完成，交 A 独审；不是新模型调用、语义通过或原三家公司补救成功。原 13 frozen app、原成绩/费用/次数及 STOP 不变。仅供 A 明确将尚未启动的五家公司改绑修复快照；B4 没有启动、重启或续用任何入口/预算。

本轮使用 business-first-goal 和 openspec-apply-change 控制到卡内 P1/直接验证；用户本次限制优先，不改 OpenSpec、不提交/推送。工作区开始于 master，存在 B1/B2 等大量既有/并行改动；这些均保留。本轮唯一生产改动是 `workpaper_review.py::seed_material`，唯一新测试文件是 `tests/unit/test_research/test_company_profile_6gv_fallback_review.py`。

## 原失败与最小修改

原日志：`/home/python/Quote/data/QuoteBak/company-profile-6gv-runtime-20261205/logs/operator-live.log`，东吴 22:49:54/source-0009、深高速 22:54/source-0045、招商蛇口 22:58:10/source-0010。使用原失败 review checkpoint 的完整 seed、对应 first_read JSON/checkpoint/packet，和原 runtime source/assets/cache-index 声明的正式 PDF/native Artifact，调用原 frozen `seed_material` 全部复现相同异常。`reproduction.json` 保存错误、来源路径/hash、seed hash 和选中物理页。

native Artifact 由既有 `BusinessProfilePdfArtifactStore.read_artifact` 读取并核 content/version/parameter/artifact 内部 hash；压缩文件 hash 与原 index 一致。其逐页文本与原失败 checkpoint 全量 native 文本一致；first_read packet 的 evidence、reading_scope 与 review seed 完全一致。仅所选物理页进入既有 layout owner 本地验证，没有重抽/重解析全报告、下载或 OCR，没有用 quote 拼假源页。

修复严格限于：v10 guide + 两个已注册 fallback base + 唯一精确 `.table-column-uncertainty.v10` suffix，取局部 base 值复用既有 fallback/native/section_bounds；将 v10 加入既有 definitions 索引集合。没有通用 strip、未知版本放行或存储身份改写。nested-numbering 使用原 preprocessing，exclude_footer_labels 沿原默认 True，与本组原生成参数相同；未发现需要另修的参数差异。

不跳过 `validate_pages`，不放松 quote/span/hash/索引/候选自身终核，不改 record/schema/source/evidence/processing 生产身份。`result.json` 分列原冻结快照与修复源码 hash。

## 验证与限制

三例原页匹配：东吴 53/53 span、深高速 61/61、招商蛇口 51/51，合计 165/165；seed hash、原引文和索引保持。逐项匹配与页号/偏移/quote hash 见 `result.json`。

原三例均没有真实初核响应。离线验证只替换缺失的外部响应，显式使用 `controlled-offline-B4 / no-model`：磁盘 checkpoint 经原 runtime hydrate、实际 seed_material、原 review/repair/own-final owner、原 writer，产生非空受控修订，分别保留 81/48/28 条非空事实，且无关原事实保持。传输的 source_text 与 first_read packet 逐字一致。受控结果不计模型调用、语义质量、首次成绩或预算补救。

自身终核反例用东吴真实输入：拒绝为 repair_rejected，缺项/未知 evidence 为 verification_failed，均不能采用候选；拒绝候选可以保留审核历史，不能进入正文。等长 source quote 篡改和 start/end 同步偏移先通过结构模型，再由真实 validate_pages 拒绝 source-0009；section ID 与 native 文本篡改同样拒绝。真实旧 v9 对照使用已保存锦华 GU fixture、正式 PDF、既有 native Artifact，原/新 seed owner 完整返回值一致，旧 seed hash 保持（36 个所选物理页）。

执行环境：先 `source scripts/quote_dev_env.sh`，四个 TMP 变量均为 `/home/python/Quote/data/QuoteBak`；`PYTHONDONTWRITEBYTECODE=1`、Python `-B`，联网 socket 接口强制拒绝，未构造业务数据库或真实 provider。初次复现的模块启动日志继承统一 QuoteBak/logs；其余日志及本轮中间物位于本任务根，不清理共享日志。

精确命令入口：

```bash
source scripts/quote_dev_env.sh
export PYTHONDONTWRITEBYTECODE=1
export QUOTE_DEV_LOG_DIR=/home/python/Quote/data/QuoteBak/company-profile-6gv-fallback-fix-20261205/logs
/home/python/miniconda3/envs/Quote/bin/python -B data/QuoteBak/company-profile-6gv-fallback-fix-20261205/verify.py
/home/python/miniconda3/envs/Quote/bin/python -B data/QuoteBak/company-profile-6gv-fallback-fix-20261205/verify.py --fixed
/home/python/miniconda3/envs/Quote/bin/python -B data/QuoteBak/company-profile-6gv-fallback-fix-20261205/verify.py --literal
/home/python/miniconda3/envs/Quote/bin/python -B -m pytest -q tests/unit/test_research/test_company_profile_6gv_fallback_review.py -o cache_dir=/home/python/Quote/data/QuoteBak/company-profile-6gv-fallback-fix-20261205/pytest-cache --basetemp=/home/python/Quote/data/QuoteBak/company-profile-6gv-fallback-fix-20261205/pytest-reproduce
/home/python/miniconda3/envs/Quote/bin/python -B -m ruff check --select F research/company_profile/workpaper_review.py tests/unit/test_research/test_company_profile_6gv_fallback_review.py
```

上述脚本仅向本任务根写入证据/隔离 writer 输出，重跑会更新本轮文件；原 runtime/输入只读。`--fixed` 依赖先前 `reproduction.json`，原 seed hash 和源文件 hash 必须一致。

最终有效测试 23/23 通过：新测试 21 项＋两项旧 hash/display seed 回归（final-tests.log/xml，8.39 秒）。此前另抽的 `test_local_layout_recovery_survives_runtime_writer_and_review_seed` 在进入 seed 前预期 v2、实际 structured-notes.v3，原 frozen seed 函数同样失败，属 C 类既有期望不匹配（targeted.log、baseline-legacy-test.log，原轮 23 passed/1 failed）。没有修改测试预期。静态 F 与 diff 空白检查通过；已有及新增测试的 import/dict 风格提示不阻塞，不展开格式治理。

开发中间失败保留事实：首次 pytest 禁用 cacheprovider 与仓库 strict cache_dir 配置冲突；首版合成 generation fixture 缺 section/page attribution，15 failed/4 passed，补齐 fixture 后 21 passed；第一次受控验证把 packet 外层默认 metadata 误当完整原 packet 相等，以及误要求被拒候选从审核历史删除，均修正验证契约、未改生产行为；一次旧测试节点名误写，收集失败后改正。原业务失败始终不改判。

## Review、清理与交接

Review 范围仅本轮函数 diff/新测试：A 类阻塞为 v10 fallback/definitions 遗漏，本轮修复；C 类旧测试期望不匹配原样保留；B 类风格建议不扩范围。AST 比对确认生产模块除 seed_material 外与原 13 冻结模块一致；独立 diff 见 b4-only.patch。原 frozen app 404/404 文件 hash 在结束时再次核对一致。

源码身份分列于 source-snapshot.json：原 13 模块 SHA256 `7249be228b53650c7f40654b579d5aa7e0bdff3f8a7bd17e4139a576f6738ace`；B4 工作区模块 `5107e55aa129de7abe8e7b924dc1b566654df35025b0fcc723ff69b54b1d5261`；B4 新测试 `b079148c26f1bcbe9244ef569bcfa471aaa7a491eb3e2a3c2382b6e903ed9909`。这是本轮限定源码身份，不是已派发的新 app 或新业务窗口。

开发前本任务根不存在，未清任何旧/未知并行产物。结束清本人可重建合成 PDF、pytest cache/测试目录、重复 checkpoint/进度及拒绝候选的重复完整正文，共 15,742,975 文件字节（约 15.01 MiB，不声称 NFS 实际释放块数）；清理对象与大小见 result.json。保留三例原 writer 的一套受控结果、拒绝结果摘要/hash、必要来源引用/hash、原失败回执及验证脚本/日志供 A 审核。原缓存及新 13 归档原件不移动。A 审核并将必要证据持久化后，可清本任务根；B4 未获修改 OpenSpec 权限，故未擅自迁移证据。清理最初拒绝了 pytest 的内部 current 符号链接；核实仅指向本根后才使用不跟随链接的 rmtree，没有越界删除。

提交/推送：均未执行（用户明确禁止）。没有更新配置、主库、服务、旧控制器或 runtime runner；没有原八家重启或后五家派发。是否改绑及真实后继交付由 A 按原 HTTP 窗口、余名额、card clock 独立裁决。
