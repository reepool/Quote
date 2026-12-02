# 6.GN：只读窗口查询及 Postman 使用交付

开发与直接验证完成，**主服务加载仍待操作者重启**。新增 `GET /api/v1/research/company/annual-profile-tasks` 复用原鉴权和原有限账本，区分当前代码支持的 v6/v7/v8 与实际安装策略，显示允许动作/股票、额度、排队/运行数量及 ready/exhausted/closing/inactive。GET 不构造执行服务、恢复任务或调用模型；已有 task_id 的 status/result 形状和历史窗口归属保持。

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

按原服务加载授权，A 仅尝试一次 `sudo -n systemctl restart quote-system`，返回 `sudo: a password is required`，未发生重启。这是服务器操作权限问题，非审批自动拒绝或模型故障。未改 dotenv、策略、共享配置或安装标记；待操作者完成重启，再检查新 GET 及既有读取/账本保护。当前不把部署核验勾为完成。

## 边界及清理

本轮新公司处理、付费、模型调用和任务提交均为 0，不导入 GM 三稿覆盖原研究库，不激活后继窗口、不改失败分数或开启新 20/100/生产。现有研究内容及缺项继续可用；正式质量仍未通过，本卡不声称理解质量提升。

B 测试根已清 90 文件、577558 逻辑字节，保留 0；A 本人基线和隔离补丁六文件清理1280601字节，另清本轮OpenSpec apply临时结果303382字节。只留 `data/QuoteBak/company-profile-6gn-a-I3aVjkUX/check_live.py`（6849字节）用于操作者重启后读取同接口和比对前置结果，完成部署核验即删；无开发库或凭据。当前555文件、dotenv、原策略/账本及两份脏依赖逐hash未变，见[本轮保护核验](offline-protection.json)。正式源/并行及既有dirty不动；本人增量隔离后按授权正常commit/push，部署等待不授权重跑模型。
