B5 离线就绪完成，等待 A 最终 grant 后统一启动；本会话 0模型、0网络、0POST、0真实 run。

完成内容：
- 最终权威为本根 `verify.json`，SHA256 `1ce4d5d0deb8d45ce8161839d2a822320d1b20f4d9b3ac4474d840118a6a6329`；未用旧版回执冒充新源验证。
- A提供的新app共404文件，与原app恰仅 `research/company_profile/workpaper_review.py` 不同，SHA256 `5107e55aa129de7abe8e7b924dc1b566654df35025b0fcc723ff69b54b1d5261`。其余source/config逐文件同hash，旧app保持封存；B5未构造或替换app。
- 原HTTP GET为accepted=8/max=13/remaining=5，queued/running均0。原8冷读保持5 completed/3 failed，远大completed，未POST旧8，未启动worker。原policy hash为 `cdfff2463702380ca99f8da785519c6b75e4df9ece02ab68b138d71423fd7a7b`。
- 剩余5家按原顺序各一次：000157.SZ、300308.SZ、600004.SH、600926.SH、002091.SZ。原13计划全部参数及相同JSON序列化字节相等，剩余5的request_id、task_id及计划hash见result.json/verify.json；只对剩5调用原owner SELECT-only preview，eligible=5。
- 原output_root/checkpoint_root/DB、policy/pins、原8账本及失败、started和预算原件保持；前后200个原状态文件hash相等。沿原clock=1796476409.0321379，派发86400秒、全卡104400秒，未追加或重装窗口。
- 薄operator只编排HTTP提交/轮询/停止，仍由原业务owner处理。旧ROOT/STOP保持原hash；新派发只看本根STOP。operator SHA256 `ec0393ce1e80a749b7aca7f47c38c2fe68f58e55fabba0123a3f5a7c1e91b022`。

验证方式：
- 使用既有Quote Python解释器、四TMP=QuoteBak、-B、PulsePolicy；最终冷GET、新app和5计划/preview已通过，不重复全套测试。
- 三个实际失败的原task/result递归关联work_ids，再对原private DB以mode=ro且当前instrument_id/status=terminal_failure精确查询，均得到已有ValueError前缀，对应source-0009/0045/0010，统一signature=source_span_to_page_mismatch。原外层签名均null，未查全局log推断股票。
- 原三例、跨股work_id不归因、未关联失败不归因、未知不猜、显式认证/源越权立即stop及写入/网络边界的窄检查通过，详checks.json。原晚停事实及三失败成绩不修改。
- 有限Review未发现本准备范围的已知阻塞。未运行真实POST、DNS/TLS或模型语义评估；发送前仅A获准进程执行原preflight。

准确调用（prepare已完成且文件为只建不覆盖，不要重复prepare）：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gv-unused-controller-20261205/adapter.py prepare
```

最终verify已完成。以下为同版准确调用，已有verify.json不覆盖；需要独立复验时才用不同--receipt，权威仍是本次verify.json：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gv-unused-controller-20261205/adapter.py verify --frozen-app /home/python/Quote/data/QuoteBak/company-profile-6gv-unused-controller-20261205/app --review-sha256 5107e55aa129de7abe8e7b924dc1b566654df35025b0fcc723ff69b54b1d5261
```

窄检查已完成：

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gv-unused-controller-20261205/checks.py
```

A grant与启动：
- `grant-request.json` 即 `grant_metadata` 的exact请求形状，当前authorized=false，不是运行授权。A生成本根A-run-grant.json，只把authorized改为true、environment_id填为实际获准执行环境ID；其余键和值保持。运行校验拒绝额外键，并绑定operator/prepare/verify/source/policy/STOP/clock与原8/剩5。
- A使用functions.exec_command的require_escalated获准环境启动；下面environment_id须替换为grant中的同一实际值。本会话未生成授权稿、未运行此命令。

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
/home/python/miniconda3/envs/Quote/bin/python -B /home/python/Quote/data/QuoteBak/company-profile-6gv-unused-controller-20261205/adapter.py run --frozen-app /home/python/Quote/data/QuoteBak/company-profile-6gv-unused-controller-20261205/app --review-sha256 5107e55aa129de7abe8e7b924dc1b566654df35025b0fcc723ff69b54b1d5261 --grant /home/python/Quote/data/QuoteBak/company-profile-6gv-unused-controller-20261205/A-run-grant.json --network-environment '<A批准的实际environment_id，与grant一致>'
```

注意事项与清理：
- 首次系统python3缺pandas，0调用失败；改用既有Quote解释器解决，未安装依赖。开发前本B5根不存在，无本人旧产物可清；未知/并行及原运行根保留。
- 已清本人3个无依赖import/GET日志，共5144逻辑字节；保留verify/checks权威回执。A提供app及脚本保留供本次启动/审核，A完成持久化交接后统一清理；没有复制DB或旧模型正文。
- 精确文件列表见files.json，其中app/由A提供；本B5只写当前根。Git仅只读记录，原master既有dirty路径状态保持，未触碰其内容；无commit/push、无生产源码/旧app/共享配置/原状态/STOP/OpenSpec变更。
- 原3失败、旧8及新源余5分列；本次离线就绪不代表新语义质量或原13同版通过。原有限预算和止损继续有效。
