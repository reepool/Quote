# 6.GL B：隔离运行准备交接

范围：只做离线准备，真实六家仍0/6；A独审后写a-execution-freeze.json并在获准联网环境启动。B不发送、不commit/push、不启动其他worker。固定卡、来源和18条件由A维护，人工参考只核hash，绝不进入模型输入。

## 隔离与真实归属

唯一B根：`/home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l`；代码/config/.env在其`snapshot`中。Python固定`/home/python/miniconda3/envs/Quote/bin/python`，启动用`-I`并切到快照目录，项目模块路径逐项检查在snapshot内。公共配置和代码后续变化不会刷新快照；共享已安装Python环境仍是本机Quote环境，不声称容器/独立site-packages隔离。

只复制运行Python包、25个JSON配置、最小测试依赖和三个旧stage operator，约13MB；没有复制PDF/cache、业务数据、整仓文档或历史结果。PDF/cache按原GJ manifest原路径/hash只读复用；六条官方资产元数据从原read owner取出后独立冻结，运行不再读取共享目录的配置或元数据数据库。

真实来源HEAD为79b46bef547c82db9f1fcfac8372f54bef317a4f。两处原有dirty依赖`core_evidence_selection.py`、`core_skeleton.py`按当前字节冻结并在b-snapshot.json列完整hash，未改、未暂存，不能把本轮运行说成纯HEAD版本。其余业务源码复制时前后hash一致。三个旧stage仅机械重定位ROOT；原FN `original_phases`和FY每公司预算/原GA分发循环保持。GL薄接点按已交v2配置provider.route_specs和身份、保存计划磁盘重读、真实TASK路径guard和GL/6元数据；没有复制语义/调度循环或清池。

`ga.ROOT`仅给旧run目录断言识别真实QuoteBak挂载owner，实际模块、业务owner、配置和源码文件仍来自snapshot。预算继续用原`LogicalRecoveryPolicy(3,1)`、一公司一个client/budget/绝对deadline；新卡预算不因两阶段、池换源或后继重置。

## 安全成员与参数

以下均high、thinking开启、stream、max_completion_tokens、auto结构输出。完整资源、route/config fingerprint及身份见b-ready.json/runtime；无凭据值。

| role / member | model | host | 配置逻辑/物理/排队秒 | 输出floor |
| --- | --- | --- | --- | --- |
| extraction / scorpio_deepseek | deepseek-v4-flash | scorpio.reepool.com | 1500/420/900 | 32768 |
| extraction / deepseek | deepseek-flash | api.deepseek.com | 1500/360/900 | 0 |
| extraction / zai | glm-5.3-flash | open.bigmodel.cn | 2700/900/1200 | 0 |
| review / scorpio_grok | grok-4.7 | scorpio.reepool.com | 1800/540/1200 | 0 |
| review / deepseek | deepseek-flash | api.deepseek.com | 1800/420/1200 | 0 |
| review / scorpio_deepseek | deepseek-v4-flash | scorpio.reepool.com | 1800/420/1200 | 32768 |

extraction实际逻辑取候选最小1500、review1800，再取计划2450上限及公司/组剩时的min；物理公平分窗与输出floor沿网关生效，不按ZAI2700扩大抽取期限。模型实际归属由原generation/quality_review.calls和原wire记录，Flash源核不称Grok。

## 验证与Review

三个直接检查已通过：原GK非空v2成功用例（保持函数正文，从AST载入选定定义以避开无关测试模块导入）；GL实际shared adapter非空原两阶段/同client-budget-deadline/保存计划/三读；原ga.run到preflight哨兵边界且无group marker。原v2先成功，随后本轮adapter测试误把历史失效投影行计入可见事实而断言失败；只改本轮断言为3个实际fact-bearing行，原测试和业务源码未改。最终以`b-check.py --reuse-original-v2`只复验adapter及group入口，复用同字节已成功原v2，不重复宽跑。依赖缺漏及测试namespace缺hashlib的早期失败不计通过。详细结果以b-ready.json内checks为准；GK60和单位142既有证明复用。

准备发现并修复的P2：隔离依赖缺少proxy_patch_bootstrap；冻结资产port要消费真实EnsureRequest属性；旧GA目录guard误认根；旧GA/FY marker标签与20分母。只动本轮b-*适配文件，未改产品owner、共享utils/config、初始dirty或既有结果。原99/555清单在b-ready.json中，check会实际逐文件hash核对；运行输出仅B根。

## A冻结与启动

本轮已执行快照构造和离线准备，不再重复prepare或refresh。下面check不产生真实入口。A将b-freeze-draft.json精确复制为a-execution-freeze.json，并填写`authorized=true`、非空`approval_reference`；其余字段保持：task、plan_sha256、integrity_sha256、limits、runtime_stop_file、source_freeze_sha256、method(path/hash)、full_group_source_references_frozen、六条references(path/hash)。它不是模型输入。A源参考新sources形状已转换为hash指针，内容不解析。

```bash
source /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l/snapshot/b-dev-env.sh
/home/python/miniconda3/envs/Quote/bin/python -I /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l/snapshot/b-operator.py check
```

A获准联网环境的唯一整组命令（内部在同一进程先DNS/TLS、再marker及六家分发，不需额外preflight窗口）：

```bash
source /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l/snapshot/b-dev-env.sh
/home/python/miniconda3/envs/Quote/bin/python -I /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l/snapshot/b-operator.py run --freeze /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/a-execution-freeze.json
```

group marker在`B根/b-execution/group-started.json`，每股`b-execution/<stock>/run/started.json`；marker不存在表示未消耗该入口。结果、首读/末段API、磁盘review-plan、wire和保守账本均由原stage写进同根；不把trace里的供应商usage与未知预留混计。A停派/停发送文件为freeze所列B根/a-stop.json，原stop_sends语义保持。

## 收尾与稳定证据

原writer落在B根/b-output；使用同一snapshot内CompanyProfileReadService的research_profile/query/export，并用新实例完整比较，显式检查非空及缺项。b-check已证明此三读路径。真实末端仍需对六家公司读回；主99/555禁止写入。本准备不提供主发布、enrich、服务重启命令。

真实结束后的离线三读/导出命令（失败/未启动公司不凭空变成功；输出实际公司及可见事实数）：

```bash
source /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l/snapshot/b-dev-env.sh
/home/python/miniconda3/envs/Quote/bin/python -I - <<'PY'
import json
from pathlib import Path
import sys
root = Path('/home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l')
sys.path.insert(0, str(root / 'snapshot'))
from research.company_profile.reads import CompanyProfileReadService
stocks = tuple(row['instrument_id'] for row in json.loads((root/'b-sources.json').read_text()))
reader = CompanyProfileReadService(root/'b-output')
queried = reader.query(instrument_ids=stocks)
exported = reader.export(stocks, export_directory=root/'b-final-export')
annual = next(Path(p) for p in exported['files'] if Path(p).name == 'annual_profiles.json')
profiles = json.loads(annual.read_text())['profiles']
fresh = CompanyProfileReadService(root/'b-output')
for profile in profiles:
    stock = profile['instrument_id']
    assert stock in stocks
    assert profile == reader.research_profile(stock) == fresh.research_profile(stock)
    assert any(p['instrument_id'] == stock for p in queried['profiles'])
    print(stock, sum(bool(f.get('fact')) for f in profile.get('facts', [])))
PY
```

A在真实结束后以原reader导出到B根/b-final-export；将b-output、b-execution、b-plans、b-plan.json、b-manifest.json、b-runtime.json及必要导出打包为持久目录内唯一b-run-evidence.tar.gz，验证tar目录、全部必要wire/首次失败/账本与文件hash。不得归档.env、整snapshot日志或每股research.db。b-snapshot.json的源码/配置hash用于核身份；如需移除临时快照前保证源码复现，另保一份只含所列源码及无秘密配置的必要补丁/包，并明确两处dirty归属，不能只留临时副本。

```bash
source /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l/snapshot/b-dev-env.sh
tar -czf /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/b-run-evidence.tar.gz -C /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l b-output b-execution b-plans b-plan.json b-manifest.json b-runtime.json b-final-export
tar -tzf /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/b-run-evidence.tar.gz
sha256sum /home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-dual-pool-real-effect-20261201/b-run-evidence.tar.gz
/home/python/miniconda3/envs/Quote/bin/python -I /home/python/Quote/data/QuoteBak/company-profile-6gl-b-sz_3hz4l/snapshot/b-operator.py check
```

开发前查无GJ/GK本人待清根，释放0字节；A/未知历史根未动。本轮每个TemporaryDirectory测试根退出即清；唯一运行快照和凭据为A启动暂留。A完成真实运行、必要证据归档/hash/三读且无活跃句柄后清本B根，注明实清字节。不得在运行中删除或refresh。B未commit/push，A并行卡/规范/a-*不纳入B改动。OpenSpec首次CLI发生失败遥测尝试，后续OPENSPEC_TELEMETRY=0/DO_NOT_TRACK=1；本轮0真实LLM、0主动网络探针，不把遥测称业务调用。
