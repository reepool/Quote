# 6.HH B2：HG20精确追加准备

状态：可交A审核并在本轮执行。B2未写主目录、未联网、未调用模型，未commit/push；既有dirty及B1文件未触碰。本目录是HH唯一result.md的工程附件，不另立业务状态或质量台账。

## 验证结果与输入

- 唯一源为HG/delivery，20股、48完整读次、854当前内容。48个workID均不在主目录，20股也均没有主目录历史，无同名异文或同股覆盖问题。
- 原writer隔离追加48条后，原reader的20股详情投影及公开批量读取均完整等于HG安全annual导出。全部UseReview、父读次/内容hash、原模型审核状态、缺项及建议补读信息保持；未重造安全稿或采用HE旧江苏seed。
- 原119股全部详细投影hash相等；原601文件字节相等。601由568个namespace直接文件、28个根目录旁文件、5个嵌套checkpoint构成；预演逐文件只读链接，未复制原246MB研究根。
- 合并目录139股/649文件。第二次沿同一原writer追加：0新增、48条相同字节跳过；不同字节、目标链接或已有writer临时路径拒绝。
- 10项直接原writer/本地边界检查通过，见negative-checks.json；最终代码Ruff E9/F通过。实际LAN/API核验由A执行，B2未做；本地投影一致不能证明运行进程已加载。
- 最终整合预演225.715秒。preview.json保留601保护hash、119投影hash、95个HG源文件hash、逐股读取/缺项投影hash、48条stock/workID/source/target/hash/字节及精确missing清单，不重复保存整套API正文。权威正文仍在HG/delivery/export/annual_profiles.json。

主基线aggregate（repo相对路径→文件SHA，json.dumps(sort_keys=True)）：
`1b91b8f5406a6a2544f26767c3ff5bc7967e42e1b1a2947284652df9404508f9`

最终operator SHA：
`cbed3c6fc79d193a28c1e0b6a71f2a80c838a03b679d95c51e1b4d58d0274c3c`

A待审preview.json SHA：
`abca0f65b15a92aaf9265af4ae295e2d474ebf2ff5ea20f9796f280309cdbb0d`

## A执行命令

从仓库根启动，先设置统一开发环境；以下三动作均不联网、不触发任务。

```bash
source /home/python/Quote/scripts/quote_dev_env.sh
HH_B2=/home/python/Quote/openspec/changes/restore-company-profile-llm-led-generalization/workpaper-semantic-boundary-api-delivery-20261208/engineering/b2
```

追加前只读计划（输出精确清单到stdout，不写证据或主根；读取原119投影有冷启动耗时）：

```bash
/home/python/miniconda3/envs/Quote/bin/python -B "$HH_B2/append_research.py" plan
```

A审核上述冻结preview和operator后，显式本地追加；唯一主写位置为原研究根company_profile_common_core.v1下的48个缺失workID，原ResearchWriter负责实际持久化。保留stdout为A的实际执行回执：

```bash
/home/python/miniconda3/envs/Quote/bin/python -B "$HH_B2/append_research.py" append --approved-manifest-sha256 abca0f65b15a92aaf9265af4ae295e2d474ebf2ff5ea20f9796f280309cdbb0d
```

命令开头核对冻结源和主基线；只容许原601及本清单已精确追加的部分。相同字节跳过，主目录新增未知文件、原字节变化、源投影变化或目标同名异文均停止。若中途失败，保留实际已追加记录；仅在A核原因后，以同一个manifest及同一条append命令继续，不新建workID或覆盖任何记录。整组成功后再次执行同一append命令也应0新增/48跳过。B2已在隔离目录证明该行为，未在主目录测试。

追加后只读核验：

```bash
/home/python/miniconda3/envs/Quote/bin/python -B "$HH_B2/append_research.py" verify
```

verify核原601/原119、20详情/批量、完整48血统及139目录，不写主根。已发布后不再运行要求原601基线的plan，也不覆盖本preview；幂等与部分接续使用原manifest。

A实际LAN核验沿现有GET详情、POST annual-profiles/query、GET annual-profiles目录。以preview.json内stocks及HG唯一annual导出为预期；需要完整原批量envelope时直接调用CompanyProfileReadService(HG/delivery).research_profiles(stocks)，不新增第二份全正文。实际API/进程版本差异由A判断，默认不改route或重启。主根是指定研究发布根，operations.DEFAULT_OUTPUT_ROOT的默认值仍为另一目录；B2未改运行配置，A应使用已核实际服务接线。

## 自检发现、清理与限制

首次预演失败发生在本卡overlay保护核验：沿旧GW方式仅链接namespace，漏了28个根旁文件和5个嵌套checkpoint，故报protected original file changed/missing。实际主601 aggregate仍为上述原值。已改逐文件链接全部601项，最终整合预演通过；不把本地预演遗漏计作模型失败。自审还修正append权限边界以允许原writer对既有namespace的exist_ok目录检查，并复用单次validated snapshot调用原详情owner，避免为20股反复深拷贝全649记录。程序未改业务语义。

两轮预演各仅落地新增48原记录19,183,438字节；源和原601均只读。两个overlay与两次直接检查fixture已自动清除，QuoteBak中无6hh-b2残留；仅两套增量记录已释放38,366,876字节，其他fixture很小未精确计量。没有整库副本/备份、重复API正文、新平台或其他业务源码改动。原PDF/native/HC/HE/HG档及并行任务制品未清理。

研究发布不改变HG355/359、31/33及旧失败，不提升自动准确率，不启动新20/100/生产/交易/DCF；江苏、天健及其他普通缺项继续随原投影交付。B2工程准备完成，主写、actual API及HH整卡裁决仍由A完成。B2活跃时间未精确计量；机器预演耗时已单列，不冒称开发耗时。
