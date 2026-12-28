# 6.GV A2证券审源交接

仅核600109.SH、601555.SH，独立于B开发及被测LLM。国金按真正completed的完整当前稿核；东吴仅按terminal failed后保留首读／not_reviewed核。主A确认同源span-match前置失败与STOP后，本A2未操作STOP、运行或原件。

| 公司 | 当前记录全查 | 去重唯一 | 有源支持 | 明确错误 | 未确证 | 完整自动层 |
|---|---:|---:|---:|---:|---:|---|
| 国金 | 48/48 | 43 | 43 | 0 | 0 | 已完成；三问实质成立，业务权重遗漏及机构服务细收费限制保留 |
| 东吴 | 81/81 | 74 | 73 | 0 | 1 | failed／not_reviewed；本独审不晋升自动链 |

每股短结果见 [国金](600109.SH/result.md)、[东吴](601555.SH/result.md)，完整逐对象证据见 audits 两份JSON。核心与高风险全部核；补充实际28/54全部核，不因字段多拆条凑20。去重只是同主体/期间/视角完全重复概述；分部/单体/合并同额项目仍分别保留。行业背景单列，未当公司业绩。

主A需关注：国金缺物理44页五业务收入权重，现稿只保主要科目构成；东吴MC-N3正文有据但2025期间不确定。未发现无法局部隔离的底线污染，未自行写STOP/保护规则或改数据。两股结果不改GU分数、不宣称当前13或跨版本20未见通过。

只读验证：已逐条核129个当前ID、同reading_work_id的evidence绑定和原record SHA256；正式PDF SHA256均等于document_version。237个存续指标的raw数字均可在本条所绑quote定位，之后按语义/单位/期间/主体/限定独立核查；字面定位本身不作为正确性评分。国金18个修订/新增对象另确认自身真实repair-verify已accepted；东吴没有review新响应。

复现：先source scripts/quote_dev_env.sh，再以Quote Python -B执行已交只读inspect.py stock CODE --root /home/python/Quote/data/QuoteBak/company-profile-6gv-runtime-20261205/output --format json。原PDF用已有pypdf纯读必要页；未安装依赖、未联网、未调用模型、未访问DB、未新建业务任务或测试基础设施。

清理：本审核根起始不存在，无本人前序产物或未知归属清理。两份可重建pack在确认审计JSON有完整对象/来源与复现hash后删除，释放1,046,209字节逻辑文件大小；不清helper、主A或其他根。仅保audits与results这套交接证据，待主A合并接收并确认不再引用后可清。原record/PDF/app/配置/OpenSpec/Git均未写，未提交推送；既有工作区内容未触碰。
