# 6.GZ B1 资格与来源交接

本次交付为固定20资格/来源及获A同卡扩权的native准备，不是正式质量通过或可发送授权。A已接受名单；固定后B1不自行替换。权威清单见 [cohort.md](cohort.md) / [cohort.json](cohort.json)。20份正式2025年报PDF逐份核过SHA256，制造6/服务6/金融4/mixed4，沪8/深10/北2、申万一级14类。

最新：18份新canonical缓存＋2份原缓存只读复用均通过原owner严格校验，见 [cache-index.json](cache-index.json)。其中19份`parsed`，东方盛虹000301为`ocr_required`：仅物理第1页glyph解码/需OCR，193/194页可提取；没有运行OCR或抹除诊断。18次`.part`全部位于本人QuoteBak stage，临时根已清，18份正式派生缓存保留。原A冻结的cohort及其hash不改；里面“缺18”明确是B1初始快照，由本cache-index补充当前来源状态，不能继续当当前缺失。B2请现在重跑其`verify_inputs.py`核真实目录/输入限制，再更新自己的计划就绪；B1不写engineering或代宣称selected-layout/模型输入全就绪。

B1收尾只读观察：B2的 [input-readiness.json](../engineering/input-readiness.json) 已更新为`real_pdf_native_schema_directory_verified=20`、`not_yet_verified=0`；该回执由B2维护，B1未执行/写入它。不由此推断后续所选layout、模型语义质量或具体发送授权已通过。

## 资格与范围

[qualification.json](qualification.json)复用6.GE的206公司画像历史使用/尝试索引，刷新`openspec`、`data/research`、`data/checkpoints`的精确公司身份路径，并用SQLite URI `mode=ro`、`PRAGMA query_only=ON`核主库work_items尝试、semantic_runs及semantic_artifacts的身份/状态列。`rg`仅回传身份和路径；未反序列化运行稿、读取响应/原参考正文或用模型表现选样。只对固定候选及预先候补做来源检查，没有全市场PDF扫描。

600138有旧6.GF/GE真实运行，排除；002649有旧extract制品但未证明零模型，保持资格未决，不把未知当未见。服务按原候补顺序补入600368、002707。601229仅旧候补，002797继承旧6.GE明确资格且当前无extract/运行见证，000686仅旧来源候补/宽排除提及；920020只在旧shadow选择回执的排除列表出现，未列入实际选择。详见[资格摘要](qualification-summary.json)。

000027/000090的保留是**A本轮引用既有GU未派发可保持未见先例作出的裁决**，并非用户本轮对这两股作了新的明确澄清。6.EA `group-execution.json`的15个实际执行身份不含二者、旧API详情均404；本轮主库身份查询与运行路径刷新也没有使用见证。旧源准备/参考本身不冒称实际发送。原始历史成绩不改。

`source_group=multiple_businesses`保留来源分层，主合同输出使用`group=mixed`，四类互斥。制造六家已获A原源确认：泰凯英的设计/销售与委外代工不写成自厂制造，开发科技保留设备及软件服务边界。B1未读A新增参考正文。

金融实际2银行/2证券/0保险。当前本地申万保险分类5家——中国人寿601628、新华601336、中国人保601319、中国平安601318、中国太保601601——全部有画像实际历史见证；天茂000627已退市且无有效2025源。每家原见证路径、原/当前hash、正式2025资产见[资格摘要](qualification-summary.json)。保险不足不改标准；后续具体调用授权问题必须**前瞻明示银行/证券金融范围、保险0覆盖**，不能称原含保险S2通过。

## native补齐、原owner与副作用

B1初始快照仅000027/000090两份既有native，另18份缺失。A随后同卡授权增加正常正式派生缓存新文件，禁止覆盖旧缓存/复制PDF/写DB/改parser源码。现已由薄operator [prepare_native_cache.py](prepare_native_cache.py)一次补齐；只继承原store并重定向`artifact_path`至本人QuoteBak stage，原提取/写入/读回方法未改。

实际既有owner是 [ensure_archived_pdf_page_artifact](/home/python/Quote/research/business_profile_pdf_artifacts.py:1154)，抽取器为同文件 [BusinessProfilePdfArtifactExtractor](/home/python/Quote/research/business_profile_pdf_artifacts.py:297)，共享路由由 [build_router](/home/python/Quote/research/document_processing/pdf/profiles.py:149)创建。工程可按cohort的18个缺项一次处理，复用原PDF；不经TaskService、writer、研究业务库或模型入口。

原入口参数：`manifest={archive_path: company.source_pdf, content_hash: company.document_version, source_file_id: company.source.asset_id}`；显式`extractor=BusinessProfilePdfArtifactExtractor(engine_profile="pdfium_native")`、`target_page_numbers=()`、`ocr_mode="none"`、`recovery_policy="native_first"`、`cache_backend=None`、`retry_failed_artifact=False`。`pdfium_native`仅本地pypdfium2/pypdf，不含OCR；不要让环境变量隐式改为PaddleOCR profile。使用已有可导入工程脚本和main guard，原路由会创建隔离native子进程；不要从不支持spawn重入的临时stdin执行方式启动。

入口会核PDF字节hash，已有同参数缓存则读回；缺失则抽取并调用同文件 [BusinessProfilePdfArtifactStore.write](/home/python/Quote/research/business_profile_pdf_artifacts.py:875)，持久路径为`PDF所在分片目录/derived/business_profile_pdfium_recovery.v4/<source_hash>_<parameter_hash前16位>.json.gz`。不会复制原PDF或写研究DB。`cache_backend=None`不另启`data/derived/business_profile/page_cache`；不要为此新建缓存owner。

原store默认写入时会在derived目录创建短暂`.part`；本次通过唯一路径override使它只在本人QuoteBak stage创建，audit hook记录18次并拒绝任何stage外`.part`写入。原ensure的返回及stage压缩文件都经原`read_artifact`严格验证；之后以`xb`独占目标文件句柄＋`copyfileobj`复制正式canonical文件（等价copyfile但无覆盖竞态），旧目标存在时仅比SHA256，相同复用、不同失败保旧。正式路径再以原`read_artifact`核source/extractor/parameter/artifact hash及压缩文件hash。`retry_failed_artifact=False`，不rename旧失败缓存；原2cache只读且hash不变。

每份只持久必要元数据：源hash/asset、owner/parameter、canonical路径、压缩文件SHA256、artifact hash、status、page_count、原解析诊断及发布方式。20份均经typed读回校验；新增18份不改变未见身份。19 parsed/1 ocr_required分列，不把缓存生成当全文可靠/所选章节完整或模型质量。缓存正文只为原parser/typed校验在进程内处理，未作业务理解、模型预演或复制至本source目录。

## 验证、保护与清理

初始元数据脚本只输出apply_patch，经工具持久化JSON；默认拒绝覆盖同名冻结文件。初始生成命令（不是只读验证，不应对冻结文件重建）：`source scripts/quote_dev_env.sh && python3 <source/prepare_sources.py> [qualify|cohort]`。初始只读快照见[verification.json](verification.json)，不是native完成回执。获扩权后的真实命令：`source scripts/quote_dev_env.sh && /home/python/miniconda3/envs/Quote/bin/python -B openspec/changes/restore-company-profile-llm-led-generalization/workpaper-v19-prospective20-20261207/source/prepare_native_cache.py`，程序正常持久化cache-index且拒绝覆盖已有index；当前回执见[native-verification.json](native-verification.json)。不要为重复回执重做解析。

0模型、0联网、0公司画像业务执行、0主研究写入；仅本地parser18份获准执行，无commit/push。主119/601、共享13及开始时所有既有暂存/未暂存/未跟踪/删除项均未写入。本人native stage及三项复制验证临时根均已清；仅18份重复stage压缩缓存清除即3,332,882字节（不含微小目录/测试文件），正式同字节缓存保留。不删除任何旧cache或并行根，不复制PDF/数据库。GY根按A说明已清，不重复删除。保留本目录为一套必要元数据证据；早期candidate20仅用于冻结前替换追踪。

有限自检修正了实际阻塞：600138的历史使用、002649的未知资格、保留依据归因及候补中不具备来源者未作为有效后备。未增加生产代码/通用框架，未评估模型质量、95%/99%或研究发布一致性。business-first-goal用于守住来源准备交付；OpenSpec apply仅采用当前change上下文，按明确scope不改共享tasks/卡片。
