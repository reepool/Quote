# 6.HC B1 固定20资格与公开源交接

本卡 B1 完成，等待 A 整组最终裁决。真实20发送0、LLM0、业务联网0、OCR0、数据库写入/初始化0；不提交或推送。唯一机器名单是 [cohort.json](cohort.json)，资格见 [qualification.json](qualification.json)，缓存见 [cache-index.json](cache-index.json)，精确来源/hash、保护与验证回执见 [summary.json](summary.json)。A 的 references/任务文档及 B2 engineering 未写入。

固定原 GZ `execution/final-status.json#/undispatched` 精确17家、顺序不变，追加预冻前三制造后备：保隆科技603197、思源电气002028、精创电气920035。三家已核本地登记历史无实际语义使用/attempt/未明抽取；原17资格与源版本复核成立。未见结论只覆盖已核本地历史，不承诺未登记的外部实验。920046保持第四后备，未扩查或添加公司。原17独立参考只核原文件hash复用，不复制/读取答案；新增3由A本人独立读源，未送模型。

制造/服务/金融/综合6/6/4/4，沪8深9北3，申万一级13行业。金融2银行/2证券/0保险；五家当前保险公司均有实际画像历史，天茂已退市且缺有效本地2025年报。最终整组授权仍须明确前瞻银行/证券限定，不能声明原含保险S2范围通过。

`cohort.json` 字节 SHA256 保持 `df57fd259b5d003a3264de70bd779192ed4b72e9d19ce4eaf6ae6c929f9a9461`，未因缓存元数据改写，A现有20/60参考冻结绑定继续有效。

新增正式本地2025年报：

| 公司 | PDF SHA256（完整） | 本地路径 |
| --- | --- | --- |
| 保隆科技603197.SH | `81292f2b6e20d876f6416a4b3f4070d7895b76b1fd460cf1bd8ba7120bf8dbb6` | `/home/python/Quote/data/filings/announcements/blobs/81/81292f2b6e20d876f6416a4b3f4070d7895b76b1fd460cf1bd8ba7120bf8dbb6.pdf` |
| 思源电气002028.SZ | `ba7058e704759a6e59b21f5d4340dd8082eeec24839354bfece02c2ed4558ecd` | `/home/python/Quote/data/filings/announcements/blobs/ba/ba7058e704759a6e59b21f5d4340dd8082eeec24839354bfece02c2ed4558ecd.pdf` |
| 精创电气920035.BJ | `bfc6f83109c13d86fa10948f5aa66c1a3268d39773bfa2ad1b18567eaf3da9b7` | `/home/python/Quote/data/filings/announcements/blobs/bf/bfc6f83109c13d86fa10948f5aa66c1a3268d39773bfa2ad1b18567eaf3da9b7.pdf` |

20正式源的实际字节hash、有效版本及可得日均已核；公布日与本地首次可得日分列，不将下载时间伪作公布日。17份有效native复用，新3确缺缓存，各仅用原 `BusinessProfilePdfArtifactExtractor` 的 `pdfium_native`/`ocr_mode=none` 生成一次。全20经原store真实只读加载，验证schema、源identity、owner/参数hash、artifact hash和页清单：19 parsed；东方盛虹000301.SZ保留原封面物理页1 `glyph_decoding/ocr_required`，其余193页有native文本；不补OCR。思源73–81页等原low_text信息完整列于cache-index，不将native有效等同表格/语义全正确。

验证环境均先 `source scripts/quote_dev_env.sh`。实际完成：原store20份只读复验、20PDF/20cache/17旧参考hash、精确17+3顺序/配额/行业/资格；直接 `ruff check`、`ruff format --check` 及关闭telemetry的 `openspec validate restore-company-profile-llm-led-generalization --strict` 均通过。有限Review无阻塞；只修本人helper两项静态风格问题，不改共享实现。首轮stdout过长截断后改为有界元数据投影；复取缓存回执仅验证已有3份，未再次解析。

HB前序四个本人root已核不存在。本轮无数据库/PDF副本、测试库、备份或残留.part；无可删除的重复本人制品，释放0字节。仅保留 `/home/python/Quote/data/QuoteBak/company-profile-6hc-b1-native-d27n7xm_` 内三份必要压缩native，共470541字节。B2应按cache-index的实际artifact_path封存新3；A/B2核对私有seal内相同hash并机械重绑缓存引用后，或本卡取消时，清除此精确B1根。旧17缓存/正式PDF、未知并行root不动，canonical store无写入。共享13/GZ/HB/四固定文档11个基线hash均保持，既有dirty未处理。
