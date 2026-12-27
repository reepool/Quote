# PDF 解析器实验室实测交接（600036 / GRID P4）

- 日期：2026-08-25
- 性质：只读实测交接，供 PDF 解析器开发团队评估
- 范围：原生抽字引擎对比 + 隔离环境中的 PaddleOCR CPU/GPU 耗时
- 不在范围：未改 Quote 生产环境；未把 GPU 包装进 `miniconda3/envs/Quote`

本文只报告本会话在 `192.168.188.66`（ComputeR）上的实测。它补充、但不替代 `docs/development/pdf_parser_evaluation_20260825.md` 的候选分层，也不替代已有 frozen-corpus / canary JSON。

## 1. 结论（给评估用，不是生产切换令）

1. **这份 600036 年报不是扫描件。** 350 页、31MB，多数页有文字层。`pypdf.extract_text()` 能读出页数和部分阿拉伯数字，但中文 ToUnicode/CMap 映射错误，被 `detect_text_quality()` 判为 `native_text_mapping_error`。
2. **同一页可以用 PDFium / PyMuPDF 原生抽出中文。** 在 17 个抽样页上，`pypdfium2` 与 PyMuPDF 的去空白文本几乎一致（mean similarity 0.9993），CJK 合计都是 19028，金标短语召回 0.857。`pypdf` 和 **pdf-inspector 原生路径都救不了这份坏 CMap**（15/17 页 `native_text_mapping_error`，CJK 合计只有 18）。
3. **本语料上的目标主引擎应是 pypdfium2，不是 pypdf。** 准确性：PyMuPDF ≈ pypdfium2 ≫ pypdf ≈ pdf-inspector 原生。速度接近，pdfium 已在 Quote、无 AGPL。PyMuPDF 文本等价但未进 Quote 且有 AGPL，不必为这份文件换它。inspector 能分类 `mixed` 但原生抽字失败，不能当第二引擎。`pypdf` 先抽、mapping_error 再换引擎，只是当前代码形态和上线闸门，不是这份结果下的合理默认。
4. **Paddle 2.6 GPU 不要装进 Quote conda。** Quote 的 Python 来自 conda-forge，其 `libz` 与 Paddle 2.6 / `charset_normalizer` 原生扩展冲突（`inflateReset2` SIGSEGV）。GPU OCR 应放在隔离进程（本机 venv 子进程即可，不必先做成 Docker 服务）。
5. **这块 GRID P4-8Q 跑 PP-OCRv4 可行。** 目标三节共 14 页，GPU 推理 15.2 秒；CPU 抽样倍率约 18×，全量估算约 4.6 分钟。

建议评估顺序：

```text
目标：pypdfium2 原生
  → 仍失败或确为扫描页：隔离进程 OCR（GPU 优先）
  pypdf 只适合过渡期对照 / 个别 pdfium 失败页，不应再当默认
  pdf-inspector 原生不能救这份坏 CMap；其 OCR/markdown 路径需另测
```

## 2. 机器与隔离环境

| 项 | 实测值 |
|---|---|
| 主机 | ComputeR，`192.168.188.66` |
| 卡 | PCI Tesla P4（`10de:1bb3`），客户机名 **GRID P4-8Q**，Virtualization=VGPU |
| 驱动 / 驱动 CUDA 上限 | 535.183.06 / 12.2 |
| 算力 | 6.1（Pascal，无 Tensor Core） |
| 显存 | 8192 MiB；实验时已用 0、空闲 7535 MiB |
| vWS 执照 | Licensed，到期 2026-11-14 20:58:47 GMT |
| Quote 环境（未改） | Python 3.11.15 conda，`paddle==3.3.1` **CPU**，`paddleocr==3.7.0`，`pypdf`，`pypdfium2` |
| 实验室环境 | `/home/python/ocr-gpu-lab/.venv-sys`，Debian Python 3.11.2，`paddlepaddle-gpu==2.6.2`（cu118）+ `paddleocr==2.7.3` + cuDNN 8.9.6 |

实验室激活：

```bash
source /home/python/ocr-gpu-lab/env.sh
```

样例与结果：

| 路径 | 内容 |
|---|---|
| `/home/python/ocr-gpu-lab/samples/600036_2025.pdf` | 招商银行 2025 年报（A 股），31,081,947 字节，350 页 |
| `/home/python/ocr-gpu-lab/results/600036_cpu_gpu_ocr.json` | 封面/41/53/195 页 CPU·GPU 对比 |
| `/home/python/ocr-gpu-lab/results/600036_chapter3_ocr_timing.json` | 3.1 / 3.6 / 3.10 节 OCR 计时 |
| `/home/python/ocr-gpu-lab/scripts/bench_real_annual.py` | 抽样对比脚本 |
| `/home/python/ocr-gpu-lab/scripts/bench_chapter3_sections.py` | 章节计时脚本 |
| `/home/python/ocr-gpu-lab/results/native_engines_score.json` | 四引擎准确性/速度汇总 |
| `/home/python/ocr-gpu-lab/scripts/compare_native_engines_quote.py` | pypdf / pypdfium2 / pdf-inspector |
| `/home/python/ocr-gpu-lab/scripts/compare_native_engines_pymupdf.py` | PyMuPDF |

PaddleOCR 2.7 默认 `switch_ir_optim(True)` 会在该卡上触发 `SelfAttentionFusePass` **SIGILL**。实验室已在本地 site-packages 关闭 IR 融合；移植时必须保留这一限制或换不走该 pass 的推理栈。

## 3. 四引擎同页对比（准确性 / 速度 / 兼容性）

同一次跑完：`pypdf` 6.12.2、`pypdfium2`（Quote）、`pdf-inspector` 1.17.0（Quote 生产 adapter 同款：`extract_text_with_positions_bytes` + 阅读顺序）、PyMuPDF 1.28.2（实验室）。

抽样 17 个物理页：1（封面）、19（3.1）、41（3.6）、51–62（3.10）、195（财务附注）、350（末页）。共识文本取 CJK 较多的 PyMuPDF（与 pypdfium2 几乎相同）。金标是章节标题和关键数字短语（封面「招商银行」因年报用繁体「招商銀行」会少计 1 条）。

### 3.1 总表

| 维度 | pypdf | pypdfium2 | pdf-inspector 原生 | PyMuPDF |
|---|---|---|---|---|
| 环境 | Quote 已装 | Quote 已装 | Quote 已装 | 实验室 only |
| 打开/探测 17 页任务 | 0.013s | 0.001s | 2.96s（`detect_pdf_bytes`） | 0.002s |
| 抽字合计 | 0.289s | 0.310s | 2.32s（一次批量 17 页） | **0.170s** |
| 报告页数 | 350 | 350 | 分类结果 `page_count=350`（Python 属性不是 `pages`） | 350 |
| usable / mapping_error / 低文本 | 1 / **15** / 1 | **16** / 0 / 1 | 1 / **15** / 1 | **16** / 0 / 1 |
| CJK 合计 | 18 | **19028** | 18 | **19028** |
| 金标短语召回 | 0.24 | **0.86** | 0.24 | **0.86** |
| 相对共识 mean similarity | 0.15 | 0.999 | 0.19 | 1.00 |
| 本语料分类 | 未测 | 正常文字层 | `pdf_type=mixed`，confidence 0.76 | 正常文字层 |
| 许可 / 部署 | MIT、生产默认 | 已用于渲染，无 AGPL | 已作 alternate | **AGPL / 商业授权** |

末页 350「因您而變」四个引擎都抽对（低文本页）。封面四个引擎都能抽出繁体「招商銀行股份有限公司股票代碼：600036」。

### 3.2 准确性（正文页）

第 19 / 41 / 51 页是坏 CMap 的代表：

| 页 | pypdf | pypdfium2 / PyMuPDF | pdf-inspector 原生 |
|---|---|---|---|
| 19 3.1 | `ඳ2025čAĎ18…3.1…GDP…140…5.0%`，CJK=0，金标 1/4 | `…3.1总体经营情况分析…GDP首次突破140万亿元…`，CJK=691，金标 4/4 | 大量 `U+FFFD` + `3.1`，CJK=0，金标 1/4 |
| 41 3.6 | `ඳ…3.6…90,676191,017…`，数字还在，中文乱，CJK=0 | `…3.6分部经营业绩…零售金融业务…90,676`，CJK=699，金标 4/4 | 大量 `U+FFFD` + `3.6`，CJK=0；数字大量丢失 |
| 51 3.10 | `ඳ…3.10…874.17…`，CJK=0，金标 0/3 | `…3.10业务运作…874.17亿…`，CJK=1339，金标 3/3 | `3.10<T3.10.1` + `874.17`，CJK=0 |

pypdf 至少常留下阿拉伯数字和「3.6」这类 ASCII。inspector 原生很多是替换字符，比 pypdf 更难做规则补救。`extract_text()` 整文件前缀同样是「招商銀行」之后目录乱码；`extract_pages_markdown_bytes` 能标出大量表格页，但第 41 页 markdown 正文仍未给出可用中文。

这与 `research/document_processing/pdf/core.py` 里「坏 CMap 常解码成无关文字，而不是 U+FFFD」的注释一致：pypdf 走的是前者，inspector 走的是后者。二者都救不了这份文件。

### 3.3 速度

17 页、31MB 文档，单进程、打开一次再抽目标页（inspector 为 detect + 一次带页列表的批量抽取，与 Quote adapter 逐页调用相比已经更便宜）：

| 引擎 | 打开/探测 | 抽字 | 合计 | 相对 PyMuPDF |
|---|---:|---:|---:|---:|
| PyMuPDF | 0.002s | 0.170s | **0.17s** | 1.0× |
| pypdf | 0.013s | 0.289s | 0.30s | 1.8× |
| pypdfium2 | 0.001s | 0.310s | 0.31s | 1.8× |
| pdf-inspector | 2.96s | 2.32s | **5.28s** | 31× |

四者都远快于 OCR（同三节 GPU 约 15s、CPU 约 4–5 分钟）。速度不应压过准确性：pypdf 快但中文不可用。

### 3.4 兼容性

| 项 | 说明 |
|---|---|
| 页数 | 四个引擎都承认 350 页。inspector 的 Python 对象字段是 `page_count`，不是 `pages`；Quote adapter 若只读 `pages` 会得到 0，评测脚本已踩到。 |
| 加密 / 打开 | 本文件无密码，四个都打开成功。 |
| 坏 CMap | pypdf、inspector 原生失败；pdfium、PyMuPDF 成功。 |
| 封面/隔页 | 文字少且编码正常时，四个都能用。 |
| Quote 现状 | pypdf 默认；pypdfium2 已装（OCR 渲染也用它）；inspector 已是 alternate；PyMuPDF 未装。 |
| 风险 | PyMuPDF：AGPL。inspector：新项目，原生救不了这份 CMap，且分类 `mixed` 可能把可原生恢复的页推进 OCR。 |

**本语料建议：** 把 **pypdfium2 设成默认原生引擎**。不要用 pdf-inspector 原生当恢复引擎。不要把「pypdf 先抽、靠 `detect_text_quality` 再切」当成目标架构——当前生产 alternate 还是 inspector，救不了这份 CMap；检测器漏报就会把乱码当正文。PyMuPDF 与 pdfium 文本等价、略快，但默认替换要先过授权。切主引擎前仍需补：pypdfium2 NativeAdapter、阅读顺序/表格回归、以及至少一份 pypdf 已经正常的年报。

## 4. OCR 实测（仅当当作必须走 OCR 时）

渲染：PyMuPDF，倍率 2.0。模型：PP-OCRv4 中文 det+rec，`use_angle_cls=False`，IR optim 关闭。GPU/CPU 为同一 GPU wheel，用 `set_device` 切换（不能在同一 venv 同时装 CPU 包和 GPU 包）。

### 4.1 抽样页（与 MuPDF 原生文本比 SequenceMatcher）

| PDF 页 | 内容 | GPU 推理 | CPU 推理 | 相对原生覆盖率 | 关键词 |
|---|---|---:|---:|---:|---|
| 1 | 封面 | 2.04s（含预热） | 2.14s | 0.53 | OCR 比稀疏文字层多认出「招商银行 / 600036 / 2025年度报告」 |
| 41 | 3.6 分部表 | 0.74s | 15.91s | 0.984 | 主要业务、营业收入 |
| 53 | 零售贷款 | 0.77s | 18.80s | 0.985 | 经营模式、营业收入；`36,546.70亿元` 正确 |
| 195 | 财务附注 | 1.10s | 25.36s | 0.934 | 主要业务；密表略差 |
| **4 页合计** | | **4.64s** | **62.20s** | GPU/CPU 文本一致 | |

覆盖率是「OCR 文本 vs MuPDF 原生」，不是 vs pypdf。GPU 与 CPU 抽出的字相同。

### 4.2 业务目标节：3.1 / 3.6 / 3.10

页码均为 **PDF 物理页**（印刷页大约减 1）。第三章从第 19 页开始；3.1 仅第 19 页（第 20 页已是 3.2.2）；3.6 仅第 41 页（第 42 页已是 3.8）；3.10 为第 51–62 页（第 63 页起出现 3.11）。

| 章节 | 页 | GPU | CPU |
|---|---|---:|---:|
| 3.1 总体经营情况分析 | 19 | 1.99s（含该次 GPU 首屏预热） | 20.77s **实测** |
| 3.6 分部经营业绩 | 41 | 0.93s | 17.88s **实测** |
| 3.10 业务运作 | 51–62（**12 页合计**） | **12.26s**（约 1.02s/页） | 约 222s（按抽样 18.08× **估算**） |
| **三节合计** | **14 页** | **15.18s** | **约 274s** |

CPU 只实测了每节首页（19、41、51），三页分别 20.77 / 17.88 / 28.83 秒，相对同页 GPU 倍率约 18×。3.10 的 12.26 秒是 **12 页推理合计，不是单页**。

3.10 各页 GPU 推理（秒）：1.171, 0.998, 0.880, 1.186, 1.075, 1.049, 1.269, 1.174, 0.964, 0.843, 0.918, 0.732。

对这份文件，这三节更合理的生产路径仍是 **pdfium 原生**；上表只回答「如果强制 OCR，P4 要多久」。

## 5. 给开发团队的评估清单

1. **把 pypdfium2 做成默认原生引擎并验收。** 600036 上它已经是唯一可用的 Quote 内引擎。补 NativeAdapter 后，冻结语料至少再加：pypdf 已经正常的年报、真扫描页、inspector 声称的 `mixed` 页。验收中文 exact、数字、页码、表格行列、阅读顺序；确认不要把「pdfium 能救的坏 CMap」误判成必须 OCR。
2. **不要把 Paddle 2.6 GPU 打进 Quote conda。** 若生产要 GPU，保持 Quote 选页/预算/artifact 契约，OCR 放到隔离 worker（本机 venv 子进程即可）。Quote 已有 `PaddleOcrAdapter` 子进程超时模型，与此一致。
3. **Paddle 版本不要混用。** Quote 是 Paddle 3.3.1 + PaddleOCR 3.7；实验室能在 P4 上跑通的是 2.6.2 + 2.7.3 + IR 关闭。Paddle 3.x 官方 GPU 轮子通常要求更新架构/驱动，需单独验收，不能假设「Quote 的 3.7 换个 GPU wheel 就能上 P4」。
4. **执照与授权。** vWS 执照 2026-11-14 到期；PyMuPDF 若作默认引擎需过 AGPL/商业授权。
5. **不要为 OCR 再建平行解析闭环。** 入口仍汇到现有 `research.document_processing.pdf`；worker 只返回页文本、页码、hash、耗时、engine/device 版本。

## 6. 限制（评估时请写进结论边界）

- 语料只有一份 600036.SH 2025 年报；未覆盖扫描件、港股年报、公告摘要。
- OCR 覆盖率对照的是 MuPDF 原生，不是人工金标。
- 实验室 OCR 是 PP-OCRv4 文本检测识别，不是 PP-Structure 表格重建，也不是 Quote 的 PaddleOCR 3.7 API。
- pdf-inspector 只测了原生 `detect` + `extract_text_with_positions_bytes` / markdown / 整文件 `extract_text`，**未跑它的 OCR 路径**。
- 未把任何 GPU 依赖写入 Quote `requirements.txt`。
