# 6.GW研究API核验

原writer已把manifest所列46读次追加到主研究根；当前119家601文件，原555文件未改。`safe-records/`仅保存与GV不同的四份精确限用副本，其他来源仍复用GV权威记录，不复制整包。

两份完整API预演投影以`.json.gz`保存，解压字节和原JSON相同：`expected-api-batch.json.gz`为原只读关联缺陷下的blocked投影，`expected-api-batch-reader-fix.json.gz`为修复后的权威完整投影；对应原始JSON的路径/hash声明保留在各自manifest中。压缩后不留重复明文。`b2_operator.py`和append approval保留当时精确字节/hash，不因归档改写历史操作；它是本次固定包操作证据，不是常规运行入口。

`a-live-api.json`保留重启前20详情均200、19完整相等及芒果少读3条的历史差异。用户重启quote-system后，`a-live-api-after-restart.json`已证明20详情、批量和目录全部通过，芒果3条恢复、目录119；`verify_live_api.py`直接读取压缩权威投影，不提交任务、不发模型、不覆盖旧回执。此次交付核验已完成，原模型质量、待核及局部限制不变，无需重复运行或追加数据。
