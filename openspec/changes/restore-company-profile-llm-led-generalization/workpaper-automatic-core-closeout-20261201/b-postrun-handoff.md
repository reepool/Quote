# 6.GJ B机械收尾

六家原普通入口全部终态，未启动0、停止原因null；只有华泰review_status为completed，其他五家为completed_with_open_findings。此为执行状态，不是A内容可用/准确率/召回裁决。冻结代码、plan、manifest、CARD及源参考未改。

| 股票 | 物理 | 保守账本＝已知供应商total | 恢复 | 业务秒（单股） |
| --- | ---: | ---: | ---: | ---: |
| 华泰601688 | 3 | 130658 | 0 | 600.315 |
| 国海000750 | 3 | 168358 | 0 | 836.058 |
| 深赛格000058 | 5 | 162957 | 0 | 698.497 |
| 隧道600820 | 5 | 186664 | 0 | 1041.579 |
| 电影600977 | 5 | 207381 | 0 | 994.492 |
| 华侨城000069 | 3 | 122121 | 0 | 639.798 |

合计24物理、978139账本/已知total、0恢复，24次usage均已知；整组1594.878业务秒，来源等待0，费用unknown。各股与整组均在原本卡累计硬限内，不把供应商usage已知等同价格已知。逐物理模型/来源/finish/status、原阶段结果/错误、保存计划磁盘重读及first/final元数据见 `b-resource-summary.json`，不复制响应正文。

原raw6 query/export/fresh完整profiles一致，六家均找到，hash在summary；导出18临时文件6615652字节已随唯一临时目录退出清除，不保存重复全稿。该检查只读本轮隔离raw6，非actual HTTP、主库更新或语义验证。

`b-original-run-seal.json`保护134必要原件，16229518逻辑字节；seal sha256为`a6927be5d9cca96e9f7213f7ebff9cba82be8632a09d020980ea72a7d258858e`。原runtime hash、seal所有hash复核通过，99/555、GF404/GH98/GI44及四排除dirty保持。summary sha256为`4fd1cf398054d445825be7746268edd8b7541f528ebafb09ff6b64e6931cc9f4`。

新collector `b-postrun.py`只复用GF原saved_profile/wire_metadata读者，等待整组六家terminal及原run.lock释放后才读取、三读并seal；实际路径已成功，无新增阻塞。没有新模型/主库写入/重启/Git。`b-cleanup-receipt.json`记录已清359测试文件1578842字节及本次导出副本；私有运行根`/home/python/Quote/data/QuoteBak/company-profile-6gj-run-WkQAHLTE`完整保留，等待A源审/必要后继及明确清理裁决，B未清运行库。

最小通用策略分析在 `b-postrun-notes.md`：保v5和v24/v18既有身份，以新显式v6 guide承载机制优先策略的建议尚未实施；不靠换v24常量破坏旧源验证，不给旧作者改标签，不另起schema/轮次/补读框架。A需先完成六家/18条件及全部输出判定，才裁本卡是否唯一因果修复以及受影响保存阶段是否具备原源/原累计余额。

B本段新增文件仅collector、独立cleanup、notes、此handoff及collector生成的summary/seal；原冻结就绪文件和任何A文档/语义决定均未改。有效初次验证沿b-readiness复用，未重跑旧全套。等待约26.6分钟业务运行与A独审准备，非开发/补救活跃时间。
