"""pytdx 协议兼容封装（不修改 site-packages）。

背景（2026-12 实测）：
1. 通达信 7709 服务端自 2026-12-20 起对 pytdx 1.72 握手第 3 条命令
   SetupCmd3（0x0fdb / msg 0x1899 伪登录）执行会话降级，发送后
   get_security_bars / get_security_quotes 会返回空壳响应。仅发送
   SetupCmd1 + SetupCmd2 即可保持会话正常。
2. pytdx 原版 GetSecurityList.parseResponse 使用严格 gbk 解码 8 字节名称，
   遇到半个汉字截断（如 b'ChatGPT\\xb8'）时会抛 UnicodeDecodeError 中断整批。

本模块通过子类化保持 pytdx 原有返回结构、成交量（手）与 XDXR（每 10 股）口径不变。
"""

from __future__ import annotations

import struct
from collections import OrderedDict
from typing import Any, List

from pytdx.base_socket_client import update_last_ack_time
from pytdx.helper import get_volume
from pytdx.hq import TdxHq_API as _RawTdxHq_API
from pytdx.parser.get_security_list import GetSecurityList
from pytdx.parser.setup_commands import SetupCmd1, SetupCmd2


class _CompatibleGetSecurityList(GetSecurityList):
    """对 8 字节名称截断具备容错能力的证券列表解析器。"""

    def parseResponse(self, body_buf: bytes) -> List[OrderedDict[str, Any]]:
        if not body_buf or len(body_buf) < 2:
            return []

        pos = 0
        (num,) = struct.unpack("<H", body_buf[:2])
        pos += 2
        stocks: List[OrderedDict[str, Any]] = []
        for _ in range(num):
            if pos + 29 > len(body_buf):
                break
            one_bytes = body_buf[pos:pos + 29]
            (
                code_bytes,
                volunit,
                name_bytes,
                _reversed_bytes1,
                decimal_point,
                pre_close_raw,
                _reversed_bytes2,
            ) = struct.unpack("<6sH8s4sBI4s", one_bytes)

            code = code_bytes.decode("utf-8", errors="ignore").rstrip("\x00")
            name = name_bytes.decode("gbk", errors="ignore").rstrip("\x00")
            pre_close = get_volume(pre_close_raw)
            pos += 29

            stocks.append(
                OrderedDict(
                    [
                        ("code", code),
                        ("volunit", volunit),
                        ("decimal_point", decimal_point),
                        ("name", name),
                        ("pre_close", pre_close),
                    ]
                )
            )

        return stocks


class CompatibleTdxHqAPI(_RawTdxHq_API):
    """兼容通达信 2026-12 握手策略与 GBK 名称截断的 TdxHq_API 子类。"""

    def setup(self) -> None:
        """仅发送 SetupCmd1 与 SetupCmd2，跳过被服务端降级的 SetupCmd3。"""
        SetupCmd1(self.client).call_api()
        SetupCmd2(self.client).call_api()

    @update_last_ack_time
    def get_security_list(self, market: int, start: int) -> Any:
        cmd = _CompatibleGetSecurityList(self.client, lock=self.lock)
        cmd.setParams(market, start)
        return cmd.call_api()
