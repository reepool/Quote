"""SQLite storage manager composing schema, write, and read mixins."""

from __future__ import annotations

from .repository_reads import SpecialCommodityReadMixin
from .repository_schema import SpecialCommoditySchemaMixin
from .repository_writes import SpecialCommodityWriteMixin


class SpecialCommodityStorageManager(
    SpecialCommoditySchemaMixin,
    SpecialCommodityWriteMixin,
    SpecialCommodityReadMixin,
):
    """SQLite storage for non-futures commodity benchmark data."""


__all__ = [
    "SpecialCommodityReadMixin",
    "SpecialCommoditySchemaMixin",
    "SpecialCommodityStorageManager",
    "SpecialCommodityWriteMixin",
]
