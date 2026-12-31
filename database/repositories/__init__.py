"""Narrow domain storage repositories for ``quotes.db``.

Uses PEP 562 lazy exports so importing ``database.repositories`` performs zero
heavy ORM, pandas, or database engine imports at module load time.
"""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .calendar_repository import CalendarRepository
    from .corporate_action_quote_repository import CorporateActionQuoteRepository
    from .daily_quote_repository import DailyQuoteRepository
    from .instrument_repository import InstrumentRepository
    from .watermark_repository import WatermarkRepository

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "InstrumentRepository": (".instrument_repository", "InstrumentRepository"),
    "DailyQuoteRepository": (".daily_quote_repository", "DailyQuoteRepository"),
    "CalendarRepository": (".calendar_repository", "CalendarRepository"),
    "CorporateActionQuoteRepository": (
        ".corporate_action_quote_repository",
        "CorporateActionQuoteRepository",
    ),
    "WatermarkRepository": (".watermark_repository", "WatermarkRepository"),
}

__all__ = list(_LAZY_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    module = import_module(module_name, __name__)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(list(globals().keys()) + __all__)
