"""Canonical instrument identity (`InstrumentKey`) and provider alias codecs.

Pure standard-library module with zero heavy dependencies or import-time I/O.
Existing `CodeConverter` and module-level helper functions delegate to
`InstrumentKey` so all production domains share a single source of truth while
keeping existing SQLite primary key formats (`.SH/.SZ/.BJ/.HK/.US/.CNI`) intact.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Callable, Dict, Optional, Tuple

CANONICAL_EXCHANGES = frozenset(
    {"SSE", "SZSE", "BSE", "HKEX", "NASDAQ", "NYSE", "US", "CNI"}
)
CANONICAL_MARKETS = frozenset({"CN", "HK", "US"})

EXCHANGE_TO_MARKET: Dict[str, str] = {
    "SSE": "CN",
    "SZSE": "CN",
    "BSE": "CN",
    "CNI": "CN",
    "HKEX": "HK",
    "NASDAQ": "US",
    "NYSE": "US",
    "US": "US",
}

EXCHANGE_TO_DB_SUFFIX: Dict[str, str] = {
    "SSE": "SH",
    "SZSE": "SZ",
    "BSE": "BJ",
    "HKEX": "HK",
    "NASDAQ": "US",
    "NYSE": "US",
    "US": "US",
    "CNI": "CNI",
}

EXCHANGE_TO_STANDARD_SUFFIX: Dict[str, str] = {
    "SSE": "SSE",
    "SZSE": "SZSE",
    "BSE": "BSE",
    "HKEX": "HKEX",
    "NASDAQ": "NASDAQ",
    "NYSE": "NYSE",
    "US": "US",
    "CNI": "CNI",
}

DB_SUFFIX_TO_STANDARD_EXCHANGE: Dict[str, str] = {
    "SH": "SSE",
    "SZ": "SZSE",
    "BJ": "BSE",
    "HK": "HKEX",
    "CNI": "CNI",
}

_SUFFIX_TO_EXCHANGE_MARKET: Dict[str, Tuple[str, str]] = {
    "SSE": ("SSE", "CN"),
    "SH": ("SSE", "CN"),
    "SS": ("SSE", "CN"),
    "SZSE": ("SZSE", "CN"),
    "SZ": ("SZSE", "CN"),
    "BSE": ("BSE", "CN"),
    "BJ": ("BSE", "CN"),
    "HKEX": ("HKEX", "HK"),
    "HK": ("HKEX", "HK"),
    "NASDAQ": ("NASDAQ", "US"),
    "NYSE": ("NYSE", "US"),
    "US": ("US", "US"),
    "CNI": ("CNI", "CN"),
}

_BAOSTOCK_PREFIX_TO_EXCHANGE: Dict[str, str] = {
    "sh": "SSE",
    "sz": "SZSE",
    "bj": "BSE",
}
_EXCHANGE_TO_BAOSTOCK_PREFIX: Dict[str, str] = {
    "SSE": "sh",
    "SZSE": "sz",
    "BSE": "bj",
}

_TENCENT_PREFIX_TO_EXCHANGE: Dict[str, str] = {
    "sh": "SSE",
    "sz": "SZSE",
    "bj": "BSE",
    "hk": "HKEX",
    "us": "US",
}
_EXCHANGE_TO_TENCENT_PREFIX: Dict[str, str] = {
    "SSE": "sh",
    "SZSE": "sz",
    "BSE": "bj",
    "HKEX": "hk",
    "NASDAQ": "us",
    "NYSE": "us",
    "US": "us",
}

_TDX_EXCHANGE_TO_MARKET: Dict[str, int] = {
    "SZSE": 0,
    "SSE": 1,
    "BSE": 2,
}

_EASTMONEY_PREFIX_TO_EXCHANGE: Dict[str, str] = {
    "105": "NASDAQ",
    "106": "NYSE",
    "107": "US",
    "116": "HKEX",
}

_STANDARD_FORMAT_SUFFIXES = frozenset(
    {"SSE", "SZSE", "BSE", "HKEX", "NASDAQ", "NYSE", "CNI"}
)
_DATABASE_FORMAT_SUFFIXES = frozenset({"SH", "SZ", "BJ", "HK", "US", "CNI"})

_CN_SYMBOL_RE = re.compile(r"^[A-Z0-9]+$")
_US_SYMBOL_RE = re.compile(r"^[A-Z][A-Z0-9.-]*$")
_US_SHARE_CLASS_RE = re.compile(r"^[A-Z]+\.[A-Z]$")
_BAOSTOCK_RE = re.compile(r"^(sh|sz|bj)\.(\d{6}|[A-Za-z]{2,3}\d+)$", re.IGNORECASE)
_TENCENT_CN_RE = re.compile(r"^(sh|sz|bj)(\d{6})$", re.IGNORECASE)
_TENCENT_HK_RE = re.compile(r"^hk(\d{1,5})$", re.IGNORECASE)
_TENCENT_US_RE = re.compile(r"^us([A-Z][A-Z0-9.]*)$")
_EASTMONEY_RE = re.compile(r"^(105|106|107|116|0|1)\.([A-Za-z0-9.]+)$")


def _infer_cn_exchange_from_symbol(symbol: str) -> Optional[str]:
    """Infer SSE/SZSE/BSE exchange for a 6-digit A-share / B-share / BSE symbol."""
    if len(symbol) != 6 or not symbol.isdigit():
        return None
    if symbol.startswith(("43", "83", "87", "92", "4", "8")):
        return "BSE"
    if symbol.startswith(("6", "900", "5")):
        return "SSE"
    if symbol.startswith(("0", "2", "3")):
        return "SZSE"
    return None


def _normalize_symbol_for_exchange(symbol: str, exchange: str) -> str:
    """Validate and normalize a symbol component for a canonical exchange."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        raise ValueError(f"Empty symbol for exchange {exchange!r}")
    if ".." in sym or sym.startswith(".") or sym.endswith("."):
        raise ValueError(f"Malformed symbol {symbol!r} for exchange {exchange!r}")

    if exchange == "HKEX":
        if not sym.isdigit() or len(sym) > 5:
            raise ValueError(
                f"Invalid HKEX symbol {symbol!r}: expected 1-5 digits"
            )
        return sym.zfill(5)

    if exchange in ("SSE", "SZSE", "BSE", "CNI"):
        if not _CN_SYMBOL_RE.match(sym):
            raise ValueError(
                f"Invalid {exchange} symbol {symbol!r}: expected alphanumeric code"
            )
        if exchange in ("SSE", "SZSE") and sym.isdigit() and len(sym) not in (6, 8):
            raise ValueError(
                f"Invalid {exchange} numeric symbol {symbol!r}: expected 6 or 8 digits"
            )
        if exchange == "BSE" and sym.isdigit() and len(sym) != 6:
            raise ValueError(
                f"Invalid {exchange} numeric symbol {symbol!r}: expected 6 digits"
            )
        return sym

    if exchange in ("NASDAQ", "NYSE", "US"):
        if not _US_SYMBOL_RE.match(sym):
            raise ValueError(f"Invalid {exchange} symbol {symbol!r}")
        return sym

    raise ValueError(f"Unsupported canonical exchange: {exchange!r}")


def _resolve_default_exchange(
    symbol_hint: str,
    default_exchange: Optional[str],
    default_market: Optional[str],
) -> Optional[str]:
    if default_exchange:
        ex_key = str(default_exchange).strip().upper()
        mapped = _SUFFIX_TO_EXCHANGE_MARKET.get(ex_key)
        if mapped is None:
            raise ValueError(f"Unsupported default_exchange: {default_exchange!r}")
        return mapped[0]
    if default_market:
        mkt = str(default_market).strip().upper()
        if mkt not in CANONICAL_MARKETS:
            raise ValueError(f"Unsupported default_market: {default_market!r}")
        if mkt == "CN":
            return _infer_cn_exchange_from_symbol(symbol_hint.strip())
        if mkt == "HK":
            return "HKEX"
        if mkt == "US":
            return "US"
    return None


@dataclass(frozen=True)
class InstrumentKey:
    """Immutable canonical instrument identity across all Quote domains."""

    symbol: str
    exchange: str
    market: str

    def __post_init__(self) -> None:
        ex = str(self.exchange or "").strip().upper()
        if ex not in CANONICAL_EXCHANGES:
            raise ValueError(
                f"Unsupported exchange {self.exchange!r}; "
                f"expected one of {sorted(CANONICAL_EXCHANGES)}"
            )
        mkt = str(self.market or "").strip().upper()
        if mkt not in CANONICAL_MARKETS:
            raise ValueError(
                f"Unsupported market {self.market!r}; "
                f"expected one of {sorted(CANONICAL_MARKETS)}"
            )
        expected_market = EXCHANGE_TO_MARKET[ex]
        if mkt != expected_market:
            raise ValueError(
                f"Market {mkt!r} does not match exchange {ex!r} "
                f"(expected {expected_market!r})"
            )
        norm_symbol = _normalize_symbol_for_exchange(self.symbol, ex)
        object.__setattr__(self, "symbol", norm_symbol)
        object.__setattr__(self, "exchange", ex)
        object.__setattr__(self, "market", mkt)

    @classmethod
    def parse(
        cls,
        raw: str,
        *,
        default_exchange: Optional[str] = None,
        default_market: Optional[str] = None,
    ) -> InstrumentKey:
        """Strictly parse an instrument identifier into a canonical `InstrumentKey`.

        Raises `ValueError` on empty, malformed, ambiguous, or unsupported codes.
        """
        if not isinstance(raw, str):
            raise ValueError(
                f"Instrument code must be a string, got {type(raw).__name__}"
            )
        text = raw.strip()
        if not text:
            raise ValueError("Instrument code must be a non-empty string")
        if any(ch.isspace() for ch in text):
            raise ValueError(f"Instrument code must not contain whitespace: {raw!r}")
        if ".." in text or text.startswith(".") or text.endswith("."):
            raise ValueError(f"Malformed instrument code: {raw!r}")

        # 1. Explicit BaoStock prefix-dot form: sh.600000 / sz.000001 / bj.920000
        m_bs = _BAOSTOCK_RE.match(text)
        if m_bs:
            exchange = _BAOSTOCK_PREFIX_TO_EXCHANGE[m_bs.group(1).lower()]
            return cls(m_bs.group(2), exchange, EXCHANGE_TO_MARKET[exchange])

        # 2. EastMoney / AkShare numeric market prefix: 105.AAPL / 106.IBM / 116.00700
        m_em = _EASTMONEY_RE.match(text)
        if m_em:
            prefix, body = m_em.group(1), m_em.group(2)
            if prefix in _EASTMONEY_PREFIX_TO_EXCHANGE:
                exchange = _EASTMONEY_PREFIX_TO_EXCHANGE[prefix]
                return cls(body, exchange, EXCHANGE_TO_MARKET[exchange])
            if body.isdigit() and len(body) == 6:
                exchange = "SSE" if prefix == "1" else "SZSE"
                return cls(body, exchange, "CN")

        # 2b. Tencent US prefix form (lowercase `us` + uppercase ticker, supports usBRK.B)
        #     checked before suffix splitting while never matching uppercase tickers like USB.
        if default_exchange is None and default_market is None:
            m_t_us = _TENCENT_US_RE.match(text)
            if m_t_us:
                return cls(m_t_us.group(1), "US", "US")

        # 3. Suffix form: <symbol>.<suffix> (supports BRK.B.US via rsplit)
        if "." in text:
            symbol_part, suffix_part = text.rsplit(".", 1)
            suffix_upper = suffix_part.upper()
            mapped = _SUFFIX_TO_EXCHANGE_MARKET.get(suffix_upper)
            if mapped is not None:
                exchange, market = mapped
                return cls(symbol_part, exchange, market)
            # Allow dotted US share class (e.g. BRK.B) only when default US exchange/market is given.
            if _US_SHARE_CLASS_RE.match(text.upper()):
                fallback_ex = _resolve_default_exchange(
                    text, default_exchange, default_market
                )
                if fallback_ex in ("NASDAQ", "NYSE", "US"):
                    return cls(text.upper(), fallback_ex, "US")
            raise ValueError(
                f"Unsupported exchange suffix {suffix_part!r} in instrument code {raw!r}"
            )

        # 4. Bare symbol with explicit default exchange/market takes precedence
        #    before heuristic prefix matching (avoids mis-parsing US tickers like USB).
        if default_exchange is not None or default_market is not None:
            resolved_ex = _resolve_default_exchange(
                text, default_exchange, default_market
            )
            if resolved_ex is not None:
                return cls(text, resolved_ex, EXCHANGE_TO_MARKET[resolved_ex])
            raise ValueError(
                f"Cannot infer exchange for symbol {raw!r} "
                f"(default_exchange={default_exchange!r}, default_market={default_market!r})"
            )

        # 5. Tencent / Sina / TDX prefix-no-dot forms: sh600000 / sz000001 / bj920000 / hk00700 / usAAPL
        m_t_cn = _TENCENT_CN_RE.match(text)
        if m_t_cn:
            exchange = _TENCENT_PREFIX_TO_EXCHANGE[m_t_cn.group(1).lower()]
            return cls(m_t_cn.group(2), exchange, "CN")

        m_t_hk = _TENCENT_HK_RE.match(text)
        if m_t_hk:
            return cls(m_t_hk.group(1), "HKEX", "HK")

        raise ValueError(
            f"Unrecognized instrument code format {raw!r}: missing valid exchange prefix or suffix"
        )

    @property
    def tdx_market_code(self) -> int:
        """Numeric TDX market code (SZSE=0, SSE=1, BSE=2)."""
        code = _TDX_EXCHANGE_TO_MARKET.get(self.exchange)
        if code is None:
            raise ValueError(f"Exchange {self.exchange!r} is not supported by TDX")
        return code

    def to_database_key(self) -> str:
        """Render canonical SQLite primary key (`.SH/.SZ/.BJ/.HK/.US/.CNI`)."""
        return f"{self.symbol}.{EXCHANGE_TO_DB_SUFFIX[self.exchange]}"

    def to_standard_key(self) -> str:
        """Render standard exchange key (`.SSE/.SZSE/.BSE/.HKEX/.NASDAQ/.NYSE/.US/.CNI`)."""
        return f"{self.symbol}.{EXCHANGE_TO_STANDARD_SUFFIX[self.exchange]}"

    def to_tdx_code(self) -> str:
        """Render TDX prefixed code (`sh600000` / `sz000001` / `bj920000`)."""
        prefix = _EXCHANGE_TO_BAOSTOCK_PREFIX.get(self.exchange)
        if prefix is None:
            raise ValueError(f"Exchange {self.exchange!r} is not supported by TDX")
        return f"{prefix}{self.symbol}"

    def to_baostock_code(self) -> str:
        """Render BaoStock code (`sh.600000` / `sz.000001` / `bj.920000`)."""
        prefix = _EXCHANGE_TO_BAOSTOCK_PREFIX.get(self.exchange)
        if prefix is None:
            raise ValueError(
                f"Exchange {self.exchange!r} is not supported by BaoStock"
            )
        return f"{prefix}.{self.symbol}"

    def to_tencent_code(self) -> str:
        """Render Tencent code (`sh600000` / `sz000001` / `bj920000` / `hk00700` / `usAAPL`)."""
        prefix = _EXCHANGE_TO_TENCENT_PREFIX.get(self.exchange)
        if prefix is None:
            raise ValueError(
                f"Exchange {self.exchange!r} is not supported by Tencent"
            )
        return f"{prefix}{self.symbol}"

    def to_akshare_code(self) -> str:
        """Render AkShare bare code (`000001` / `00700` / `AAPL`)."""
        return self.symbol

    def to_yahoo_code(self) -> str:
        """Render Yahoo Finance code (`600000.SS` / `000001.SZ` / `920000.BJ` / `0700.HK` / `AAPL`)."""
        if self.exchange == "SSE":
            return f"{self.symbol}.SS"
        if self.exchange == "SZSE":
            return f"{self.symbol}.SZ"
        if self.exchange == "BSE":
            return f"{self.symbol}.BJ"
        if self.exchange == "HKEX":
            stripped = self.symbol.lstrip("0") or "0"
            hk_symbol = stripped.zfill(4) if len(stripped) <= 4 else stripped
            return f"{hk_symbol}.HK"
        if self.exchange in ("NASDAQ", "NYSE", "US"):
            return self.symbol
        raise ValueError(f"Exchange {self.exchange!r} is not supported by Yahoo Finance")

    def to_cninfo_code(self) -> str:
        """Render CNInfo 6-digit A-share code."""
        if self.exchange not in ("SSE", "SZSE", "BSE"):
            raise ValueError(f"Exchange {self.exchange!r} is not supported by CNInfo")
        return self.symbol

    def to_provider(self, provider: str) -> str:
        """Render this key using the registered provider codec."""
        key = str(provider or "").strip().lower()
        renderer = _PROVIDER_RENDERERS.get(key)
        if renderer is None:
            raise ValueError(
                f"Unsupported provider codec {provider!r}; "
                f"available: {sorted(_PROVIDER_RENDERERS)}"
            )
        return renderer(self)


_PROVIDER_RENDERERS: Dict[str, Callable[[InstrumentKey], str]] = {
    "database": InstrumentKey.to_database_key,
    "db": InstrumentKey.to_database_key,
    "standard": InstrumentKey.to_standard_key,
    "tdx": InstrumentKey.to_tdx_code,
    "baostock": InstrumentKey.to_baostock_code,
    "tencent": InstrumentKey.to_tencent_code,
    "akshare": InstrumentKey.to_akshare_code,
    "yahoo": InstrumentKey.to_yahoo_code,
    "cninfo": InstrumentKey.to_cninfo_code,
}


def try_parse_instrument_key(
    raw: object,
    *,
    default_exchange: Optional[str] = None,
    default_market: Optional[str] = None,
) -> Optional[InstrumentKey]:
    """Best-effort variant of `InstrumentKey.parse`; returns `None` on invalid input."""
    if not isinstance(raw, str):
        return None
    try:
        return InstrumentKey.parse(
            raw,
            default_exchange=default_exchange,
            default_market=default_market,
        )
    except ValueError:
        return None


class CodeConverter:
    """Compatibility facade delegating all conversions to `InstrumentKey`."""

    def __init__(self) -> None:
        self.exchange_to_db: Dict[str, str] = dict(EXCHANGE_TO_DB_SUFFIX)
        self.db_to_exchange: Dict[str, str] = dict(DB_SUFFIX_TO_STANDARD_EXCHANGE)

    def convert_to_database_format(self, instrument_id: str) -> str:
        """Convert an instrument code to canonical SQLite key format."""
        key = try_parse_instrument_key(instrument_id)
        if key is None:
            return instrument_id
        return key.to_database_key()

    def convert_to_standard_format(self, instrument_id: str) -> str:
        """Convert an instrument code to standard exchange format."""
        key = try_parse_instrument_key(instrument_id)
        if key is None:
            return instrument_id
        return key.to_standard_key()

    def is_valid_instrument_format(
        self, instrument_id: str, format_type: str = "standard"
    ) -> bool:
        """Validate whether `instrument_id` matches `standard` or `database` suffix rules."""
        if not isinstance(instrument_id, str):
            return False
        text = instrument_id.strip()
        if not text or "." not in text or ".." in text:
            return False
        _, suffix = text.rsplit(".", 1)
        suffix_upper = suffix.upper()
        if format_type == "standard":
            if suffix_upper not in _STANDARD_FORMAT_SUFFIXES:
                return False
        else:
            if suffix_upper not in _DATABASE_FORMAT_SUFFIXES:
                return False
        return try_parse_instrument_key(text) is not None

    def extract_exchange(self, instrument_id: str) -> str:
        """Extract the exchange suffix or canonical exchange from `instrument_id`."""
        if not isinstance(instrument_id, str):
            return ""
        text = instrument_id.strip()
        if not text:
            return ""
        if "." in text:
            _, suffix = text.rsplit(".", 1)
            suffix_upper = suffix.upper()
            if suffix_upper in _SUFFIX_TO_EXCHANGE_MARKET:
                return suffix_upper
            key = try_parse_instrument_key(text)
            if key is not None:
                return key.exchange
            parts = text.split(".")
            if len(parts) == 2:
                return parts[1].upper()
            return ""
        key = try_parse_instrument_key(text)
        return key.exchange if key is not None else ""

    def extract_symbol(self, instrument_id: str) -> str:
        """Extract the normalized symbol component from `instrument_id`."""
        if not isinstance(instrument_id, str):
            return ""
        key = try_parse_instrument_key(instrument_id)
        if key is not None:
            return key.symbol
        parts = instrument_id.split(".")
        return parts[0] if parts else instrument_id


code_converter = CodeConverter()


def convert_to_database_format(instrument_id: str) -> str:
    """Convert an instrument code to canonical SQLite key format."""
    return code_converter.convert_to_database_format(instrument_id)


def convert_to_standard_format(instrument_id: str) -> str:
    """Convert an instrument code to standard exchange format."""
    return code_converter.convert_to_standard_format(instrument_id)


def is_valid_standard_format(instrument_id: str) -> bool:
    """Return True if `instrument_id` is a valid standard-exchange code."""
    return code_converter.is_valid_instrument_format(instrument_id, "standard")


def is_valid_database_format(instrument_id: str) -> bool:
    """Return True if `instrument_id` is a valid canonical database-key code."""
    return code_converter.is_valid_instrument_format(instrument_id, "database")
