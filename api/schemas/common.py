"""Shared API schema enums."""

from enum import Enum


class ExchangeEnum(str, Enum):
    """交易所枚举"""
    SSE = "SSE"
    SZSE = "SZSE"
    BSE = "BSE"
    HKEX = "HKEX"
    NASDAQ = "NASDAQ"
    NYSE = "NYSE"


class InstrumentTypeEnum(str, Enum):
    """交易品种类型枚举"""
    STOCK = "STOCK"
    BOND = "BOND"
    ETF = "ETF"
    INDEX = "INDEX"
    FUND = "FUND"
    REIT = "REIT"
    WARRANT = "WARRANT"
    FUTURES = "FUTURES"


class InstrumentStatusEnum(str, Enum):
    """交易品种状态枚举"""
    ACTIVE = "active"
    INACTIVE = "inactive"
    SUSPENDED = "suspended"
    DELISTED = "delisted"
    EXCLUDED = "excluded"
    AUTO_DEACTIVATED_NO_DATA = "auto_deactivated_no_data"
    AUTO_DEACTIVATED_ZOMBIE = "auto_deactivated_zombie"
    CALCULATION_TERMINATED = "calculation_terminated"
    METADATA_ONLY = "metadata_only"


class AdjustmentTypeEnum(str, Enum):
    """复权类型枚举"""
    NONE = "none"
    FORWARD = "forward"
    BACKWARD = "backward"


class ReturnFormatEnum(str, Enum):
    """返回格式枚举"""
    PANDAS = "pandas"
    JSON = "json"
    CSV = "csv"
