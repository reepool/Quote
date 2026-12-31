"""Single API version constant and standardized error envelope helpers."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Mapping, Optional

APP_VERSION = "1.2.0"
STANDARD_ERROR_SCHEMA_VERSION = "quote_api_error.v1"


class ApiErrorCode(str, Enum):
    """Canonical error codes emitted by ``quote_api_error.v1`` responses."""

    BAD_REQUEST = "BAD_REQUEST"
    UNAUTHORIZED = "UNAUTHORIZED"
    FORBIDDEN = "FORBIDDEN"
    NOT_FOUND = "NOT_FOUND"
    CONFLICT = "CONFLICT"
    VALIDATION_ERROR = "VALIDATION_ERROR"
    RATE_LIMITED = "RATE_LIMITED"
    SERVICE_UNAVAILABLE = "SERVICE_UNAVAILABLE"
    INTERNAL_ERROR = "INTERNAL_ERROR"
    REQUEST_FAILED = "REQUEST_FAILED"


_STATUS_TO_ERROR_CODE: Dict[int, ApiErrorCode] = {
    400: ApiErrorCode.BAD_REQUEST,
    401: ApiErrorCode.UNAUTHORIZED,
    403: ApiErrorCode.FORBIDDEN,
    404: ApiErrorCode.NOT_FOUND,
    409: ApiErrorCode.CONFLICT,
    422: ApiErrorCode.VALIDATION_ERROR,
    429: ApiErrorCode.RATE_LIMITED,
    503: ApiErrorCode.SERVICE_UNAVAILABLE,
}


def status_code_to_error_code(status_code: int) -> ApiErrorCode:
    """Map an HTTP status code onto a canonical ``ApiErrorCode``."""
    mapped = _STATUS_TO_ERROR_CODE.get(int(status_code))
    if mapped is not None:
        return mapped
    if int(status_code) >= 500:
        return ApiErrorCode.INTERNAL_ERROR
    return ApiErrorCode.REQUEST_FAILED


def _resolve_code_string(
    status_code: int,
    error_code: Optional[ApiErrorCode | str],
    detail: Any,
) -> str:
    if isinstance(error_code, ApiErrorCode):
        return error_code.value
    if isinstance(error_code, str) and error_code.strip():
        return error_code.strip()
    if isinstance(detail, Mapping):
        raw = detail.get("error_code")
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return status_code_to_error_code(status_code).value


def _resolve_message(detail: Any, default_code: str) -> str:
    if isinstance(detail, str):
        return detail
    if isinstance(detail, Mapping):
        raw_msg = detail.get("message")
        if isinstance(raw_msg, str) and raw_msg.strip():
            return raw_msg
        raw_detail = detail.get("detail")
        if isinstance(raw_detail, str) and raw_detail.strip():
            return raw_detail
    if isinstance(detail, list) and detail:
        return "request validation failed"
    return str(detail) if detail is not None else default_code.lower().replace("_", " ")


def build_standard_error_payload(
    status_code: int,
    detail: Any,
    *,
    error_code: Optional[ApiErrorCode | str] = None,
    details: Optional[Mapping[str, Any]] = None,
    legacy_error: Optional[str] = None,
    timestamp: Optional[Any] = None,
) -> Dict[str, Any]:
    """Build a ``quote_api_error.v1`` envelope while preserving ``detail``."""
    resolved_code = _resolve_code_string(status_code, error_code, detail)
    resolved_message = _resolve_message(detail, resolved_code)

    resolved_details: Dict[str, Any] = {}
    if isinstance(detail, Mapping) and isinstance(detail.get("details"), Mapping):
        resolved_details.update(dict(detail["details"]))
    if isinstance(details, Mapping):
        resolved_details.update(dict(details))

    payload: Dict[str, Any] = {
        "schema_version": STANDARD_ERROR_SCHEMA_VERSION,
        "error_code": resolved_code,
        "message": resolved_message,
        "detail": detail,
        "timestamp": (
            datetime.now(timezone.utc).isoformat() if timestamp is None else timestamp
        ),
        "details": resolved_details,
    }
    if legacy_error is not None:
        payload["error"] = legacy_error
    return payload


__all__ = [
    "APP_VERSION",
    "ApiErrorCode",
    "STANDARD_ERROR_SCHEMA_VERSION",
    "build_standard_error_payload",
    "status_code_to_error_code",
]
