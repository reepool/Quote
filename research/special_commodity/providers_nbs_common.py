"""Shared National Bureau of Statistics (NBS) search and page-fetch helpers."""

from __future__ import annotations

import time
from typing import Any, Dict, List, Mapping, Optional

from utils.http_transport import request_get, request_post, tls_config_from_source_config
from utils.proxy_patch_runtime import ProxyResponseRejectedError, request_with_akshare_proxy

from .common import _redact_exception_text, _redact_url, logger, register_facade_default, resolve_facade_override


def _query_nbs_official_search(
    *,
    endpoint: str,
    site_code: str,
    query: str,
    page: int,
    page_size: int,
    sort: str,
    headers: Mapping[str, str],
    timeout: float,
    tls_config: Mapping[str, Any],
    retry_cfg: Optional[Mapping[str, Any]] = None,
) -> List[Mapping[str, Any]]:
    """Return validated raw documents from the official NBS site search."""
    cfg = dict(retry_cfg or {})
    max_attempts = max(1, int(cfg.get("max_attempts") or 3))
    backoff_seconds = max(0.0, float(cfg.get("backoff_seconds") or 5.0))
    request_data = {
        "siteCode": site_code,
        "tab": "",
        "qt": query,
        "page": page,
        "pageSize": page_size,
        "sort": sort,
    }
    last_error: Optional[Exception] = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = resolve_facade_override("request_post", request_post)(
                endpoint,
                data=request_data,
                headers=dict(headers),
                timeout=timeout,
                tls_config=tls_config,
            )
            response.raise_for_status()
            payload = response.json()
            if payload.get("ok") is False:
                code = str(payload.get("code") or "")
                message = str(payload.get("msg") or "unknown")
                error_text = (
                    "official NBS search business failure "
                    f"code={code} message={message}"
                )
                if code == "-101" or ("网络地址" in message and "禁用" in message):
                    rotation_attempts = max(
                        0, int(cfg.get("blocked_proxy_rotation_attempts") or 0)
                    )
                    if rotation_attempts:
                        try:
                            response = resolve_facade_override("request_with_akshare_proxy", request_with_akshare_proxy)(
                                "POST",
                                endpoint,
                                attempts=rotation_attempts,
                                timeout=timeout,
                                headers=dict(headers),
                                data=request_data,
                                accept_response=lambda item: not _nbs_search_ip_blocked(
                                    item
                                ),
                                warning_logger=logger,
                            )
                            payload = response.json()
                        except Exception as proxy_exc:
                            raise NbsOfficialSearchBlockedError(error_text) from proxy_exc
                        if payload.get("ok") is not False:
                            documents = payload.get("resultDocs")
                            if not isinstance(documents, list):
                                raise NbsOfficialSearchRejectedError(
                                    "official NBS search response missing resultDocs"
                                )
                            return documents
                    raise NbsOfficialSearchBlockedError(error_text)
                retryable = code in {"429", "-429", "503", "-503"} or any(
                    marker in message for marker in ("访问频繁", "稍后", "繁忙")
                )
                if not retryable:
                    raise NbsOfficialSearchRejectedError(error_text)
                raise NbsOfficialSearchTransientError(error_text)
            documents = payload.get("resultDocs")
            if not isinstance(documents, list):
                raise NbsOfficialSearchRejectedError(
                    "official NBS search response missing resultDocs"
                )
            return documents
        except (NbsOfficialSearchBlockedError, NbsOfficialSearchRejectedError):
            raise
        except Exception as exc:
            if not isinstance(exc, NbsOfficialSearchTransientError):
                try:
                    response = resolve_facade_override("request_with_akshare_proxy", request_with_akshare_proxy)(
                        "POST",
                        endpoint,
                        attempts=max(
                            1,
                            int(cfg.get("blocked_proxy_rotation_attempts") or 3),
                        ),
                        timeout=timeout,
                        headers=dict(headers),
                        data=request_data,
                        accept_response=lambda item: not _nbs_search_ip_blocked(
                            item
                        ),
                        warning_logger=logger,
                    )
                    payload = response.json()
                    if payload.get("ok") is False:
                        code = str(payload.get("code") or "")
                        message = str(payload.get("msg") or "unknown")
                        if code in {"429", "-429", "503", "-503"} or any(
                            marker in message
                            for marker in ("访问频繁", "稍后", "繁忙")
                        ):
                            exc = NbsOfficialSearchTransientError(
                                "official NBS search business failure "
                                f"code={code} message={message}"
                            )
                        else:
                            raise NbsOfficialSearchRejectedError(
                                "official NBS search business failure "
                                f"code={code} message={message}"
                            )
                    else:
                        documents = payload.get("resultDocs")
                        if not isinstance(documents, list):
                            raise NbsOfficialSearchRejectedError(
                                "official NBS search response missing resultDocs"
                            )
                        return documents
                except ProxyResponseRejectedError as proxy_exc:
                    raise NbsOfficialSearchBlockedError(
                        "official NBS search proxy exits are blocked"
                    ) from proxy_exc
                except (NbsOfficialSearchBlockedError, NbsOfficialSearchRejectedError):
                    raise
                except Exception as proxy_exc:
                    exc = proxy_exc
            last_error = exc
            if attempt >= max_attempts:
                break
            sleep_seconds = backoff_seconds * attempt
            logger.warning(
                "[NbsOfficialSearch] transient failure attempt=%s next_attempt=%s "
                "sleep_seconds=%s page=%s sort=%s error=%s",
                attempt,
                attempt + 1,
                sleep_seconds,
                page,
                sort,
                exc,
            )
            if sleep_seconds:
                time.sleep(sleep_seconds)
    assert last_error is not None
    raise last_error

class NbsOfficialSearchBlockedError(RuntimeError):
    """The official search service has disabled the current network address."""

class NbsOfficialSearchRejectedError(RuntimeError):
    """The official search service returned a non-retryable business response."""

class NbsOfficialSearchTransientError(RuntimeError):
    """The official search service returned a retryable business response."""

class NbsOfficialAccessChallengeError(RuntimeError):
    """An official NBS page returned an access challenge instead of content."""

def _looks_like_nbs_access_challenge(value: Any) -> bool:
    text = str(value or "")[:10000].lower()
    return any(
        marker in text
        for marker in (
            "please enable javascript and refresh the page",
            "wzwsrel",
            "safeline_bot_challenge",
            "js-challenge",
            "slidercontainer",
            "captcha",
        )
    )

def _nbs_search_ip_blocked(response: Any) -> bool:
    try:
        payload = response.json()
    except Exception:
        return False
    if payload.get("ok") is not False:
        return False
    code = str(payload.get("code") or "")
    message = str(payload.get("msg") or "")
    return code == "-101" or ("网络地址" in message and "禁用" in message)

def _request_nbs_official_page(
    url: str,
    *,
    headers: Mapping[str, str],
    timeout: float,
    tls_config: Mapping[str, Any],
    proxy_attempts: int,
    force_proxy: bool = False,
) -> Any:
    if not force_proxy:
        try:
            response = resolve_facade_override("request_get", request_get)(
                url,
                headers=dict(headers),
                timeout=timeout,
                tls_config=tls_config,
            )
            response.raise_for_status()
            if not _looks_like_nbs_access_challenge(response.text):
                return response
            direct_error = "access challenge"
        except Exception as exc:
            status_code = getattr(getattr(exc, "response", None), "status_code", None)
            if (
                isinstance(status_code, int)
                and 400 <= status_code < 500
                and status_code not in {403, 429}
            ):
                raise
            direct_error = str(exc)
        logger.warning(
            "[NbsOfficialPage] direct access unavailable; rotating proxy exit url=%s attempts=%s error=%s",
            url,
            proxy_attempts,
            direct_error,
        )
    try:
        response = resolve_facade_override("request_with_akshare_proxy", request_with_akshare_proxy)(
            "GET",
            url,
            attempts=max(1, int(proxy_attempts)),
            timeout=timeout,
            headers=dict(headers),
            accept_response=lambda item: not _looks_like_nbs_access_challenge(
                item.text
            ),
            warning_logger=logger,
        )
        setattr(response, "_quote_proxy_fallback_used", True)
        return response
    except Exception as exc:
        raise NbsOfficialAccessChallengeError(
            f"official NBS page access challenge after proxy rotation url={url}"
        ) from exc

register_facade_default("_request_nbs_official_page", _request_nbs_official_page)
