"""
Early bootstrap for akshare_proxy_patch.

This module intentionally avoids importing project packages.  Newer
akshare_proxy_patch builds must be installed before modules that import
requests/akshare/yfinance, so runtime entry points should call this first.
"""

from __future__ import annotations

import importlib
import json
import logging
import threading
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional


_logger = logging.getLogger("proxy_patch_bootstrap")
_PATCH_LOCK = threading.RLock()

_DEFAULT_AKSHARE_HOOK_DOMAINS = (
    "fund.eastmoney.com",
    "push2.eastmoney.com",
    "push2his.eastmoney.com",
    "emweb.securities.eastmoney.com",
)


@dataclass
class ProxyPatchState:
    target: str
    attempted: bool = False
    ready: bool = False
    error: Optional[str] = None
    gateway: Optional[str] = None
    retry: Optional[int] = None
    hook_domains: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


_AKSHARE_STATE = ProxyPatchState(target="akshare")
_YFINANCE_STATE = ProxyPatchState(target="yfinance")


def restore_unpatched_curl_cffi_session() -> None:
    """Put back the real curl_cffi Session after akshare_proxy_patch install.

    install_patch() replaces curl_cffi.requests.Session with a stdlib
    requests wrapper. That wrapper rejects impersonate=, which breaks
    yfinance.new_session() and any other Chrome-TLS clients. Eastmoney
    hooks stay on the patched stdlib requests.Session.
    """
    try:
        import curl_cffi.requests as curl_requests
        from curl_cffi.requests.session import Session as RealSession
    except ImportError:
        return
    if getattr(curl_requests, "Session", None) is RealSession:
        return
    curl_requests.Session = RealSession
    _logger.info("restored unpatched curl_cffi.requests.Session for Chrome TLS clients")


def install_akshare_proxy_patch(
    *,
    required: bool = False,
    config: Optional[Dict[str, Any]] = None,
) -> ProxyPatchState:
    """Install akshare proxy patch once per process using the shared core."""
    defaults = {
        "gateway": "101.201.173.125",
        "retry": 30,
        "hook_domains": list(_DEFAULT_AKSHARE_HOOK_DOMAINS),
    }
    resolved_config = _load_proxy_patch_config("akshare") if config is None else config
    return _install_patch(
        target="akshare",
        state=_AKSHARE_STATE,
        config=resolved_config,
        defaults=defaults,
        installer_name="install_patch",
        required=required,
    )


def install_yfinance_proxy_patch(
    *,
    required: bool = False,
    force: bool = False,
    config: Optional[Dict[str, Any]] = None,
) -> ProxyPatchState:
    """Install yfinance proxy patch once per process using the shared core."""
    if config is None:
        resolved_config = _load_proxy_patch_config("yfinance")
        akshare_config = _load_proxy_patch_config("akshare")
        resolved_config.setdefault("gateway", akshare_config.get("gateway", "101.201.173.125"))
        resolved_config.setdefault("auth_token", akshare_config.get("auth_token", ""))
        resolved_config.setdefault("retry", akshare_config.get("retry", 30))
    else:
        resolved_config = config
    # Do not force hook_domains here. The upstream yfinance patch default is
    # intentionally narrow and avoids breaking yfinance's consent flow.
    return _install_patch(
        target="yfinance",
        state=_YFINANCE_STATE,
        config=resolved_config,
        defaults={"gateway": "101.201.173.125", "retry": 30},
        installer_name="install_yfinance_patch",
        required=required,
        force=force,
    )


def uninstall_yfinance_proxy_patch() -> ProxyPatchState:
    """Remove the yfinance patch and reset install state so direct access resumes."""
    with _PATCH_LOCK:
        try:
            # uninstall_yfinance_patch_main 只在子模块中定义，未导出到顶层包
            yfinance_patch = importlib.import_module("akshare_proxy_patch.yfinance")
            uninstaller = getattr(yfinance_patch, "uninstall_yfinance_patch_main", None)
            if callable(uninstaller):
                uninstaller()
            else:
                _logger.warning("akshare_proxy_patch.yfinance has no uninstaller")
        except ImportError:
            _logger.info("akshare_proxy_patch is not installed; nothing to uninstall")
        _YFINANCE_STATE.ready = False
        _YFINANCE_STATE.attempted = False
        _YFINANCE_STATE.error = None
        return _YFINANCE_STATE


def get_akshare_proxy_patch_state() -> Dict[str, Any]:
    return _AKSHARE_STATE.as_dict()


def get_yfinance_proxy_patch_state() -> Dict[str, Any]:
    return _YFINANCE_STATE.as_dict()


def _install_patch(
    *,
    state: ProxyPatchState,
    config: Dict[str, Any],
    defaults: Dict[str, Any],
    installer_name: str,
    required: bool,
    target: Optional[str] = None,
    force: bool = False,
) -> ProxyPatchState:
    target_name = target or state.target
    with _PATCH_LOCK:
        if force:
            state.attempted = False
            state.error = None
        if state.ready:
            restore_unpatched_curl_cffi_session()
            return state
        if state.attempted and state.error:
            if required:
                raise RuntimeError(state.error)
            return state

        state.attempted = True
        if not config.get("enabled", False):
            state.error = f"{target_name} proxy patch is disabled"
            _logger.info(state.error)
            if required:
                raise RuntimeError(state.error)
            return state

        gateway = str(config.get("gateway") or defaults.get("gateway") or "").strip()
        auth_token = str(config.get("auth_token") or "").strip()
        retry = int(config.get("retry", defaults.get("retry", 30)))
        hook_domains = [
            str(item).strip()
            for item in config.get("hook_domains", defaults.get("hook_domains", []))
            if str(item).strip()
        ]

        state.gateway = gateway
        state.retry = retry
        state.hook_domains = hook_domains

        if not gateway or not auth_token:
            state.error = f"{target_name} proxy patch gateway/auth_token is not fully configured"
            if required:
                raise RuntimeError(state.error)
            _logger.warning(state.error)
            return state

        try:
            proxy_patch = importlib.import_module("akshare_proxy_patch")
        except ImportError as exc:
            state.error = "akshare_proxy_patch is not installed"
            if required:
                raise RuntimeError(state.error) from exc
            _logger.warning(state.error)
            return state

        installer = getattr(proxy_patch, installer_name)
        kwargs: Dict[str, Any] = {
            "auth_token": auth_token,
            "retry": retry,
        }
        if hook_domains:
            kwargs["hook_domains"] = hook_domains

        if installer_name == "install_yfinance_patch":
            restore_unpatched_curl_cffi_session()

        try:
            installer(gateway, **kwargs)
        except Exception as exc:
            state.error = f"Failed to install {target_name} proxy patch: {exc}"
            if required:
                raise RuntimeError(state.error) from exc
            _logger.warning(state.error)
            return state

        if installer_name == "install_patch":
            restore_unpatched_curl_cffi_session()

        state.ready = True
        state.error = None
        _logger.info("%s proxy patch installed (token=%s***)", target_name, auth_token[:6])
        return state


def _load_proxy_patch_config(source_name: str) -> Dict[str, Any]:
    config_path = Path(__file__).resolve().parent / "config" / "03_data.json"
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            data_config = json.load(f)
    except Exception as exc:
        _logger.warning("Failed to read proxy patch config: %s", exc)
        return {}

    data_sources_cfg = data_config.get("data_sources_config", {}) or {}
    source_cfg = data_sources_cfg.get(source_name, {}) or {}
    return dict(source_cfg.get("proxy_patch", {}) or {})
