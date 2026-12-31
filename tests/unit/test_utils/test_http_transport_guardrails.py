import ast
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

PRODUCTION_ROOTS = [
    Path("research"),
    Path("data_sources"),
    Path("utils"),
]

ALLOWLIST = {
    Path("utils/http_transport.py"),
}

THIRD_PARTY_SOURCE_BOUNDARY = {
    Path("data_sources/yfinance_source.py"),
}

DIRECT_HTTP_CALLS = {
    "requests.get",
    "requests.post",
    "requests.Session",
    "urllib.request.urlopen",
}


def _direct_http_calls(source: str) -> set[str]:
    return {
        ast.unparse(node.func)
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Call) and ast.unparse(node.func) in DIRECT_HTTP_CALLS
    }


@pytest.mark.parametrize(
    "source,calls",
    [
        ("requests.get(url)", {"requests.get"}),
        ("requests.post(url)", {"requests.post"}),
        ("requests.Session()", {"requests.Session"}),
        ("urllib.request.urlopen(url)", {"urllib.request.urlopen"}),
        ("self._launch_requests.get()", set()),
        ("questions_by_id.get(request_id)", set()),
    ],
)
def test_direct_http_guard_matches_exact_call_names(source, calls):
    assert _direct_http_calls(source) == calls


def test_production_code_does_not_disable_tls_verification():
    offenders = []
    for root in PRODUCTION_ROOTS:
        for path in root.rglob("*.py"):
            if path in ALLOWLIST:
                continue
            text = path.read_text(encoding="utf-8")
            if "verify=False" in text or "verify = False" in text:
                offenders.append(str(path))

    assert offenders == []


def test_production_code_uses_shared_http_transport_for_new_direct_requests():
    offenders = []
    for root in PRODUCTION_ROOTS:
        for path in root.rglob("*.py"):
            if path in ALLOWLIST or path in THIRD_PARTY_SOURCE_BOUNDARY:
                continue
            text = path.read_text(encoding="utf-8")
            if _direct_http_calls(text):
                offenders.append(str(path))

    assert offenders == []


def test_akshare_upgrade_notification_uses_shared_transport(monkeypatch, caplog):
    import utils
    from utils import akshare_upgrade

    telegram = Mock()
    telegram.model_dump.return_value = {
        "bot_token": "fixture-bot-token",
        "chat_ids": ["fixture-chat-1", "fixture-chat-2"],
    }
    config = Mock()
    config.get_settings.return_value = SimpleNamespace(telegram=telegram)
    monkeypatch.setattr(utils, "config_manager", config)
    url = "https://api.telegram.org/botfixture-bot-token/sendMessage"
    post = Mock(side_effect=[RuntimeError(url), SimpleNamespace(status_code=200)])
    monkeypatch.setattr(akshare_upgrade, "request_post", post)

    assert akshare_upgrade.send_upgrade_notification("fixture update", level="success")
    assert post.call_args_list == [
        call(
            url,
            json={
                "chat_id": chat_id,
                "text": "✅ [依赖升级] fixture update",
                "parse_mode": "Markdown",
            },
            timeout=20,
        )
        for chat_id in ("fixture-chat-1", "fixture-chat-2")
    ]
    assert "RuntimeError" in caplog.text
    assert "fixture-bot-token" not in caplog.text
    assert "fixture-chat-1" not in caplog.text

    post.reset_mock(side_effect=True)
    post.return_value = SimpleNamespace(status_code=403)
    assert not akshare_upgrade.send_upgrade_notification("fixture update")
    assert "status=403" in caplog.text

    post.reset_mock()
    telegram.model_dump.return_value = {"chat_id": "fixture-chat-1"}
    assert not akshare_upgrade.send_upgrade_notification("fixture update")
    post.assert_not_called()
