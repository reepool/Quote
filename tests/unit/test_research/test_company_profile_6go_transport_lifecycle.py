"""Receipt wrappers preserve the real HTTP transport's per-loop release hook."""

import asyncio
import json

import httpx
import pytest

from research.company_profile.gateway_provider import _run_complete
from research.company_profile.task_entry import _TaskReceiptTransport
from tests.unit.test_utils.test_llm_gateway import _config, _request, _response
from utils.llm import LlmClient
from utils.llm.errors import LlmTransientTransportError
from utils.llm.orchestration import (
    LlmPoolCoordinatorRegistry,
    ProviderCoordinatorRegistry,
)
from utils.llm.rate_limit import ProfileLimiterRegistry
from utils.llm.testing import ScriptedTransport
from utils.llm.transport import (
    DEFAULT_CONNECT_TIMEOUT_SECONDS,
    HttpxOpenAICompatibleTransport,
)

SECRET = "offline-lifecycle-credential"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def denied(*args, **kwargs):
        raise AssertionError("lifecycle regression must never use the network")

    monkeypatch.setattr("socket.getaddrinfo", denied)
    monkeypatch.setattr("socket.create_connection", denied)
    monkeypatch.setattr("socket.socket.connect", denied)


class LoopOwnedHttpClient:
    """Only the HTTP I/O is fake; enforce HTTPX's loop ownership explicitly."""

    def __init__(self, *, fail=False):
        self.owner = asyncio.get_running_loop()
        self.fail = fail
        self.posts = []
        self.release_loops = []
        self.closed = False
        self.cross_loop_posts = 0

    async def post(self, url, **kwargs):
        if asyncio.get_running_loop() is not self.owner:
            self.cross_loop_posts += 1
            raise RuntimeError("HTTP client send on another event loop")
        self.posts.append({"url": url, **kwargs})
        if self.fail:
            raise httpx.ReadError("offline read failure")
        return httpx.Response(200, json=_response({"label": "ok", "score": 1}),
            headers={"x-request-id": "offline-request"})

    async def aclose(self):
        loop = asyncio.get_running_loop()
        self.release_loops.append(loop)
        if loop is not self.owner:
            raise RuntimeError("HTTP client close on another event loop")
        self.closed = True


@pytest.fixture
def http_clients(monkeypatch):
    clients = []

    def factory(**kwargs):
        client = LoopOwnedHttpClient()
        clients.append(client)
        return client

    monkeypatch.setattr(httpx, "AsyncClient", factory)
    return clients


def gateway(*, transport=None):
    return LlmClient(_config(timeout_seconds=30, attempt_timeout_seconds=30,
        max_retries=0, max_schema_repair_attempts=0),
        transport=transport, owns_transport=True, environment={"TEST_LLM_KEY": SECRET},
        limiter_registry=ProfileLimiterRegistry(),
        provider_coordinator_registry=ProviderCoordinatorRegistry(),
        pool_coordinator_registry=LlmPoolCoordinatorRegistry())


def test_hidden_release_hook_reproduces_cross_loop_send_and_final_close(tmp_path, monkeypatch, http_clients):
    # Preserve a direct regression for the original wrapper, even after repair.
    monkeypatch.delattr(_TaskReceiptTransport, "release_client", raising=False)
    client = gateway()
    assert isinstance(client.transport, HttpxOpenAICompatibleTransport)
    client.transport = _TaskReceiptTransport(client.transport, tmp_path / "receipts")
    assert _run_complete(client, _request(idempotency_key="old-first"), None).data == {"label": "ok", "score": 1}
    first, = http_clients
    assert first.owner.is_closed() and not first.closed
    with pytest.raises(LlmTransientTransportError):
        _run_complete(client, _request(idempotency_key="old-second"), None)
    assert first.cross_loop_posts == 1
    with pytest.raises(RuntimeError, match="close on another event loop"):
        asyncio.run(client.close())
    assert first.release_loops[-1] is not first.owner


@pytest.mark.parametrize("first_fails", [False, True])
def test_each_rpc_releases_on_its_own_loop_and_final_close_is_safe(
    tmp_path, monkeypatch, http_clients, first_fails,
):
    if first_fails:
        def factory(**kwargs):
            client = LoopOwnedHttpClient(fail=not http_clients)
            http_clients.append(client)
            return client

        monkeypatch.setattr(httpx, "AsyncClient", factory)
    client = gateway()
    delegate = client.transport
    assert isinstance(delegate, HttpxOpenAICompatibleTransport)
    wrapper = _TaskReceiptTransport(delegate, tmp_path / "receipts")
    client.transport = wrapper
    request = _request(idempotency_key="first")
    if first_fails:
        with pytest.raises(LlmTransientTransportError):
            _run_complete(client, request, None)
    else:
        first_result = _run_complete(client, request, None)
        assert first_result.data == {"label": "ok", "score": 1}
    assert len(http_clients) == 1
    assert http_clients[0].closed
    assert delegate._client is None and not delegate._closed
    assert _run_complete(client, _request(idempotency_key="second"), None).data == {"label": "ok", "score": 1}
    assert len(http_clients) == 2
    assert http_clients[0].owner is not http_clients[1].owner
    assert all(item.closed and item.owner.is_closed() for item in http_clients)
    assert all(item.release_loops == [item.owner] and item.cross_loop_posts == 0 for item in http_clients)
    asyncio.run(client.close())
    assert delegate._closed and delegate._client is None
    assert all(len(item.release_loops) == 1 for item in http_clients)
    receipts = sorted((tmp_path / "receipts").glob("*.json"))
    assert [path.name for path in receipts] == ["001.json", "002.json"]
    for path, http_client in zip(receipts, http_clients):
        raw = path.read_text()
        receipt = json.loads(raw)
        sent, = http_client.posts
        assert sent["headers"]["Authorization"] == "Bearer " + SECRET
        assert SECRET not in raw and "Authorization" not in raw and "headers" not in receipt
        assert receipt["host"] == "provider.example"
        assert receipt["request"] == sent["json"]
        assert isinstance(sent["timeout"], httpx.Timeout)
        assert sent["timeout"].read == receipt["physical_timeout_seconds"]
        assert sent["timeout"].write == receipt["physical_timeout_seconds"]
        assert sent["timeout"].pool == receipt["physical_timeout_seconds"]
        assert sent["timeout"].connect == min(
            receipt["physical_timeout_seconds"],
            DEFAULT_CONNECT_TIMEOUT_SECONDS,
        )
    if not first_fails:
        # The same actual gateway/HTTP transport without a wrapper is the wire
        # reference: adding lifecycle forwarding changes neither body nor hash.
        reference = gateway()
        try:
            control = _run_complete(reference, request, None)
            assert control.request_hash == first_result.request_hash
            assert http_clients[2].posts[0]["json"] == http_clients[0].posts[0]["json"]
        finally:
            asyncio.run(reference.close())


def test_delegate_without_release_hook_keeps_send_receipt_and_close(tmp_path):
    delegate = ScriptedTransport([_response({"label": "ok", "score": 1})] * 2)
    assert not hasattr(delegate, "release_client")
    wrapper = _TaskReceiptTransport(delegate, tmp_path / "receipts")
    client = gateway(transport=wrapper)
    for key in ("first", "second"):
        assert _run_complete(client, _request(idempotency_key=key), None).data == {"label": "ok", "score": 1}
    asyncio.run(wrapper.release_client())
    asyncio.run(client.close())
    assert delegate.closed and len(delegate.calls) == 2
    receipts = sorted((tmp_path / "receipts").glob("*.json"))
    assert len(receipts) == 2
    for path, sent in zip(receipts, delegate.calls):
        raw = path.read_text()
        receipt = json.loads(raw)
        assert receipt["request"] == sent["payload"]
        assert receipt["response"] == _response({"label": "ok", "score": 1})
        assert receipt["status_code"] == 200 and "error_type" not in receipt
        assert SECRET not in raw and "Authorization" not in raw
