import asyncio
import json
import os
import socket
import ssl
import time

import httpx
import pytest

from utils.llm import (
    DEFAULT_PROVIDER_REQUESTS_PER_MINUTE,
    DEFAULT_QUEUE_TIMEOUT_SECONDS,
    LlmAuthenticationError,
    LlmCancelledError,
    LlmClient,
    LlmConfig,
    LlmConfigurationError,
    LlmDeadlineExceededError,
    LlmMessage,
    LlmRequest,
    LlmResponseTruncatedError,
    LlmSchemaValidationError,
    LlmTransientTransportError,
    load_project_environment,
    normalize_openai_url,
)
from utils.llm.errors import LlmProviderError
from utils.llm.rate_limit import ProfileLimiter, ProfileLimiterRegistry
from utils.llm.testing import ScriptedTransport
from utils.llm.transport import HttpxOpenAICompatibleTransport

SCHEMA = {
    "type": "object",
    "required": ["label", "score"],
    "properties": {
        "label": {"type": "string"},
        "score": {"type": "number"},
    },
    "additionalProperties": False,
}


def _config(**profile_overrides):
    profile = {
        "enabled": True,
        "base_url": "https://provider.example/v1",
        "endpoint": "/v1/chat/completions",
        "api_key_env": "TEST_LLM_KEY",
        "model": "test-model",
        "structured_output_mode": "auto",
        "supported_structured_output_modes": ["json_schema", "json_object"],
        "timeout_seconds": 2,
        "max_retries": 1,
        "max_schema_repair_attempts": 1,
        "max_concurrency": 1,
        "requests_per_minute": 0,
        "retry_backoff_seconds": 0,
    }
    profile.update(profile_overrides)
    return LlmConfig.from_mapping({
        "enabled": True,
        "provider_resources": {
            "openai_compatible:TEST_LLM_KEY": {
                "requests_per_minute": 0,
            }
        },
        "profiles": {"test": profile},
    })


def _request(**kwargs):
    values = {
        "profile": "test",
        "messages": [LlmMessage(role="user", content="Classify this text.")],
        "response_schema": SCHEMA,
        "schema_name": "classification",
        "schema_version": "v1",
        "metadata": {"instrument": "600000.SH"},
    }
    values.update(kwargs)
    return LlmRequest(**values)


def _unstructured_request(**kwargs):
    return _request(
        response_schema=None,
        schema_name=None,
        schema_version=None,
        **kwargs,
    )


def _response(data, **kwargs):
    value = {
        "choices": [
            {
                "message": {"content": json.dumps(data)},
                "finish_reason": "stop",
            }
        ],
        "id": "provider-1",
    }
    value.update(kwargs)
    return value


@pytest.mark.asyncio
async def test_reasoning_effort_is_validated_and_forwarded_to_provider():
    transport = ScriptedTransport([_response({"label": "ok", "score": 1})])
    client = LlmClient(
        _config(reasoning_effort="high"),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )

    await client.complete(_request())

    assert transport.calls[0]["payload"]["reasoning_effort"] == "high"
    with pytest.raises(ValueError, match="reasoning_effort"):
        LlmConfig.from_mapping({
            "enabled": True,
            "profiles": {"test": {"reasoning_effort": "maximum"}},
        })


def test_owned_http_client_is_closed_on_the_loop_that_created_it(monkeypatch):
    """Repeated asyncio.run calls must not close httpx on a dead loop."""
    import asyncio

    calls = []

    def handler(request):
        calls.append(1)
        if len(calls) == 2:
            raise httpx.ConnectError("down")
        return httpx.Response(200, json={"ok": True})

    real_client = httpx.AsyncClient

    def factory(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", factory)
    transport = HttpxOpenAICompatibleTransport()

    async def once():
        try:
            return await transport.send(
                "https://provider.example/v1/chat/completions",
                {},
                {"model": "x"},
                5,
            )
        finally:
            await transport.release_client()

    asyncio.run(once())
    with pytest.raises(LlmTransientTransportError):
        asyncio.run(once())
    asyncio.run(transport.close())
    assert len(calls) == 2
    assert transport._client is None


def test_project_dotenv_loader_is_explicit_and_does_not_override_environment(tmp_path, monkeypatch):
    dotenv = tmp_path / ".env"
    dotenv.write_text("TEST_LLM_KEY=from-file\n", encoding="utf-8")
    monkeypatch.setenv("TEST_LLM_KEY", "from-process")
    assert load_project_environment(tmp_path) is True
    assert os.environ["TEST_LLM_KEY"] == "from-process"


def test_profile_defaults_preserve_declared_values_and_explicit_zeroes():
    profile = LlmConfig.from_mapping(
        {"enabled": True, "profiles": {"test": {"enabled": True}}}
    ).profiles["test"]
    assert profile.api_key_env == "QUOTE_LLM_API_KEY"
    assert profile.max_output_tokens_field == "max_tokens"
    assert profile.queue_timeout_seconds == DEFAULT_QUEUE_TIMEOUT_SECONDS == 3600
    assert profile.attempt_timeout_seconds == profile.timeout_seconds
    assert profile.max_retries == 2
    assert profile.max_schema_repair_attempts == 1
    assert profile.requests_per_minute == 0
    resource = LlmConfig.from_mapping(
        {"enabled": True, "profiles": {"test": {"enabled": True}}}
    ).resource_for_profile(profile)
    assert resource.requests_per_minute == DEFAULT_PROVIDER_REQUESTS_PER_MINUTE == 58
    assert profile.stream is False
    assert profile.stream_include_usage is True

    disabled_limits = LlmConfig.from_mapping(
        {
            "enabled": True,
            "profiles": {
                "test": {
                    "enabled": True,
                    "max_retries": 0,
                    "max_schema_repair_attempts": 0,
                    "requests_per_minute": 0,
                }
            },
        }
    ).profiles["test"]
    assert disabled_limits.max_retries == 0
    assert disabled_limits.max_schema_repair_attempts == 0
    assert disabled_limits.requests_per_minute == 0

    unlimited_resource = LlmConfig.from_mapping(
        {
            "enabled": True,
            "provider_resources": {
                "unlimited": {"requests_per_minute": 0},
            },
            "profiles": {
                "test": {
                    "enabled": True,
                    "provider_resource": "unlimited",
                }
            },
        }
    ).provider_resources["unlimited"]
    assert unlimited_resource.requests_per_minute == 0

    with pytest.raises(ValueError, match="requests_per_minute exceeds provider"):
        LlmConfig.from_mapping(
            {
                "enabled": True,
                "provider_resources": {
                    "limited": {"requests_per_minute": 58},
                },
                "profiles": {
                    "test": {
                        "enabled": True,
                        "provider_resource": "limited",
                        "requests_per_minute": 59,
                    }
                },
            }
        )

    with pytest.raises(ValueError, match="unsupported max_output_tokens_field"):
        LlmConfig.from_mapping({
            "enabled": True,
            "profiles": {"test": {
                "enabled": True,
                "max_output_tokens_field": "provider_magic_tokens",
            }},
        })

    for invalid_queue_timeout in (0, -1, float("inf"), float("nan")):
        with pytest.raises(
            ValueError,
            match="queue_timeout_seconds must be finite and positive",
        ):
            LlmConfig.from_mapping({
                "enabled": True,
                "profiles": {
                    "test": {
                        "enabled": True,
                        "queue_timeout_seconds": invalid_queue_timeout,
                    }
                },
            })


@pytest.mark.asyncio
async def test_profile_selects_max_completion_tokens_and_warns_on_usage_overrun():
    transport = ScriptedTransport([_response(
        {"label": "ok", "score": 1},
        usage={
            "prompt_tokens": 100,
            "completion_tokens": 5000,
            "total_tokens": 5100,
        },
    )])
    client = LlmClient(
        _config(max_output_tokens_field="max_completion_tokens"),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    response = await client.complete(_request(max_output_tokens=4096))
    payload = transport.calls[0]["payload"]
    assert payload["max_completion_tokens"] == 4096
    assert "max_tokens" not in payload
    assert "provider_output_budget_exceeded" in response.warnings
    assert "provider_output_budget_exceeded_valid_response" in response.warnings


@pytest.mark.asyncio
async def test_attempt_timeout_retries_within_total_deadline(monkeypatch):
    calls = []
    info_messages = []
    debug_messages = []
    monkeypatch.setattr(
        "utils.llm.client.llm_logger.info",
        lambda message, *args: info_messages.append(message),
    )
    monkeypatch.setattr(
        "utils.llm.client.llm_logger.debug",
        lambda message, *args: debug_messages.append(message),
    )

    async def slow_once(url, headers, payload, timeout):
        calls.append(timeout)
        if len(calls) == 1:
            await asyncio.sleep(0.03)
        return _response({"label": "ok", "score": 1})

    from utils.llm import CallableTransport

    client = LlmClient(
        _config(
            timeout_seconds=0.2,
            attempt_timeout_seconds=0.01,
            max_retries=1,
        ),
        transport=CallableTransport(slow_once),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    response = await client.complete(_unstructured_request())
    assert response.attempt_count == 2
    assert len(calls) == 2
    assert calls[0] == pytest.approx(0.01)
    assert any("event=llm.attempt.started" in message for message in info_messages)
    assert any("event=llm.retry.pending" in message for message in debug_messages)


@pytest.mark.asyncio
async def test_client_attempt_timeout_is_not_reported_as_http_408():
    async def slow_transport(url, headers, payload, timeout):
        await asyncio.sleep(0.05)
        return _response({"label": "never", "score": 0})

    from utils.llm import CallableTransport

    client = LlmClient(
        _config(timeout_seconds=0.2, attempt_timeout_seconds=0.01, max_retries=0),
        transport=CallableTransport(slow_transport),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmTransientTransportError) as captured:
        await client.complete(_unstructured_request())
    error = captured.value
    assert error.code == "transient_transport_error"
    assert error.status_code is None
    assert error.transport_error_type == "client_attempt_timeout"
    assert error.transport_phase == "request"
    assert error.transport_exception_type == "TimeoutError"


@pytest.mark.asyncio
async def test_client_execution_deadline_is_classified_separately():
    async def slow_transport(url, headers, payload, timeout):
        await asyncio.sleep(0.05)
        return _response({"label": "never", "score": 0})

    from utils.llm import CallableTransport

    client = LlmClient(
        _config(timeout_seconds=0.01, attempt_timeout_seconds=0.2, max_retries=0),
        transport=CallableTransport(slow_transport),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmDeadlineExceededError) as captured:
        await client.complete(_unstructured_request())
    error = captured.value
    assert error.code == "deadline_exceeded"
    assert error.status_code is None
    assert error.transport_error_type == "client_execution_deadline"
    assert error.transport_phase == "request"
    assert error.transport_exception_type == "TimeoutError"


@pytest.mark.asyncio
async def test_initial_queue_wait_preserves_full_execution_budget():
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    calls = 0
    observed_timeouts = []

    async def controlled_transport(url, headers, payload, timeout):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_started.set()
            await release_first.wait()
        else:
            observed_timeouts.append(timeout)
            await asyncio.sleep(0.02)
        return _response({"label": "ok", "score": calls})

    from utils.llm import CallableTransport

    client = LlmClient(
        _config(
            timeout_seconds=1,
            queue_timeout_seconds=1,
            attempt_timeout_seconds=1,
            max_retries=0,
            max_concurrency=1,
        ),
        transport=CallableTransport(controlled_transport),
        environment={"TEST_LLM_KEY": "unit-secret"},
        limiter_registry=ProfileLimiterRegistry(),
    )
    first = asyncio.create_task(client.complete(_unstructured_request()))
    await first_started.wait()
    second = asyncio.create_task(client.complete(_unstructured_request(
        timeout_seconds=0.04,
        queue_timeout_seconds=1,
    )))
    await asyncio.sleep(0.06)
    release_first.set()

    first_response, second_response = await asyncio.gather(first, second)
    assert first_response.status == "success"
    assert second_response.status == "success"
    assert calls == 2
    assert observed_timeouts[0] == pytest.approx(0.04, abs=0.01)


@pytest.mark.asyncio
async def test_initial_queue_timeout_sends_no_provider_request_and_releases_waiter():
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    calls = 0

    async def controlled_transport(url, headers, payload, timeout):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_started.set()
            await release_first.wait()
        return _response({"label": "ok", "score": calls})

    from utils.llm import CallableTransport

    client = LlmClient(
        _config(
            timeout_seconds=1,
            queue_timeout_seconds=1,
            attempt_timeout_seconds=1,
            max_retries=0,
            max_concurrency=1,
        ),
        transport=CallableTransport(controlled_transport),
        environment={"TEST_LLM_KEY": "unit-secret"},
        limiter_registry=ProfileLimiterRegistry(),
    )
    first = asyncio.create_task(client.complete(_unstructured_request()))
    await first_started.wait()
    with pytest.raises(LlmDeadlineExceededError):
        await client.complete(_unstructured_request(
            timeout_seconds=1,
            queue_timeout_seconds=0.01,
        ))
    assert calls == 1

    release_first.set()
    await first
    third = await client.complete(_unstructured_request())
    assert third.status == "success"
    assert calls == 2


@pytest.mark.asyncio
async def test_queue_wait_cancellation_does_not_leak_limiter_slot():
    first_started = asyncio.Event()
    release_first = asyncio.Event()
    calls = 0

    async def controlled_transport(url, headers, payload, timeout):
        nonlocal calls
        calls += 1
        if calls == 1:
            first_started.set()
            await release_first.wait()
        return _response({"label": "ok", "score": calls})

    from utils.llm import CallableTransport

    client = LlmClient(
        _config(max_retries=0, max_concurrency=1),
        transport=CallableTransport(controlled_transport),
        environment={"TEST_LLM_KEY": "unit-secret"},
        limiter_registry=ProfileLimiterRegistry(),
    )
    first = asyncio.create_task(client.complete(_unstructured_request()))
    await first_started.wait()
    queued = asyncio.create_task(client.complete(_unstructured_request()))
    await asyncio.sleep(0.01)
    queued.cancel()
    with pytest.raises(LlmCancelledError):
        await queued

    release_first.set()
    await first
    final = await client.complete(_unstructured_request())
    assert final.status == "success"
    assert calls == 2


@pytest.mark.asyncio
async def test_invalid_request_queue_timeout_fails_before_provider_send():
    transport = ScriptedTransport([_response({"label": "ok", "score": 1})])
    client = LlmClient(
        _config(max_retries=0),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )

    for invalid_queue_timeout in ("invalid", 0, float("inf"), float("nan")):
        with pytest.raises(
            LlmConfigurationError,
            match="queue_timeout_seconds must be finite and positive",
        ):
            await client.complete(_unstructured_request(
                queue_timeout_seconds=invalid_queue_timeout,
            ))
    assert transport.calls == []


@pytest.mark.asyncio
async def test_response_parsing_cannot_return_success_after_execution_deadline(
    monkeypatch,
):
    transport = ScriptedTransport([_response({"label": "ok", "score": 1})])
    client = LlmClient(
        _config(
            timeout_seconds=0.01,
            attempt_timeout_seconds=1,
            max_retries=0,
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    original_parse = client._parse_and_validate

    def slow_parse(raw_content, schema):
        time.sleep(0.03)
        return original_parse(raw_content, schema)

    monkeypatch.setattr(client, "_parse_and_validate", slow_parse)

    with pytest.raises(LlmDeadlineExceededError):
        await client.complete(_request())
    assert len(transport.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw_content",
    (
        "not-json",
        json.dumps({"label": "missing-score"}),
    ),
)
async def test_response_parsing_failure_prefers_execution_deadline(
    monkeypatch,
    raw_content,
):
    transport = ScriptedTransport([{
        "choices": [{
            "message": {"content": raw_content},
            "finish_reason": "stop",
        }],
        "id": "provider-1",
    }])
    client = LlmClient(
        _config(
            timeout_seconds=0.01,
            attempt_timeout_seconds=1,
            max_retries=0,
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    original_parse = client._parse_and_validate

    def slow_parse(content, schema):
        time.sleep(0.03)
        return original_parse(content, schema)

    monkeypatch.setattr(client, "_parse_and_validate", slow_parse)

    with pytest.raises(LlmDeadlineExceededError):
        await client.complete(_request())
    assert len(transport.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exception_factory", "expected_type", "expected_phase", "expected_message"),
    [
        (lambda request: httpx.PoolTimeout("pool", request=request), "pool_timeout", "pool", "LLM provider request timed out"),
        (lambda request: httpx.ConnectTimeout("connect", request=request), "connect_timeout", "connect", "LLM provider request timed out"),
        (lambda request: httpx.ReadTimeout("read", request=request), "read_timeout", "read", "LLM provider request timed out"),
        (lambda request: httpx.WriteTimeout("write", request=request), "write_timeout", "write", "LLM provider request timed out"),
    ],
)
async def test_transport_timeout_classification(
    exception_factory, expected_type, expected_phase, expected_message
):
    request = httpx.Request("POST", "https://provider.example/v1/chat/completions")

    class Client:
        async def post(self, *args, **kwargs):
            raise exception_factory(request)

        async def aclose(self):
            return None

    transport = HttpxOpenAICompatibleTransport(client=Client())
    with pytest.raises(LlmTransientTransportError) as captured:
        await transport.send(
            "https://provider.example/v1/chat/completions", {}, {}, 1
        )
    error = captured.value
    assert str(error) == expected_message
    assert error.transport_error_type == expected_type
    assert error.transport_phase == expected_phase
    assert error.transport_exception_type == type(exception_factory(request)).__name__
    assert error.to_dict()["transport_error_type"] == expected_type


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("cause", "expected_type", "expected_phase"),
    [
        (socket.gaierror(-2, "dns detail"), "dns_failure", "connect"),
        (ssl.SSLError("tls detail"), "tls_error", "tls"),
        (ConnectionResetError("reset detail"), "connection_reset", "connect"),
    ],
)
async def test_transport_root_cause_classification(cause, expected_type, expected_phase):
    request = httpx.Request("POST", "https://provider.example/v1/chat/completions")

    class Client:
        async def post(self, *args, **kwargs):
            try:
                raise cause
            except BaseException as root:
                raise httpx.ConnectError("raw detail", request=request) from root

        async def aclose(self):
            return None

    transport = HttpxOpenAICompatibleTransport(client=Client())
    with pytest.raises(LlmTransientTransportError) as captured:
        await transport.send(
            "https://provider.example/v1/chat/completions", {}, {}, 1
        )
    assert captured.value.transport_error_type == expected_type
    assert captured.value.transport_phase == expected_phase
    assert "raw detail" not in str(captured.value)


@pytest.mark.asyncio
async def test_stream_transport_classifies_read_connection_reset():
    request = httpx.Request("POST", "https://provider.example/v1/chat/completions")

    class Response:
        status_code = 200
        headers = {}

        async def aiter_lines(self):
            try:
                raise ConnectionResetError("stream reset detail")
            except ConnectionResetError as root:
                raise httpx.ReadError("raw stream detail", request=request) from root
            yield ""

        async def aread(self):
            return b""

    class StreamContext:
        async def __aenter__(self):
            return Response()

        async def __aexit__(self, exc_type, exc, traceback):
            return None

    class Client:
        def stream(self, *args, **kwargs):
            return StreamContext()

        async def aclose(self):
            return None

    transport = HttpxOpenAICompatibleTransport(client=Client())
    with pytest.raises(LlmTransientTransportError) as captured:
        await transport.send(
            "https://provider.example/v1/chat/completions", {}, {"stream": True}, 1
        )
    assert captured.value.transport_error_type == "connection_reset"
    assert captured.value.transport_phase == "read"
    assert captured.value.transport_exception_type == "ReadError"


@pytest.mark.asyncio
async def test_transport_caps_tcp_connect_timeout_for_post_and_stream():
    from utils.llm.transport import DEFAULT_CONNECT_TIMEOUT_SECONDS

    observed: list[httpx.Timeout] = []

    class JsonResponse:
        status_code = 200
        headers = {"x-request-id": "req-timeout-1"}

        def json(self):
            return {"choices": [{"message": {"content": "ok"}}]}

    class StreamResponse:
        status_code = 200
        headers = {"x-request-id": "req-timeout-2"}

        async def aiter_lines(self):
            yield 'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}'
            yield ""
            yield "data: [DONE]"
            yield ""

        async def aread(self):
            return b""

    class StreamContext:
        async def __aenter__(self):
            return StreamResponse()

        async def __aexit__(self, exc_type, exc, traceback):
            return None

    class Client:
        async def post(self, *args, **kwargs):
            observed.append(kwargs["timeout"])
            return JsonResponse()

        def stream(self, *args, **kwargs):
            observed.append(kwargs["timeout"])
            return StreamContext()

        async def aclose(self):
            return None

    transport = HttpxOpenAICompatibleTransport(client=Client())
    await transport.send("https://provider.example/v1/chat/completions", {}, {}, 600.0)
    await transport.send(
        "https://provider.example/v1/chat/completions", {}, {"stream": True}, 900.0
    )
    await transport.send("https://provider.example/v1/chat/completions", {}, {}, 5.0)

    assert len(observed) == 3
    assert observed[0] == httpx.Timeout(
        600.0, connect=DEFAULT_CONNECT_TIMEOUT_SECONDS
    )
    assert observed[0].connect == DEFAULT_CONNECT_TIMEOUT_SECONDS == 20.0
    assert observed[0].read == 600.0
    assert observed[0].write == 600.0
    assert observed[0].pool == 600.0

    assert observed[1] == httpx.Timeout(
        900.0, connect=DEFAULT_CONNECT_TIMEOUT_SECONDS
    )
    assert observed[1].connect == 20.0
    assert observed[1].read == 900.0

    assert observed[2] == httpx.Timeout(5.0, connect=5.0)

    custom = HttpxOpenAICompatibleTransport(
        client=Client(), connect_timeout_seconds=12.5
    )
    await custom.send("https://provider.example/v1/chat/completions", {}, {}, 300.0)
    assert observed[3] == httpx.Timeout(300.0, connect=12.5)

    for bad in (0, -5, float("inf"), float("nan"), True):
        with pytest.raises(ValueError, match="connect_timeout_seconds"):
            HttpxOpenAICompatibleTransport(connect_timeout_seconds=bad)


@pytest.mark.asyncio
async def test_client_attempt_failure_exposes_transport_diagnostics():
    request = httpx.Request("POST", "https://provider.example/v1/chat/completions")

    class Client:
        async def post(self, *args, **kwargs):
            raise httpx.ReadTimeout("read detail", request=request)

        async def aclose(self):
            return None

    client = LlmClient(
        _config(max_retries=0),
        transport=HttpxOpenAICompatibleTransport(client=Client()),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmTransientTransportError) as captured:
        await client.complete(_unstructured_request())
    error = captured.value
    assert error.transport_error_type == "read_timeout"
    assert error.transport_phase == "read"
    assert error.transport_exception_type == "ReadTimeout"
    failures = []
    client._record_attempt_failure(failures, attempt_sequence=1, error=error)
    assert failures == [{
        "attempt_sequence": 1,
        "error_code": "transient_transport_error",
        "status_code": None,
        "transport_error_type": "read_timeout",
        "transport_phase": "read",
        "transport_exception_type": "ReadTimeout",
    }]


@pytest.mark.asyncio
async def test_non_json_http_errors_keep_status_for_classification():
    class Response:
        status_code = 401
        headers = {"x-request-id": "provider-auth-1"}

        def json(self):
            raise ValueError("html body")

    class Client:
        calls = 0

        async def post(self, *args, **kwargs):
            self.calls += 1
            return Response()

        async def aclose(self):
            return None

    transport = HttpxOpenAICompatibleTransport(client=Client())
    response = await transport.send("https://provider.example/v1/chat/completions", {}, {}, 1)
    assert response.status_code == 401
    assert response.data is None
    assert response.provider_request_id == "provider-auth-1"

    client_impl = Client()
    client = LlmClient(
        _config(max_retries=3),
        transport=HttpxOpenAICompatibleTransport(client=client_impl),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmAuthenticationError):
        await client.complete(_unstructured_request())
    assert client_impl.calls == 1


@pytest.mark.asyncio
async def test_streaming_transport_reassembles_json_and_usage():
    chunks = [
        'data: {"id":"stream-1","model":"test-model","choices":[{"delta":{"reasoning_content":"thinking"},"finish_reason":null}]}',
        "",
        'data: {"id":"stream-1","model":"test-model","choices":[{"delta":{"content":"{\\\"label\\\":\\\"ok\\\","},"finish_reason":null}]}',
        "",
        'data: {"id":"stream-1","model":"test-model","choices":[{"delta":{"content":"\\\"score\\\":1}"},"finish_reason":"stop"}]}',
        "",
        'data: {"id":"stream-1","model":"test-model","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}',
        "",
        "data: [DONE]",
        "",
    ]

    class Response:
        status_code = 200
        headers = {"x-request-id": "provider-stream-1"}

        async def aiter_lines(self):
            for line in chunks:
                yield line

        async def aread(self):
            return b""

        def json(self):
            raise AssertionError("successful stream must not use response.json()")

    class StreamContext:
        async def __aenter__(self):
            return Response()

        async def __aexit__(self, exc_type, exc, traceback):
            return None

    class Client:
        def __init__(self):
            self.calls = []

        def stream(self, method, url, **kwargs):
            self.calls.append({"method": method, "url": url, **kwargs})
            return StreamContext()

        async def aclose(self):
            return None

    client_impl = Client()
    client = LlmClient(
        _config(stream=True, stream_include_usage=True),
        transport=HttpxOpenAICompatibleTransport(client=client_impl),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    response = await client.complete(_request(idempotency_key="stable-stream-job"))

    assert response.data == {"label": "ok", "score": 1}
    assert response.provider_request_id == "provider-stream-1"
    assert response.usage is not None
    assert response.usage.total_tokens == 14
    assert client_impl.calls[0]["json"]["stream"] is True
    assert client_impl.calls[0]["json"]["stream_options"] == {"include_usage": True}
    stream_idempotency_key = client_impl.calls[0]["headers"]["Idempotency-Key"]
    assert stream_idempotency_key != "stable-stream-job"
    assert len(stream_idempotency_key) == 64


@pytest.mark.asyncio
async def test_url_normalization_and_disabled_fail_closed(monkeypatch):
    assert normalize_openai_url("https://pipio.io/v1", "/v1/chat/completions") == (
        "https://pipio.io/v1/chat/completions"
    )
    transport = ScriptedTransport([_response({"label": "x", "score": 1})])
    client = LlmClient(
        LlmConfig.from_mapping({"enabled": False, "profiles": {}}),
        transport=transport,
        environment={"TEST_LLM_KEY": "secret"},
    )
    with pytest.raises(LlmConfigurationError, match="disabled"):
        await client.complete(_request())
    assert transport.calls == []


@pytest.mark.asyncio
async def test_missing_key_fails_before_transport():
    transport = ScriptedTransport([_response({"label": "x", "score": 1})])
    client = LlmClient(_config(), transport=transport, environment={})
    with pytest.raises(LlmAuthenticationError):
        await client.complete(_request())
    assert transport.calls == []


@pytest.mark.asyncio
async def test_invalid_url_or_endpoint_fails_before_transport():
    for overrides in (
        {"base_url": "ftp://provider.example/v1"},
        {"endpoint": "v1/chat/completions"},
    ):
        transport = ScriptedTransport([])
        client = LlmClient(
            _config(**overrides),
            transport=transport,
            environment={"TEST_LLM_KEY": "unit-secret"},
        )
        with pytest.raises(LlmConfigurationError):
            await client.complete(_unstructured_request())
        assert transport.calls == []


@pytest.mark.asyncio
async def test_json_schema_success_metadata_redaction_and_hash_stability():
    transport = ScriptedTransport([_response({"label": "positive", "score": 0.8})] * 2)
    client = LlmClient(_config(), transport=transport, environment={"TEST_LLM_KEY": "unit-secret"})
    first = await client.complete(_request())
    second = await client.complete(_request(metadata={"trace": "different"}))
    assert first.data == {"label": "positive", "score": 0.8}
    assert first.request_hash == second.request_hash
    assert first.response_hash == second.response_hash
    assert transport.calls[0]["url"] == "https://provider.example/v1/chat/completions"
    assert transport.calls[0]["payload"]["response_format"]["type"] == "json_schema"
    assert transport.calls[0]["headers"]["Authorization"] == "Bearer unit-secret"
    assert "instrument" not in json.dumps(transport.calls[0]["payload"])
    assert first.usage is None
    assert "provider_usage_missing" in first.warnings


@pytest.mark.asyncio
async def test_json_object_schema_failure_repairs_once():
    transport = ScriptedTransport(
        [
            _response({"label": "bad", "score": "not-a-number"}),
            _response({"label": "fixed", "score": 0.5}),
        ]
    )
    client = LlmClient(
        _config(
            structured_output_mode="json_object", supported_structured_output_modes=["json_object"]
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    result = await client.complete(_request())
    assert result.data["label"] == "fixed"
    assert result.attempt_count == 2
    repair_payload = transport.calls[1]["payload"]
    assert repair_payload["response_format"] == {"type": "json_object"}
    assert [item["role"] for item in repair_payload["messages"]][-1] == "user"
    assert not any(
        item["role"] == "system"
        for item in repair_payload["messages"][2:]
    )
    correction = json.loads(repair_payload["messages"][-1]["content"])
    assert correction["request_kind"] == "schema_repair"
    assert '"score": "not-a-number"' in correction["prior_response"]
    assert correction["validation_error"] == "schema validation failed at score (type)"


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['json', 'schema'])
@pytest.mark.parametrize('feedback,retries', [(True, 1), (False, 1), (True, 0)])
async def test_opted_in_validation_feedback_uses_only_already_allowed_retry(kind, feedback, retries):
    from utils.llm.errors import LlmResponseParseError

    bad = _response({'label':'bad'}) if kind == 'schema' else _response(None, choices=[{
        'message': {'content': '{"label":"unfinished"'}, 'finish_reason': 'stop'}])
    transport = ScriptedTransport([bad, _response({'label':'fixed','score':1})])
    client = LlmClient(_config(max_schema_repair_attempts=0, max_retries=retries),
        transport=transport, environment={'TEST_LLM_KEY':'unit-secret'})
    try:
        request = _request(metadata={'validation_feedback_on_retry':feedback})
        if not retries:
            with pytest.raises((LlmResponseParseError,LlmSchemaValidationError)):
                await client.complete(request)
            assert len(transport.calls)==1
        else:
            result=await client.complete(request)
            assert result.attempt_count==2 and len(transport.calls)==2
            before=transport.calls[0]['payload']; after=transport.calls[1]['payload']
            if feedback:
                correction=json.loads(after['messages'][-1]['content'])
                assert correction['request_kind']=='schema_repair' and correction['prior_response']
                assert ('line 1 column' in correction['validation_error']) if kind=='json' else ('score' in correction['validation_error'])
                assert after['max_tokens']==before['max_tokens'] if 'max_tokens' in before else True
            else:
                assert after==before
    finally:
        await client.close()


def test_json_repair_explains_terminal_brace_but_never_accepts_it_locally():
    from utils.llm.errors import LlmResponseParseError

    raw = '{"label":"same source value","score":1'
    payload = {"messages": [{"role": "user", "content": "source"}], "max_tokens": 200}
    error = LlmResponseParseError("invalid JSON")
    repaired = LlmClient._repair_payload(payload, error, raw_content=raw)
    correction = json.loads(repaired["messages"][-1]["content"])
    assert correction["json_error"]["at_end_of_response"] is True
    assert "terminal object brace" in correction["syntax_hint"]
    assert "ENTIRE corrected object" in correction["syntax_hint"]
    assert correction["prior_response"] == raw
    assert payload["messages"] == [{"role": "user", "content": "source"}]
    assert repaired["max_tokens"] == payload["max_tokens"]
    with pytest.raises(LlmResponseParseError):
        LlmClient._parse_and_validate(raw, SCHEMA)
    different = LlmClient._repair_payload(payload, error, raw_content='{"label": "unfinished')
    assert "syntax_hint" not in json.loads(different["messages"][-1]["content"])


@pytest.mark.asyncio
async def test_output_limit_invalid_json_is_typed_truncation_after_bounded_repair():
    truncated = {
        "choices": [
            {
                "message": {"content": '{"label":"partial"'},
                "finish_reason": "length",
            }
        ],
        "usage": {
            "prompt_tokens": 10,
            "completion_tokens": 20,
            "total_tokens": 30,
        },
        "id": "provider-truncated",
    }
    transport = ScriptedTransport([truncated, truncated])
    client = LlmClient(
        _config(
            structured_output_mode="json_object",
            supported_structured_output_modes=["json_object"],
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )

    with pytest.raises(LlmResponseTruncatedError) as exc_info:
        await client.complete(_request(max_output_tokens=20))

    assert len(transport.calls) == 2
    error = exc_info.value
    assert error.finish_reason == "length"
    assert error.requested_output_tokens == 20
    assert error.observed_output_tokens == 20
    assert error.attempt_count == 2


@pytest.mark.asyncio
async def test_prompt_only_allowed_still_runs_local_schema_validation():
    transport = ScriptedTransport([_response({"label": "ok", "score": 0.7})])
    client = LlmClient(
        _config(
            structured_output_mode="prompt_only",
            supported_structured_output_modes=["prompt_only"],
            allow_prompt_only=True,
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    response = await client.complete(_request())
    assert response.structured_output_mode == "prompt_only"
    assert "response_format" not in transport.calls[0]["payload"]
    assert "Return only valid JSON" in transport.calls[0]["payload"]["messages"][0]["content"]


@pytest.mark.asyncio
async def test_repair_failure_remains_fail_closed():
    invalid = _response({"label": "bad", "score": "wrong-type"})
    transport = ScriptedTransport([invalid, invalid])
    client = LlmClient(
        _config(
            structured_output_mode="json_object",
            supported_structured_output_modes=["json_object"],
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmSchemaValidationError):
        await client.complete(_request())
    assert len(transport.calls) == 2


@pytest.mark.asyncio
async def test_schema_repair_provider_failure_preserves_terminal_provider_error():
    transport = ScriptedTransport(
        [
            _response({"label": "bad", "score": "wrong-type"}),
            {"status_code": 400, "data": {"error": {"message": "invalid repair"}}},
        ]
    )
    client = LlmClient(
        _config(
            structured_output_mode="json_object",
            supported_structured_output_modes=["json_object"],
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )

    with pytest.raises(LlmProviderError):
        await client.complete(_request())

    assert len(transport.calls) == 2
    repair_messages = transport.calls[1]["payload"]["messages"]
    assert repair_messages[-1]["role"] == "user"


@pytest.mark.asyncio
async def test_array_and_nested_optional_schemas_do_not_leak_state():
    array_schema = {
        "type": "array",
        "items": {"type": "integer"},
    }
    nested_schema = {
        "type": "object",
        "required": ["entity"],
        "properties": {
            "entity": {
                "type": "object",
                "required": ["name"],
                "properties": {
                    "name": {"type": "string"},
                    "description": {"type": ["string", "null"]},
                },
            }
        },
    }
    transport = ScriptedTransport(
        [
            _response([1, 2, 3]),
            _response({"entity": {"name": "example"}}),
        ]
    )
    client = LlmClient(
        _config(),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    array_response, nested_response = await asyncio.gather(
        client.complete(
            _request(
                response_schema=array_schema,
                schema_name="integer_array",
                schema_version="array.v1",
            )
        ),
        client.complete(
            _request(
                response_schema=nested_schema,
                schema_name="nested_entity",
                schema_version="nested.v1",
            )
        ),
    )
    assert array_response.data == [1, 2, 3]
    assert array_response.schema_name == "integer_array"
    assert nested_response.data == {"entity": {"name": "example"}}
    assert nested_response.schema_name == "nested_entity"


@pytest.mark.asyncio
async def test_auth_error_is_not_retried():
    transport = ScriptedTransport([{"status_code": 401, "data": {"error": "hidden"}}])
    client = LlmClient(_config(), transport=transport, environment={"TEST_LLM_KEY": "unit-secret"})
    with pytest.raises(LlmAuthenticationError):
        await client.complete(_unstructured_request())
    assert len(transport.calls) == 1


@pytest.mark.asyncio
async def test_rate_limit_retries_with_bounded_attempts():
    transport = ScriptedTransport(
        [
            {"status_code": 429, "headers": {"retry-after": "0"}, "data": {}},
            _response({"label": "ok", "score": 1}),
        ]
    )
    client = LlmClient(_config(), transport=transport, environment={"TEST_LLM_KEY": "unit-secret"})
    result = await client.complete(_unstructured_request())
    assert result.attempt_count == 2


@pytest.mark.asyncio
async def test_prompt_only_requires_explicit_permission_and_untrusted_safety_instruction():
    client = LlmClient(
        _config(
            structured_output_mode="prompt_only", supported_structured_output_modes=["prompt_only"]
        ),
        transport=ScriptedTransport([]),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmConfigurationError, match="prompt_only"):
        client._select_output_mode(client.config.profiles["test"], {"type": "object"})

    client = LlmClient(
        _config(),
        transport=ScriptedTransport([_response({"label": "x", "score": 1})]),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmConfigurationError, match="safety instruction"):
        await client.complete(_unstructured_request(content_is_untrusted=True))


@pytest.mark.asyncio
async def test_shared_concurrency_limit_is_enforced():
    active = 0
    maximum = 0

    async def callback(url, headers, payload, timeout):
        nonlocal active, maximum
        active += 1
        maximum = max(maximum, active)
        await asyncio.sleep(0.01)
        active -= 1
        return _response({"label": "x", "score": 1})

    from utils.llm.transport import CallableTransport

    client = LlmClient(
        _config(max_concurrency=1),
        transport=CallableTransport(callback),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    await asyncio.gather(
        client.complete(_unstructured_request()),
        client.complete(_unstructured_request()),
    )
    assert maximum == 1


@pytest.mark.asyncio
async def test_error_logs_do_not_expose_api_key(caplog):
    transport = ScriptedTransport([{"status_code": 401, "data": {"error": "secret"}}])
    client = LlmClient(
        _config(),
        transport=transport,
        environment={"TEST_LLM_KEY": "do-not-log-this-key"},
    )
    with pytest.raises(LlmAuthenticationError):
        await client.complete(_unstructured_request())
    assert "do-not-log-this-key" not in caplog.text
    assert "Authorization" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "error_type"),
    [
        (400, LlmProviderError),
        (401, LlmAuthenticationError),
        (403, LlmAuthenticationError),
        (404, LlmProviderError),
    ],
)
async def test_non_retryable_http_statuses_make_one_call(status_code, error_type):
    transport = ScriptedTransport([{"status_code": status_code, "data": {}}])
    client = LlmClient(
        _config(max_retries=3),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(error_type):
        await client.complete(_unstructured_request())
    assert len(transport.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [500, 502, 503, 504, 520, 521, 522, 523, 524])
async def test_retryable_provider_status_then_success_and_idempotency_header(status_code):
    transport = ScriptedTransport(
        [
            {"status_code": status_code, "data": {}},
            _response({"label": "ok", "score": 1}),
        ]
    )
    client = LlmClient(
        _config(),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    response = await client.complete(_unstructured_request(idempotency_key="stable-job-1"))
    assert response.attempt_count == 2
    assert all(call["headers"]["Idempotency-Key"] == "stable-job-1" for call in transport.calls)


@pytest.mark.asyncio
async def test_transport_error_retries_and_missing_optional_fields_warn():
    transport = ScriptedTransport(
        [
            LlmTransientTransportError("temporary connection failure"),
            {"choices": [{"message": {"content": "analysis"}}]},
        ]
    )
    client = LlmClient(
        _config(),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    first = await client.complete(_unstructured_request(metadata={"trace": "one"}))
    assert first.attempt_count == 2
    assert first.usage is None
    assert set(first.warnings) == {
        "provider_usage_missing",
        "provider_request_id_missing",
        "finish_reason_missing",
    }

    transport = ScriptedTransport([{"choices": [{"message": {"content": "analysis"}}]}])
    client = LlmClient(
        _config(),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    second = await client.complete(_unstructured_request(metadata={"trace": "two"}))
    assert first.request_hash == second.request_hash


@pytest.mark.asyncio
async def test_deadline_and_cancellation_are_classified():
    async def slow_transport(url, headers, payload, timeout):
        await asyncio.sleep(1)
        return _response({"label": "late", "score": 0})

    from utils.llm import CallableTransport

    client = LlmClient(
        _config(timeout_seconds=0.01, max_retries=0),
        transport=CallableTransport(slow_transport),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    with pytest.raises(LlmDeadlineExceededError):
        await client.complete(_unstructured_request(timeout_seconds=0.01))

    client = LlmClient(
        _config(timeout_seconds=2, max_retries=0),
        transport=CallableTransport(slow_transport),
        environment={"TEST_LLM_KEY": "unit-secret"},
    )
    task = asyncio.create_task(client.complete(_unstructured_request()))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(LlmCancelledError):
        await task


@pytest.mark.asyncio
async def test_profile_rate_limiter_uses_injected_clock():
    now = [0.0]

    async def advance(seconds):
        now[0] += seconds

    limiter = ProfileLimiter(
        max_concurrency=1,
        requests_per_minute=1,
        clock=lambda: now[0],
        sleeper=advance,
        window_seconds=60,
    )
    await limiter.acquire(deadline=120)
    limiter.release()
    await limiter.acquire(deadline=120)
    limiter.release()
    assert now[0] == 60


@pytest.mark.asyncio
async def test_business_rpm_override_can_only_tighten_parent_limits():
    transport = ScriptedTransport([_response({"label": "ok", "score": 1})])
    client = LlmClient(
        _config(requests_per_minute=20),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )

    response = await client.complete(_request(requests_per_minute=10))
    assert response.status == "success"
    assert "requests_per_minute" not in transport.calls[0]["payload"]

    with pytest.raises(
        LlmConfigurationError,
        match="requests_per_minute override exceeds inherited",
    ):
        await client.complete(_request(requests_per_minute=21))
    assert len(transport.calls) == 1

    with pytest.raises(
        LlmConfigurationError,
        match="requests_per_minute override must not be negative",
    ):
        await client.complete(_request(requests_per_minute=-1))
    assert len(transport.calls) == 1

    with pytest.raises(
        LlmConfigurationError,
        match="requests_per_minute override must be an integer",
    ):
        await client.complete(_request(requests_per_minute=0.5))
    assert len(transport.calls) == 1


@pytest.mark.asyncio
async def test_business_rate_limit_scope_is_shared_across_workloads():
    registry = ProfileLimiterRegistry()
    transport = ScriptedTransport([
        _response({"label": "one", "score": 1}),
        _response({"label": "two", "score": 1}),
    ])
    client = LlmClient(
        _config(),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
        limiter_registry=registry,
    )

    await client.complete(_request(
        requests_per_minute=10,
        rate_limit_scope="shared-business",
        metadata={"workload": "extract"},
    ))
    await client.complete(_request(
        requests_per_minute=10,
        rate_limit_scope="shared-business",
        metadata={"workload": "verify"},
    ))

    scope = "business:openai_compatible:TEST_LLM_KEY:shared-business"
    assert list(registry._shared_limiters) == [scope]
    concurrency, rpm, _ = registry._shared_limiters[scope]
    assert (concurrency, rpm) == (1_000_000, 10)

    with pytest.raises(
        LlmConfigurationError,
        match="conflicting shared limiter configuration",
    ):
        await client.complete(_request(
            requests_per_minute=11,
            rate_limit_scope="shared-business",
            metadata={"workload": "verify"},
        ))
    assert len(transport.calls) == 2


@pytest.mark.asyncio
async def test_profile_min_output_tokens_and_disable_thinking_apply_to_payload():
    transport = ScriptedTransport([
        _response({"label": "ok", "score": 1}),
        _response({"label": "ok2", "score": 1}),
    ])
    client = LlmClient(
        _config(
            min_output_tokens=32768,
            disable_thinking=True,
            max_output_tokens_field="max_completion_tokens",
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )

    await client.complete(_request(max_output_tokens=2500))
    assert transport.calls[0]["payload"]["max_completion_tokens"] == 32768
    assert transport.calls[0]["payload"]["thinking"] == {"type": "disabled"}

    await client.complete(_request(max_output_tokens=40000))
    assert transport.calls[1]["payload"]["max_completion_tokens"] == 40000


@pytest.mark.asyncio
async def test_truncated_retry_sends_clean_base_payload_without_schema_repair_bloat():
    truncated = {
        "choices": [{"message": {"content": '{"label": "cut'}, "finish_reason": "length"}],
        "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
        "id": "provider-truncated-1",
    }
    transport = ScriptedTransport([
        truncated,
        _response({"label": "recovered", "score": 1}),
    ])
    client = LlmClient(
        _config(
            structured_output_mode="json_object",
            supported_structured_output_modes=["json_object"],
            max_retries=1,
            max_schema_repair_attempts=1,
        ),
        transport=transport,
        environment={"TEST_LLM_KEY": "unit-secret"},
    )

    response = await client.complete(_request(max_output_tokens=20))
    assert response.data == {"label": "recovered", "score": 1}
    assert len(transport.calls) == 2
    # Second attempt must resend the clean base payload, not append schema_repair.
    assert transport.calls[1]["payload"]["messages"] == transport.calls[0]["payload"]["messages"]
