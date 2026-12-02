"""Synthetic streams. They do not replay a company reading or a live model."""

import asyncio

import pytest

from tests.unit.test_utils.test_llm_gateway import _config, _request, _response
from tests.unit.test_utils.test_llm_physical_budget import _budget, _client
from utils.llm.errors import (
    LlmResponseParseError,
    LlmResponseTruncatedError,
    LlmSchemaValidationError,
    LlmTransientTransportError,
)
from utils.llm.testing import ScriptedTransport
from utils.llm.transport import HttpxOpenAICompatibleTransport, _collect_openai_stream


def _sse(*payloads: str) -> list[str]:
    lines = []
    for payload in payloads:
        lines.extend((f"data: {payload}", ""))
    return lines


async def _collect(lines: list[str]):
    async def iterator():
        for line in lines:
            yield line

    return await _collect_openai_stream(
        iterator(), provider_request_id="provider-test", started=0
    )


def _complete(data):
    budget = _budget()
    client = _client(
        ScriptedTransport([{"status_code": 200, "data": data, "id": "provider-test"}]),
        budget,
        _config(max_retries=0, max_schema_repair_attempts=0),
    )
    try:
        asyncio.run(client.complete(_request(max_output_tokens=1000)))
    except Exception as exc:
        return exc, budget.snapshot()
    return None, budget.snapshot()


def test_length_with_empty_content_keeps_finish_usage_and_stream_summary():
    data = asyncio.run(_collect(_sse(
        '{"id":"s1","model":"deepseek-flash","choices":[{"delta":{},"finish_reason":"length"}]}',
        '{"id":"s1","choices":[],"usage":{"prompt_tokens":1137,"completion_tokens":1000,"total_tokens":2137}}',
        "[DONE]",
    )))
    summary = data["stream_summary"]
    assert summary["finish_reason"] == "length"
    assert summary["content_chars"] == 0
    assert summary["done"] is True
    assert summary["usage_present"] is True
    error, ledger = _complete(data)
    assert isinstance(error, LlmResponseTruncatedError)
    assert error.finish_reason == "length"
    assert error.stream_summary["event_count"] == 2
    attempt = ledger["attempts"][0]
    assert attempt["charged_tokens"] == 2137
    assert attempt["finish_reason"] == "length"
    assert attempt["error_code"] == "response_truncated"
    assert attempt["usage"]["output_tokens"] == 1000


def test_stop_with_empty_content_stays_a_parse_failure():
    data = asyncio.run(_collect(_sse(
        '{"id":"s2","choices":[{"delta":{"content":""},"finish_reason":"stop"}]}',
        "[DONE]",
    )))
    error, ledger = _complete(data)
    assert isinstance(error, LlmResponseParseError)
    assert not isinstance(error, LlmResponseTruncatedError)
    assert error.finish_reason == "stop"
    assert "content is empty" in error.message
    assert ledger["attempts"][0]["charged_tokens"] != 0 or ledger["attempts"][0]["usage_status"] == "unknown_reserved"
    assert ledger["attempts"][0]["error_code"] == "response_parse_error"
    assert ledger["attempts"][0]["finish_reason"] == "stop"


def test_content_fragments_ignore_reasoning_and_keep_the_answer():
    data = asyncio.run(_collect(_sse(
        '{"id":"s3","choices":[{"delta":{"reasoning_content":"draft the answer"},"finish_reason":null}]}',
        '{"id":"s3","choices":[{"delta":{"content":"{\\"label\\":\\"ok\\","},"finish_reason":null}]}',
        '{"id":"s3","choices":[{"delta":{"content":"\\"score\\":1}"},"finish_reason":"stop"}]}',
        '{"id":"s3","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}',
        "[DONE]",
    )))
    assert data["choices"][0]["message"]["content"] == '{"label":"ok","score":1}'
    assert "draft" not in data["choices"][0]["message"]["content"]
    assert data["stream_summary"]["reasoning_present"] is True
    assert data["stream_summary"]["content_fragments"] == 2
    error, _ledger = _complete(data)
    assert error is None


def test_reasoning_only_is_not_accepted_as_the_answer():
    data = asyncio.run(_collect(_sse(
        '{"id":"s4","choices":[{"delta":{"reasoning_content":"only thinking"},"finish_reason":"stop"}]}',
        "[DONE]",
    )))
    assert data["choices"][0]["message"]["content"] == ""
    assert data["stream_summary"]["reasoning_present"] is True
    assert data["stream_summary"]["content_chars"] == 0
    error, ledger = _complete(data)
    assert isinstance(error, LlmResponseParseError)
    assert "reasoning is not the answer" in error.message
    assert ledger["attempts"][0]["stream_summary"]["reasoning_chars"] == len("only thinking")


def test_missing_finish_and_trailing_usage_stay_visible():
    data = asyncio.run(_collect(_sse(
        '{"id":"s5","choices":[{"delta":{"content":""}}]}',
        '{"id":"s5","choices":[],"usage":{"prompt_tokens":4,"completion_tokens":0,"total_tokens":4}}',
        "[DONE]",
    )))
    assert data["stream_summary"]["finish_reason"] is None
    assert data["stream_summary"]["usage_present"] is True
    error, ledger = _complete(data)
    assert isinstance(error, LlmResponseParseError)
    assert error.finish_reason is None
    assert "finish_reason is missing" in error.message
    assert ledger["attempts"][0]["usage"]["total_tokens"] == 4
    assert "finish_reason" not in ledger["attempts"][0]


def test_invalid_sse_json_keeps_the_events_already_seen():
    with pytest.raises(LlmResponseParseError, match="invalid streaming JSON") as caught:
        asyncio.run(_collect(_sse(
            '{"id":"s6","choices":[{"delta":{"content":"{"},"finish_reason":null}]}',
            "not-json",
        )))
    assert caught.value.stream_summary["event_count"] == 1
    assert caught.value.stream_summary["done"] is False


def test_bad_json_and_schema_failure_keep_finish_without_clearing_the_ledger():
    bad_json = _response("not-json", usage={"prompt_tokens":2, "completion_tokens":1, "total_tokens":3})
    bad_json["choices"][0]["message"]["content"] = "not-json"
    bad_json["choices"][0]["finish_reason"] = "stop"
    error, ledger = _complete(bad_json)
    assert isinstance(error, LlmResponseParseError)
    assert error.finish_reason == "stop"
    assert ledger["attempts"][0]["charged_tokens"] == 3
    assert ledger["attempts"][0]["error_code"] == "response_parse_error"

    schema_fail = _response({"label": "ok"}, usage={"prompt_tokens":2, "completion_tokens":1, "total_tokens":3})
    error, ledger = _complete(schema_fail)
    assert isinstance(error, LlmSchemaValidationError)
    assert error.finish_reason == "stop"
    assert ledger["attempts"][0]["charged_tokens"] == 3
    assert ledger["attempts"][0]["error_code"] == "schema_validation_error"


def test_incomplete_reasoning_stream_without_done_is_transient_not_schema_repair():
    with pytest.raises(LlmTransientTransportError) as caught:
        asyncio.run(_collect(_sse(
            '{"id":"s7","model":"deepseek-v4-flash","choices":[{"delta":{"reasoning_content":"step 1"},"finish_reason":null}]}',
            '{"id":"s7","model":"deepseek-v4-flash","choices":[{"delta":{"reasoning_content":" step 2"},"finish_reason":null}]}',
        )))
    err = caught.value
    assert err.code == "transient_transport_error"
    assert err.transport_error_type == "incomplete_stream"
    assert err.transport_phase == "stream"
    assert err.stream_summary is not None
    assert err.stream_summary["event_count"] == 2
    assert err.stream_summary["reasoning_present"] is True
    assert err.stream_summary["reasoning_chars"] == len("step 1 step 2")
    assert err.stream_summary["content_chars"] == 0
    assert err.stream_summary["done"] is False
    assert err.stream_summary["finish_reason"] is None

    class _IncompleteStreamTransport:
        def __init__(self) -> None:
            self.calls = 0

        async def send(self, url, headers, payload, timeout_seconds):
            self.calls += 1
            raise LlmTransientTransportError(
                "LLM provider closed stream before completion without answer content",
                transport_error_type="incomplete_stream",
                transport_phase="stream",
                stream_summary=err.stream_summary,
            )

        async def close(self) -> None:
            return None

    budget = _budget()
    transport = _IncompleteStreamTransport()
    client = _client(
        transport,
        budget,
        _config(max_retries=0, max_schema_repair_attempts=1),
    )
    with pytest.raises(LlmTransientTransportError) as client_err:
        asyncio.run(client.complete(_request(max_output_tokens=1000)))
    # Must NOT invoke schema_repair on incomplete_stream.
    assert transport.calls == 1
    assert client_err.value.transport_error_type == "incomplete_stream"
    ledger = budget.snapshot()
    assert ledger["attempts"][0]["status"] == "failed_or_cancelled"
    assert ledger["attempts"][0]["stream_summary"]["reasoning_chars"] == len("step 1 step 2")


def test_stream_abort_records_progress_summary_on_timeout():
    class _StallingStreamResponse:
        status_code = 200
        headers = {"x-request-id": "req-stall-1"}

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def aiter_lines(self):
            yield 'data: {"id":"s8","choices":[{"delta":{"reasoning_content":"thinking hard"},"finish_reason":null}]}'
            yield ""
            yield 'data: {"id":"s8","choices":[{"delta":{"reasoning_content":" still going"},"finish_reason":null}]}'
            yield ""
            await asyncio.sleep(5)

    class _FakeHttpxClient:
        def stream(self, method, url, headers=None, json=None, timeout=None):
            return _StallingStreamResponse()

        async def aclose(self):
            return None

    budget = _budget()
    transport = HttpxOpenAICompatibleTransport(client=_FakeHttpxClient())
    cfg = _config(
        timeout_seconds=1.0,
        attempt_timeout_seconds=0.05,
        max_retries=0,
        max_schema_repair_attempts=0,
    )
    object.__setattr__(next(iter(cfg.profiles.values())), "stream", True)
    client = _client(transport, budget, cfg)

    with pytest.raises(LlmTransientTransportError) as caught:
        asyncio.run(client.complete(_request(max_output_tokens=1000)))

    summary = caught.value.stream_summary
    assert summary is not None
    assert summary["aborted"] is True
    assert summary["event_count"] == 2
    assert summary["reasoning_chars"] == len("thinking hard still going")
    assert summary["content_chars"] == 0
    assert summary["stream_opened_ms"] is not None
    assert summary["first_event_ms"] is not None
    assert summary["last_event_idle_ms"] is not None
    ledger_summary = budget.snapshot()["attempts"][0]["stream_summary"]
    assert ledger_summary["aborted"] is True
    assert ledger_summary["event_count"] == 2


def test_stream_abort_propagates_through_receipt_transport_wrapper():
    """Verify ContextVar stream summary crosses opaque transport wrappers
    (such as company_profile._TaskReceiptTransport) without wrapper hooks."""

    class _StallingStreamResponse:
        status_code = 200
        headers = {"x-request-id": "req-wrap-1"}

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def aiter_lines(self):
            yield 'data: {"id":"s9","choices":[{"delta":{"reasoning_content":"deep review"},"finish_reason":null}]}'
            yield ""
            await asyncio.sleep(5)

    class _FakeHttpxClient:
        def stream(self, method, url, headers=None, json=None, timeout=None):
            return _StallingStreamResponse()

        async def aclose(self):
            return None

    class _OpaqueReceiptWrapper:
        def __init__(self, delegate) -> None:
            self.delegate = delegate

        async def send(self, url, headers, payload, timeout_seconds):
            return await self.delegate.send(url, headers, payload, timeout_seconds)

        async def close(self) -> None:
            await self.delegate.close()

    budget = _budget()
    inner = HttpxOpenAICompatibleTransport(client=_FakeHttpxClient())
    wrapped = _OpaqueReceiptWrapper(inner)
    cfg = _config(
        timeout_seconds=1.0,
        attempt_timeout_seconds=0.05,
        max_retries=0,
        max_schema_repair_attempts=0,
    )
    object.__setattr__(next(iter(cfg.profiles.values())), "stream", True)
    client = _client(wrapped, budget, cfg)

    with pytest.raises(LlmTransientTransportError) as caught:
        asyncio.run(client.complete(_request(max_output_tokens=1000)))

    summary = caught.value.stream_summary
    assert summary is not None
    assert summary["aborted"] is True
    assert summary["event_count"] == 1
    assert summary["reasoning_chars"] == len("deep review")
    assert budget.snapshot()["attempts"][0]["stream_summary"]["aborted"] is True


def test_incomplete_mid_content_stream_without_done_is_transient_not_schema_repair():
    with pytest.raises(LlmTransientTransportError) as caught:
        asyncio.run(_collect(_sse(
            '{"id":"s10","model":"deepseek-v4-flash","choices":[{"delta":{"content":"{\\"label\\":\\"par"},"finish_reason":null}]}',
        )))
    err = caught.value
    assert err.code == "transient_transport_error"
    assert err.transport_error_type == "incomplete_stream"
    assert err.stream_summary is not None
    assert err.stream_summary["content_chars"] == len('{"label":"par')
    assert err.stream_summary["done"] is False
    assert err.stream_summary["finish_reason"] is None
