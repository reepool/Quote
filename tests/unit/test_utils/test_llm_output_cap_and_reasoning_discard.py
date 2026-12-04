"""Unit tests for gateway ephemeral reasoning discard, output-token caps, and cap-aware truncation recovery."""

from __future__ import annotations

import asyncio
from decimal import Decimal
import json
import time

import httpx
import pytest

from utils.llm.budget import (
    DEVELOPMENT_UNPRICED_BILLING,
    WORKPAPER_DEVELOPMENT_MAX_OUTPUT_TOKENS,
    LlmRunBudget,
)
from utils.llm.client import LlmClient, extract_message_content
from utils.llm.errors import LlmResponseParseError, LlmResponseTruncatedError
from utils.llm.models import LlmConfig, LlmMessage, LlmProfile, LlmRequest
from utils.llm.transport import (
    CallableTransport,
    HttpxOpenAICompatibleTransport,
    TransportResponse,
    _collect_openai_stream,
    strip_reasoning_fields,
)


def _base_config_dict(
    *,
    primary_cap: int = 65536,
    primary_min: int = 32768,
    primary_retries: int = 2,
    secondary_cap: int = 65536,
    secondary_min: int = 32768,
    secondary_retries: int = 1,
) -> dict:
    return {
        "enabled": True,
        "provider_resources": {
            "primary_res": {
                "provider": "openai_compatible",
                "hard_max_concurrency": 10,
                "default_bulk_concurrency": 8,
                "reserved_concurrency": 2,
                "requests_per_minute": 60,
            },
            "secondary_res": {
                "provider": "openai_compatible",
                "hard_max_concurrency": 10,
                "default_bulk_concurrency": 8,
                "reserved_concurrency": 2,
                "requests_per_minute": 60,
            },
        },
        "pools": {
            "test_pool": {
                "enabled": True,
                "total_concurrency": 10,
                "queue_size": 50,
                "strategy": "weighted_fair",
                "borrow_idle_capacity": True,
                "members": [
                    {
                        "source_label": "primary:model",
                        "weight": 10,
                        "profiles": {"extract": "extract__primary"},
                    },
                    {
                        "source_label": "secondary:model",
                        "weight": 1,
                        "fallback_only": True,
                        "profiles": {"extract": "extract__secondary"},
                    },
                ],
                "failover": {
                    "enabled": True,
                    "max_hops": 1,
                    "failure_threshold": 3,
                    "open_seconds": 60,
                    "half_open_max_probes": 1,
                    "min_attempt_seconds": 5,
                    "allow_auth_failover": False,
                    "on": ["response_truncated", "transient_transport_error"],
                },
            }
        },
        "routes": {
            "extract": {
                "pool": "test_pool",
                "required_structured_output_modes": ["json_object"],
                "revision": "v1",
            }
        },
        "profiles": {
            "extract__primary": {
                "enabled": True,
                "provider": "openai_compatible",
                "provider_resource": "primary_res",
                "source_label": "primary:model",
                "base_url": "https://primary.example.com",
                "endpoint": "/v1/chat/completions",
                "api_key_env": "TEST_PRIMARY_KEY",
                "model": "primary-model",
                "structured_output_mode": "json_object",
                "supported_structured_output_modes": ["json_object"],
                "timeout_seconds": 120,
                "queue_timeout_seconds": 30,
                "attempt_timeout_seconds": 60,
                "max_retries": primary_retries,
                "max_schema_repair_attempts": 1,
                "max_concurrency": 5,
                "requests_per_minute": 0,
                "max_output_tokens_field": "max_completion_tokens",
                "min_output_tokens": primary_min,
                "max_output_tokens_cap": primary_cap,
                "stream": False,
                "stream_include_usage": True,
                "reasoning_effort": "high",
                "retry_backoff_seconds": 0.0,
                "retry_jitter_ratio": 0.0,
            },
            "extract__secondary": {
                "enabled": True,
                "provider": "openai_compatible",
                "provider_resource": "secondary_res",
                "source_label": "secondary:model",
                "base_url": "https://secondary.example.com",
                "endpoint": "/v1/chat/completions",
                "api_key_env": "TEST_SECONDARY_KEY",
                "model": "secondary-model",
                "structured_output_mode": "json_object",
                "supported_structured_output_modes": ["json_object"],
                "timeout_seconds": 120,
                "queue_timeout_seconds": 30,
                "attempt_timeout_seconds": 60,
                "max_retries": secondary_retries,
                "max_schema_repair_attempts": 1,
                "max_concurrency": 5,
                "requests_per_minute": 0,
                "max_output_tokens_field": "max_completion_tokens",
                "min_output_tokens": secondary_min,
                "max_output_tokens_cap": secondary_cap,
                "stream": False,
                "stream_include_usage": True,
                "reasoning_effort": "high",
                "retry_backoff_seconds": 0.0,
                "retry_jitter_ratio": 0.0,
            },
        },
    }


def _json_request(max_output_tokens: int = 120_000) -> LlmRequest:
    return LlmRequest(
        profile="extract",
        messages=(LlmMessage(role="user", content="extract"),),
        response_schema={"type": "object"},
        schema_name="test_obj",
        schema_version="v1",
        max_output_tokens=max_output_tokens,
    )


def test_strip_reasoning_fields_removes_non_streaming_reasoning_and_keeps_usage():
    raw = {
        "id": "resp-1",
        "model": "deepseek-v4-flash",
        "choices": [
            {
                "index": 0,
                "finish_reason": "stop",
                "message": {
                    "role": "assistant",
                    "reasoning_content": "secret chain of thought",
                    "reasoning": "secondary thought",
                    "content": '{"ok":true}',
                },
            }
        ],
        "usage": {
            "prompt_tokens": 100,
            "completion_tokens": 250,
            "total_tokens": 350,
            "completion_tokens_details": {"reasoning_tokens": 200},
        },
    }
    cleaned = strip_reasoning_fields(raw)
    msg = cleaned["choices"][0]["message"]
    assert "reasoning_content" not in msg
    assert "reasoning" not in msg
    assert msg["content"] == '{"ok":true}'
    assert cleaned["usage"]["completion_tokens_details"]["reasoning_tokens"] == 200
    assert cleaned["reasoning_diagnostics"]["reasoning_present"] is True
    assert cleaned["reasoning_diagnostics"]["reasoning_chars"] == len("secret chain of thought") + len("secondary thought")


def test_httpx_non_streaming_strips_reasoning_on_2xx_and_non_2xx():
    responses = [
        httpx.Response(
            200,
            json={
                "id": "ok-1",
                "choices": [
                    {
                        "message": {
                            "reasoning_content": "private thought",
                            "content": '{"status":"ok"}',
                        },
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 10, "completion_tokens": 20, "total_tokens": 30},
            },
        ),
        httpx.Response(
            500,
            json={
                "error": {"message": "upstream failure"},
                "choices": [{"message": {"reasoning_content": "leaked error thought", "content": ""}}],
            },
        ),
    ]

    async def _run():
        transport = HttpxOpenAICompatibleTransport()
        transport._client = httpx.AsyncClient(
            transport=httpx.MockTransport(lambda req: responses.pop(0))
        )
        try:
            r1 = await transport.send("https://example.com/v1/chat/completions", {}, {"model": "m"}, 10.0)
            r2 = await transport.send("https://example.com/v1/chat/completions", {}, {"model": "m"}, 10.0)
        finally:
            await transport.close()
        return r1, r2

    r1, r2 = asyncio.run(_run())
    assert "reasoning_content" not in r1.data["choices"][0]["message"]
    assert r1.data["choices"][0]["message"]["content"] == '{"status":"ok"}'
    assert "reasoning_content" not in r2.data["choices"][0]["message"]


def test_non_streaming_reasoning_only_preserves_reasoning_is_not_the_answer_diagnostic():
    raw = {
        "id": "empty-1",
        "choices": [
            {
                "finish_reason": "stop",
                "message": {"reasoning_content": "thought only, no output", "content": ""},
            }
        ],
    }
    cleaned = strip_reasoning_fields(raw)
    with pytest.raises(LlmResponseParseError) as exc_info:
        extract_message_content(TransportResponse(status_code=200, data=cleaned, headers={}))
    assert "reasoning is not the answer" in exc_info.value.message


def test_structured_content_block_list_filters_thinking_blocks_in_stream_and_client():
    # Direct extract_message_content filtering
    resp = TransportResponse(
        status_code=200,
        data={
            "choices": [
                {
                    "finish_reason": "stop",
                    "message": {
                        "content": [
                            {"type": "thinking", "text": "hidden thought"},
                            {"type": "reasoning", "text": "more thought"},
                            {"type": "thought", "text": "extra thought"},
                            {"type": "text", "text": '{"a":1}'},
                        ]
                    },
                }
            ]
        },
        headers={},
    )
    text, finish = extract_message_content(resp)
    assert text == '{"a":1}'
    assert finish == "stop"

    # Only thinking blocks -> empty content with reasoning diagnostic
    resp_only_thinking = TransportResponse(
        status_code=200,
        data={
            "choices": [
                {
                    "finish_reason": "stop",
                    "message": {"content": [{"type": "thinking", "text": "only thought"}]},
                }
            ]
        },
        headers={},
    )
    with pytest.raises(LlmResponseParseError) as exc_info:
        extract_message_content(resp_only_thinking)
    assert "reasoning is not the answer" in exc_info.value.message

    # Streaming block-list filtering
    async def _lines():
        yield 'data: {"id":"s1","model":"m","choices":[{"index":0,"delta":{"content":[{"type":"thinking","text":"abc"},{"type":"text","text":"{\\"x\\":2}"}]}}]}'
        yield ""
        yield 'data: {"id":"s1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}'
        yield ""
        yield "data: [DONE]"
        yield ""

    collected = asyncio.run(_collect_openai_stream(_lines(), provider_request_id="s1", started=time.monotonic()))
    assert collected["choices"][0]["message"] == {"content": '{"x":2}'}
    assert collected["stream_summary"]["reasoning_present"] is True
    assert collected["stream_summary"]["reasoning_chars"] == 3


def test_inline_think_tag_in_plain_content_is_not_regex_stripped(monkeypatch):
    monkeypatch.setenv("TEST_PRIMARY_KEY", "k1")
    monkeypatch.setenv("TEST_SECONDARY_KEY", "k2")
    cfg = LlmConfig.from_mapping(_base_config_dict(primary_retries=0, secondary_retries=0))
    cfg.pools["test_pool"].failover.enabled  # sanity
    transport = CallableTransport(
        lambda url, headers, payload, timeout: {
            "status_code": 200,
            "data": {
                "id": "r-think",
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {"content": '<think>internal</think>{"ok":true}'},
                    }
                ],
            },
        }
    )
    client = LlmClient(cfg, transport=transport)
    with pytest.raises(LlmResponseParseError):
        asyncio.run(client.complete(_json_request(max_output_tokens=32768)))


def test_profile_max_output_tokens_cap_validation_and_fingerprint():
    raw = _base_config_dict(primary_min=32768, primary_cap=65536)
    cfg = LlmConfig.from_mapping(raw)
    prof = cfg.profiles["extract__primary"]
    assert prof.max_output_tokens_cap == 65536
    assert prof.safe_dict()["max_output_tokens_cap"] == 65536

    raw_higher = _base_config_dict(primary_min=32768, primary_cap=131072)
    assert cfg.route_fingerprint("extract") != LlmConfig.from_mapping(raw_higher).route_fingerprint("extract")

    # Invalid cap < min_output_tokens
    with pytest.raises(ValueError, match="max_output_tokens_cap"):
        LlmConfig.from_mapping(_base_config_dict(primary_min=65536, primary_cap=32768))

    # Invalid boolean / negative cap
    bad_bool = _base_config_dict()
    bad_bool["profiles"]["extract__primary"]["max_output_tokens_cap"] = True
    with pytest.raises(ValueError, match="integer"):
        LlmConfig.from_mapping(bad_bool)

    with pytest.raises(ValueError, match="cannot be less than"):
        LlmProfile(name="p", min_output_tokens=32768, max_output_tokens_cap=16384)


def test_workpaper_development_budget_admits_up_to_327680_and_rejects_above(tmp_path):
    budget = LlmRunBudget(
        deadline=time.monotonic() + 600,
        prices={},
        max_tokens=10_000_000,
        max_requests=20,
        max_cost_cny=Decimal("100"),
        ledger_path=tmp_path / "budget.json",
        billing_mode=DEVELOPMENT_UNPRICED_BILLING,
        run_authorization="company_profile_workpaper_development.2026-11-11",
    )
    assert WORKPAPER_DEVELOPMENT_MAX_OUTPUT_TOKENS == 327_680
    budget.reserve(
        resource="primary_res",
        request_id="req-120k",
        profile="extract__primary",
        source_label="primary:model",
        model="primary-model",
        attempt=1,
        payload={"model": "primary-model", "messages": [{"role": "user", "content": "hi"}], "max_completion_tokens": 120_000},
    )
    budget.reserve(
        resource="primary_res",
        request_id="req-327k",
        profile="extract__primary",
        source_label="primary:model",
        model="primary-model",
        attempt=1,
        payload={"model": "primary-model", "messages": [{"role": "user", "content": "hi"}], "max_completion_tokens": 327_680},
    )
    with pytest.raises(Exception):
        budget.reserve(
            resource="primary_res",
            request_id="req-too-high",
            profile="extract__primary",
            source_label="primary:model",
            model="primary-model",
            attempt=1,
            payload={"model": "primary-model", "messages": [{"role": "user", "content": "hi"}], "max_completion_tokens": 327_681},
        )


def test_truncation_below_cap_escalates_output_tokens_without_lowering_reasoning(monkeypatch):
    monkeypatch.setenv("TEST_PRIMARY_KEY", "k1")
    monkeypatch.setenv("TEST_SECONDARY_KEY", "k2")
    cfg = LlmConfig.from_mapping(_base_config_dict(primary_min=32768, primary_cap=65536, primary_retries=2))
    seen_payloads: list[dict] = []

    def handler(url, headers, payload, timeout):
        seen_payloads.append(dict(payload))
        if len(seen_payloads) == 1:
            return {
                "status_code": 200,
                "data": {
                    "id": "trunc-1",
                    "choices": [{"finish_reason": "length", "message": {"content": '{"partial":'}}],
                    "usage": {"prompt_tokens": 100, "completion_tokens": 32768, "total_tokens": 32868},
                },
            }
        return {
            "status_code": 200,
            "data": {
                "id": "ok-2",
                "choices": [{"finish_reason": "stop", "message": {"content": '{"complete":true}'}}],
                "usage": {"prompt_tokens": 100, "completion_tokens": 42000, "total_tokens": 42100},
            },
        }

    client = LlmClient(cfg, transport=CallableTransport(handler))
    resp = asyncio.run(client.complete(_json_request(max_output_tokens=32768)))
    assert resp.data == {"complete": True}
    assert len(seen_payloads) == 2
    assert seen_payloads[0]["max_completion_tokens"] == 32768
    assert seen_payloads[1]["max_completion_tokens"] == 65536
    assert seen_payloads[0]["reasoning_effort"] == "high"
    assert seen_payloads[1]["reasoning_effort"] == "high"
    # Clean base payload without schema_repair bloat
    assert len(seen_payloads[1]["messages"]) == len(seen_payloads[0]["messages"])


def test_truncation_at_cap_fast_failover_only_when_explicitly_higher_cap_exists(monkeypatch):
    monkeypatch.setenv("TEST_PRIMARY_KEY", "k1")
    monkeypatch.setenv("TEST_SECONDARY_KEY", "k2")
    # Case A: secondary has explicitly higher cap (131072 > 65536) -> fast failover after 1 primary attempt
    cfg_higher = LlmConfig.from_mapping(
        _base_config_dict(primary_min=32768, primary_cap=65536, primary_retries=2, secondary_min=32768, secondary_cap=131072)
    )
    calls_a: list[tuple[str, int]] = []

    def handler_a(url, headers, payload, timeout):
        calls_a.append((url, payload["max_completion_tokens"]))
        if "primary.example.com" in url:
            return {
                "status_code": 200,
                "data": {"choices": [{"finish_reason": "length", "message": {"content": '{"cut":'}}]},
            }
        return {
            "status_code": 200,
            "data": {"choices": [{"finish_reason": "stop", "message": {"content": '{"ok":true}'}}]},
        }

    resp_a = asyncio.run(LlmClient(cfg_higher, transport=CallableTransport(handler_a)).complete(_json_request(120_000)))
    assert resp_a.data == {"ok": True}
    assert [u for u, _ in calls_a] == [
        "https://primary.example.com/v1/chat/completions",
        "https://secondary.example.com/v1/chat/completions",
    ]
    assert [m for _, m in calls_a] == [65536, 120000]

    # Case B: secondary has cap=0 (unset) -> MUST NOT treat 0 as higher; preserves aggregator max_retries=2 (3 primary attempts)
    cfg_unset = LlmConfig.from_mapping(
        _base_config_dict(primary_min=32768, primary_cap=65536, primary_retries=2, secondary_min=32768, secondary_cap=0)
    )
    calls_b: list[str] = []

    def handler_b(url, headers, payload, timeout):
        calls_b.append(url)
        if "primary.example.com" in url and len(calls_b) < 3:
            return {
                "status_code": 200,
                "data": {"choices": [{"finish_reason": "length", "message": {"content": '{"cut":'}}]},
            }
        return {
            "status_code": 200,
            "data": {"choices": [{"finish_reason": "stop", "message": {"content": '{"recovered_on_retry":true}'}}]},
        }

    resp_b = asyncio.run(LlmClient(cfg_unset, transport=CallableTransport(handler_b)).complete(_json_request(120_000)))
    assert resp_b.data == {"recovered_on_retry": True}
    assert calls_b == ["https://primary.example.com/v1/chat/completions"] * 3


def test_schema_repair_never_propagates_prior_reasoning_text(monkeypatch):
    monkeypatch.setenv("TEST_PRIMARY_KEY", "k1")
    monkeypatch.setenv("TEST_SECONDARY_KEY", "k2")
    cfg = LlmConfig.from_mapping(_base_config_dict(primary_min=32768, primary_cap=65536, primary_retries=1))
    seen_payloads: list[dict] = []

    def handler(url, headers, payload, timeout):
        seen_payloads.append(payload)
        if len(seen_payloads) == 1:
            return {
                "status_code": 200,
                "data": strip_reasoning_fields(
                    {
                        "id": "bad-schema-1",
                        "choices": [
                            {
                                "finish_reason": "stop",
                                "message": {
                                    "reasoning_content": "TOP_SECRET_CHAIN_OF_THOUGHT_DO_NOT_FORWARD",
                                    "content": [
                                        {"type": "thinking", "thinking": "HIDDEN_BLOCK_THOUGHT"},
                                        {"type": "text", "text": '{"wrong":'},
                                    ],
                                },
                            }
                        ],
                    }
                ),
            }
        return {
            "status_code": 200,
            "data": {
                "id": "fixed-2",
                "choices": [{"finish_reason": "stop", "message": {"content": '{"ok":true}'}}],
            },
        }

    resp = asyncio.run(LlmClient(cfg, transport=CallableTransport(handler)).complete(_json_request(32768)))
    assert resp.data == {"ok": True}
    assert len(seen_payloads) == 2
    repair_wire = json.dumps(seen_payloads[1]["messages"], ensure_ascii=False)
    assert "TOP_SECRET_CHAIN_OF_THOUGHT_DO_NOT_FORWARD" not in repair_wire
    assert "HIDDEN_BLOCK_THOUGHT" not in repair_wire
    repair_msg = json.loads(seen_payloads[1]["messages"][-1]["content"])
    assert repair_msg["prior_response"] == '{"wrong":'


def test_streaming_reasoning_deltas_stripped_with_usage_and_none_output_escalates_to_cap(monkeypatch):
    async def _sse_lines():
        yield 'data: {"id":"s-delta","model":"m1","choices":[{"index":0,"delta":{"reasoning_content":"secret delta 1","reasoning":"secret delta 2"}}]}'
        yield ""
        yield 'data: {"id":"s-delta","model":"m1","choices":[{"index":0,"delta":{"content":"{\\"ok\\":true}"},"finish_reason":"stop"}]}'
        yield ""
        yield 'data: {"id":"s-delta","model":"m1","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":50,"total_tokens":60,"completion_tokens_details":{"reasoning_tokens":42}}}'
        yield ""
        yield "data: [DONE]"
        yield ""

    collected = asyncio.run(_collect_openai_stream(_sse_lines(), provider_request_id="s-delta", started=0.0))
    assert collected["choices"][0]["message"] == {"content": '{"ok":true}'}
    assert "secret delta" not in json.dumps(collected, ensure_ascii=False)
    assert collected["usage"]["completion_tokens_details"]["reasoning_tokens"] == 42
    assert collected["stream_summary"]["reasoning_present"] is True
    assert collected["stream_summary"]["reasoning_chars"] == len("secret delta 1") + len("secret delta 2")

    # Truncation with caller max_output_tokens=None and profile min=0, cap=65536 escalates to cap
    monkeypatch.setenv("TEST_PRIMARY_KEY", "k1")
    monkeypatch.setenv("TEST_SECONDARY_KEY", "k2")
    cfg = LlmConfig.from_mapping(_base_config_dict(primary_min=0, primary_cap=65536, primary_retries=1))
    seen_payloads: list[dict] = []

    def handler(url, headers, payload, timeout):
        seen_payloads.append(payload)
        if len(seen_payloads) == 1:
            return {
                "status_code": 200,
                "data": {"choices": [{"finish_reason": "length", "message": {"content": '{"cut":'}}]},
            }
        return {
            "status_code": 200,
            "data": {"choices": [{"finish_reason": "stop", "message": {"content": '{"ok":true}'}}]},
        }

    req = LlmRequest(
        profile="extract",
        messages=(
            LlmMessage(role="system", content="Return JSON.", is_safety_instruction=True),
            LlmMessage(role="user", content="hello"),
        ),
        response_schema={"type": "object"},
        max_output_tokens=None,
        content_is_untrusted=True,
    )
    resp = asyncio.run(LlmClient(cfg, transport=CallableTransport(handler)).complete(req))
    assert resp.data == {"ok": True}
    assert "max_completion_tokens" not in seen_payloads[0]
    assert seen_payloads[1]["max_completion_tokens"] == 65536
