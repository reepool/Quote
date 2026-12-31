"""Transport protocols and the OpenAI-compatible HTTP implementation."""

from __future__ import annotations

import asyncio
import contextvars
import hashlib
import inspect
import json
import logging
import math
import socket
import ssl
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable, Mapping, Protocol
from urllib.parse import urlsplit

from .errors import LlmError, LlmResponseParseError, LlmTransientTransportError


llm_logger = logging.getLogger("LLM")
DEFAULT_CONNECT_TIMEOUT_SECONDS = 20.0
_ACTIVE_STREAM_SUMMARY_SINK: contextvars.ContextVar[
    list[dict[str, Any]] | None
] = contextvars.ContextVar("llm_active_stream_summary_sink", default=None)


def bind_stream_summary_sink(
    sink: list[dict[str, Any]],
) -> contextvars.Token[list[dict[str, Any]] | None]:
    """Bind a per-attempt list that captures aborted stream progress across wrappers."""
    return _ACTIVE_STREAM_SUMMARY_SINK.set(sink)


def reset_stream_summary_sink(
    token: contextvars.Token[list[dict[str, Any]] | None],
) -> None:
    _ACTIVE_STREAM_SUMMARY_SINK.reset(token)


def _root_exception(exc: BaseException) -> BaseException:
    """Return a bounded root cause without traversing arbitrary exception graphs."""

    current = exc
    seen: set[int] = set()
    for _ in range(8):
        marker = id(current)
        if marker in seen:
            break
        seen.add(marker)
        cause = current.__cause__ or current.__context__
        if cause is None:
            break
        current = cause
    return current


def _classify_transport_exception(exc: BaseException) -> tuple[str, str]:
    """Map an httpx/network exception to a safe type and transport phase."""

    import httpx

    root = _root_exception(exc)
    if isinstance(exc, httpx.PoolTimeout):
        return "pool_timeout", "pool"
    if isinstance(exc, httpx.ConnectTimeout):
        return "connect_timeout", "connect"
    if isinstance(exc, httpx.ReadTimeout):
        return "read_timeout", "read"
    if isinstance(exc, httpx.WriteTimeout):
        return "write_timeout", "write"
    if isinstance(exc, httpx.TimeoutException):
        return "timeout", "request"

    if isinstance(root, socket.gaierror):
        return "dns_failure", "connect"
    if isinstance(root, ssl.SSLError):
        return "tls_error", "tls"
    if isinstance(root, ConnectionResetError):
        phase = "read" if isinstance(exc, httpx.ReadError) else "connect"
        return "connection_reset", phase
    if isinstance(exc, httpx.ConnectError):
        return "connect_error", "connect"
    if isinstance(exc, httpx.ReadError):
        return "read_error", "read"
    if isinstance(exc, httpx.WriteError):
        return "write_error", "write"
    if isinstance(exc, httpx.TransportError):
        return "transport_error", "transport"
    return "transport_error", "unknown"


def _transport_failure(
    exc: BaseException,
    *,
    url: str,
    started: float,
    stream: bool,
) -> LlmTransientTransportError:
    """Create a compatible transient error with safe diagnostics and a log event."""

    import httpx

    error_type, phase = _classify_transport_exception(exc)
    try:
        host = urlsplit(url).hostname or "unknown"
    except ValueError:
        host = "unknown"
    elapsed_ms = max(0, round((time.monotonic() - started) * 1000))
    llm_logger.warning(
        "event=llm.transport.failed host=%s transport_error_type=%s "
        "transport_phase=%s transport_exception_type=%s elapsed_ms=%s stream=%s",
        host,
        error_type,
        phase,
        type(exc).__name__,
        elapsed_ms,
        stream,
    )
    message = (
        "LLM provider request timed out"
        if isinstance(exc, httpx.TimeoutException)
        else "LLM provider transport failed"
    )
    return LlmTransientTransportError(
        message,
        transport_error_type=error_type,
        transport_phase=phase,
        transport_exception_type=type(exc).__name__,
    )


@dataclass(frozen=True)
class TransportResponse:
    status_code: int
    data: Mapping[str, Any] | None = None
    headers: Mapping[str, str] = field(default_factory=dict)
    provider_request_id: str | None = None


class AsyncTransport(Protocol):
    async def send(
        self,
        url: str,
        headers: Mapping[str, str],
        payload: Mapping[str, Any],
        timeout_seconds: float,
    ) -> TransportResponse: ...

    async def close(self) -> None: ...


class HttpxOpenAICompatibleTransport:
    """Minimal provider-neutral transport using httpx only."""

    def __init__(
        self,
        *,
        client: Any = None,
        max_connections: int = 100,
        max_keepalive_connections: int = 20,
        connect_timeout_seconds: float = DEFAULT_CONNECT_TIMEOUT_SECONDS,
    ) -> None:
        if int(max_connections) < 1:
            raise ValueError("HTTP max_connections must be positive")
        if (
            int(max_keepalive_connections) < 1
            or int(max_keepalive_connections) > int(max_connections)
        ):
            raise ValueError(
                "HTTP max_keepalive_connections must be positive and no greater "
                "than max_connections"
            )
        if (
            isinstance(connect_timeout_seconds, bool)
            or not isinstance(connect_timeout_seconds, (int, float))
            or not math.isfinite(float(connect_timeout_seconds))
            or float(connect_timeout_seconds) <= 0
        ):
            raise ValueError("HTTP connect_timeout_seconds must be finite and positive")
        self._client = client
        self._owns_client = client is None
        self._max_connections = int(max_connections)
        self._max_keepalive_connections = int(max_keepalive_connections)
        self._connect_timeout_seconds = float(connect_timeout_seconds)
        self._closed = False

    def _request_timeout(self, timeout_seconds: float) -> Any:
        import httpx

        total = float(timeout_seconds)
        return httpx.Timeout(
            total,
            connect=min(total, self._connect_timeout_seconds),
        )

    async def _get_client(self) -> Any:
        if self._closed:
            raise RuntimeError("LLM HTTP transport is closed")
        if self._client is None:
            import httpx

            self._client = httpx.AsyncClient(
                limits=httpx.Limits(
                    max_connections=self._max_connections,
                    max_keepalive_connections=self._max_keepalive_connections,
                )
            )
        return self._client

    async def send(
        self,
        url: str,
        headers: Mapping[str, str],
        payload: Mapping[str, Any],
        timeout_seconds: float,
    ) -> TransportResponse:
        import httpx

        if payload.get("stream") is True:
            return await self._send_stream(url, headers, payload, timeout_seconds)

        started = time.monotonic()
        try:
            response = await (await self._get_client()).post(
                url,
                headers=dict(headers),
                json=dict(payload),
                timeout=self._request_timeout(timeout_seconds),
            )
        except httpx.TimeoutException as exc:
            raise _transport_failure(
                exc, url=url, started=started, stream=False
            ) from exc
        except httpx.TransportError as exc:
            raise _transport_failure(
                exc, url=url, started=started, stream=False
            ) from exc
        except Exception as exc:
            raise _transport_failure(
                exc, url=url, started=started, stream=False
            ) from exc

        provider_request_id = response.headers.get("x-request-id") or response.headers.get(
            "request-id"
        )
        try:
            body = response.json()
        except (ValueError, TypeError) as exc:
            if 200 <= response.status_code < 300:
                raise LlmResponseParseError(
                    "LLM provider returned a non-JSON response"
                ) from exc
            body = None
        if body is not None and not isinstance(body, Mapping):
            if 200 <= response.status_code < 300:
                raise LlmResponseParseError("LLM provider response root is not an object")
            body = None
        if body is not None:
            body = strip_reasoning_fields(body)
        return TransportResponse(
            status_code=response.status_code,
            data=body,
            headers={str(k).lower(): str(v) for k, v in response.headers.items()},
            provider_request_id=provider_request_id,
        )

    async def _send_stream(
        self,
        url: str,
        headers: Mapping[str, str],
        payload: Mapping[str, Any],
        timeout_seconds: float,
    ) -> TransportResponse:
        import httpx

        started = time.monotonic()
        provider_request_id: str | None = None
        progress: dict[str, Any] = {
            "stream_opened_ms": None,
            "first_event_ms": None,
            "last_event_at": None,
            "event_count": 0,
            "content_parts": [],
            "reasoning_chars": 0,
            "finish_reason": None,
            "done": False,
            "usage_present": False,
        }

        def _build_abort_summary(*, aborted: bool) -> dict[str, Any]:
            now = time.monotonic()
            last_event_at = progress.get("last_event_at")
            last_event_idle_ms = (
                max(0, round((now - float(last_event_at)) * 1000))
                if last_event_at is not None
                else None
            )
            return _stream_summary(
                event_count=int(progress["event_count"]),
                content_parts=list(progress["content_parts"]),
                reasoning_chars=int(progress["reasoning_chars"]),
                finish_reason=progress["finish_reason"],
                done=bool(progress["done"]),
                usage_present=bool(progress["usage_present"]),
                stream_opened_ms=progress["stream_opened_ms"],
                first_event_ms=progress["first_event_ms"],
                last_event_idle_ms=last_event_idle_ms,
                elapsed_ms=max(0, round((now - started) * 1000)),
                aborted=aborted,
            )

        try:
            async with (await self._get_client()).stream(
                "POST",
                url,
                headers=dict(headers),
                json=dict(payload),
                timeout=self._request_timeout(timeout_seconds),
            ) as response:
                response_headers = {
                    str(key).lower(): str(value) for key, value in response.headers.items()
                }
                provider_request_id = response.headers.get(
                    "x-request-id"
                ) or response.headers.get("request-id")
                if response.status_code < 200 or response.status_code >= 300:
                    await response.aread()
                    try:
                        body = response.json()
                    except (ValueError, TypeError):
                        body = None
                    if body is not None and not isinstance(body, Mapping):
                        body = None
                    if body is not None:
                        body = strip_reasoning_fields(body)
                    return TransportResponse(
                        status_code=response.status_code,
                        data=body,
                        headers=response_headers,
                        provider_request_id=provider_request_id,
                    )

                stream_opened_ms = max(0, round((time.monotonic() - started) * 1000))
                progress["stream_opened_ms"] = stream_opened_ms
                llm_logger.info(
                    "event=llm.stream.opened status_code=%s provider_request_id=%s "
                    "elapsed_ms=%s",
                    response.status_code,
                    provider_request_id,
                    stream_opened_ms,
                )
                data = await _collect_openai_stream(
                    response.aiter_lines(),
                    provider_request_id=provider_request_id,
                    started=started,
                    progress=progress,
                )
                return TransportResponse(
                    status_code=response.status_code,
                    data=data,
                    headers=response_headers,
                    provider_request_id=provider_request_id,
                )
        except asyncio.CancelledError:
            abort_summary = _build_abort_summary(aborted=True)
            sink = _ACTIVE_STREAM_SUMMARY_SINK.get()
            if sink is not None:
                sink.append(abort_summary)
            llm_logger.warning(
                "event=llm.stream.aborted provider_request_id=%s elapsed_ms=%s "
                "stream_opened_ms=%s first_event_ms=%s last_event_idle_ms=%s "
                "event_count=%s reasoning_chars=%s content_chars=%s",
                provider_request_id,
                abort_summary.get("elapsed_ms"),
                abort_summary.get("stream_opened_ms"),
                abort_summary.get("first_event_ms"),
                abort_summary.get("last_event_idle_ms"),
                abort_summary.get("event_count"),
                abort_summary.get("reasoning_chars"),
                abort_summary.get("content_chars"),
            )
            raise
        except httpx.TimeoutException as exc:
            failure = _transport_failure(
                exc, url=url, started=started, stream=True
            )
            failure.stream_summary = _build_abort_summary(aborted=True)
            raise failure from exc
        except httpx.TransportError as exc:
            failure = _transport_failure(
                exc, url=url, started=started, stream=True
            )
            failure.stream_summary = _build_abort_summary(aborted=True)
            raise failure from exc
        except LlmError:
            raise
        except Exception as exc:
            failure = _transport_failure(
                exc, url=url, started=started, stream=True
            )
            failure.stream_summary = _build_abort_summary(aborted=True)
            raise failure from exc

    async def release_client(self) -> None:
        """Close the live HTTP client on the loop that owns it.

        The next send creates a new client. This keeps one client from being
        closed on a different event loop after ``asyncio.run`` returns.
        """
        if self._client is None or not self._owns_client:
            return
        client = self._client
        self._client = None
        try:
            await asyncio.wait_for(client.aclose(), timeout=5.0)
        except asyncio.TimeoutError:
            return

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self.release_client()


def _stream_summary(
    *,
    event_count: int,
    content_parts: list[str],
    reasoning_chars: int,
    finish_reason: str | None,
    done: bool,
    usage_present: bool,
    stream_opened_ms: int | None = None,
    first_event_ms: int | None = None,
    last_event_idle_ms: int | None = None,
    elapsed_ms: int | None = None,
    aborted: bool = False,
) -> dict[str, Any]:
    """Counts and hashes only. The raw stream is not retained."""
    content = "".join(content_parts)
    result: dict[str, Any] = {
        "event_count": event_count,
        "content_fragments": len(content_parts),
        "content_chars": len(content),
        "content_sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
        "reasoning_present": reasoning_chars > 0,
        "reasoning_chars": reasoning_chars,
        "finish_reason": finish_reason,
        "done": done,
        "usage_present": usage_present,
    }
    if stream_opened_ms is not None:
        result["stream_opened_ms"] = stream_opened_ms
    if first_event_ms is not None:
        result["first_event_ms"] = first_event_ms
    if last_event_idle_ms is not None:
        result["last_event_idle_ms"] = last_event_idle_ms
    if elapsed_ms is not None:
        result["elapsed_ms"] = elapsed_ms
    if aborted:
        result["aborted"] = True
    return result


async def _collect_openai_stream(
    lines: AsyncIterator[str],
    *,
    provider_request_id: str | None,
    started: float,
    progress: dict[str, Any] | None = None,
) -> Mapping[str, Any]:
    content_parts: list[str] = (
        progress["content_parts"] if progress is not None else []
    )
    finish_reason: str | None = None
    response_id: str | None = None
    model: str | None = None
    usage: Mapping[str, Any] | None = None
    event_count = 0
    reasoning_chars = 0
    done = False

    def summary() -> dict[str, Any]:
        return _stream_summary(
            event_count=event_count,
            content_parts=content_parts,
            reasoning_chars=reasoning_chars,
            finish_reason=finish_reason,
            done=done,
            usage_present=usage is not None,
            stream_opened_ms=(
                progress.get("stream_opened_ms") if progress is not None else None
            ),
            first_event_ms=(
                progress.get("first_event_ms") if progress is not None else None
            ),
        )

    async for event_data in _iter_sse_data(lines):
        if event_data == "[DONE]":
            done = True
            if progress is not None:
                progress["done"] = True
                progress["last_event_at"] = time.monotonic()
            break
        try:
            chunk = json.loads(event_data)
        except json.JSONDecodeError as exc:
            raise LlmResponseParseError(
                "LLM provider returned invalid streaming JSON",
                stream_summary=summary(),
            ) from exc
        if not isinstance(chunk, Mapping):
            raise LlmResponseParseError(
                "LLM provider streaming chunk is not an object",
                stream_summary=summary(),
            )
        now = time.monotonic()
        event_count += 1
        if progress is not None:
            progress["event_count"] = event_count
            progress["last_event_at"] = now
        if event_count == 1:
            first_event_ms = max(0, round((now - started) * 1000))
            if progress is not None:
                progress["first_event_ms"] = first_event_ms
            llm_logger.info(
                "event=llm.stream.first_event provider_request_id=%s elapsed_ms=%s",
                provider_request_id,
                first_event_ms,
            )
        if chunk.get("id"):
            response_id = str(chunk["id"])
        if chunk.get("model"):
            model = str(chunk["model"])
        if isinstance(chunk.get("usage"), Mapping):
            usage = chunk["usage"]
            if progress is not None:
                progress["usage_present"] = True

        choices = chunk.get("choices")
        if not isinstance(choices, list):
            continue
        for choice in choices:
            if not isinstance(choice, Mapping):
                continue
            try:
                choice_index = int(choice.get("index", 0))
            except (TypeError, ValueError):
                choice_index = 0
            if choice_index != 0:
                continue
            if choice.get("finish_reason") is not None:
                finish_reason = str(choice["finish_reason"])
                if progress is not None:
                    progress["finish_reason"] = finish_reason
            message = choice.get("delta")
            if not isinstance(message, Mapping):
                message = choice.get("message")
            if isinstance(message, Mapping):
                fragment, block_reasoning_chars = _split_content_text(
                    message.get("content")
                )
                if fragment:
                    content_parts.append(fragment)
                if block_reasoning_chars > 0:
                    reasoning_chars += block_reasoning_chars
                    if progress is not None:
                        progress["reasoning_chars"] = reasoning_chars
                for key in ("reasoning_content", "reasoning"):
                    reasoning = _raw_reasoning_text(message.get(key))
                    if reasoning:
                        reasoning_chars += len(reasoning)
                        if progress is not None:
                            progress["reasoning_chars"] = reasoning_chars

    if not done and finish_reason is None:
        if event_count == 0:
            raise LlmResponseParseError(
                "LLM provider returned an empty streaming response",
                stream_summary=summary(),
            )
        raise LlmTransientTransportError(
            "LLM provider closed stream before completion",
            transport_error_type="incomplete_stream",
            transport_phase="stream",
            stream_summary=summary(),
        )
    return {
        "id": response_id,
        "model": model,
        "choices": [
            {
                "message": {"content": "".join(content_parts)},
                "finish_reason": finish_reason,
            }
        ],
        "usage": dict(usage) if usage is not None else None,
        "stream_summary": summary(),
    }


async def _iter_sse_data(lines: AsyncIterator[str]) -> AsyncIterator[str]:
    data_lines: list[str] = []
    async for raw_line in lines:
        line = str(raw_line).rstrip("\r")
        if not line:
            if data_lines:
                yield "\n".join(data_lines)
                data_lines.clear()
            continue
        if line.startswith(":"):
            continue
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
    if data_lines:
        yield "\n".join(data_lines)


_REASONING_BLOCK_TYPES = frozenset({"thinking", "reasoning", "thought"})
_VISIBLE_TEXT_BLOCK_TYPES = frozenset({"text", "output_text"})


def _block_type(item: Mapping[str, Any]) -> str:
    raw = item.get("type")
    return str(raw).strip().lower() if isinstance(raw, str) else ""


def _reasoning_block_text(item: Mapping[str, Any]) -> str:
    for key in ("text", "thinking", "reasoning", "thought"):
        val = item.get(key)
        if isinstance(val, str) and val:
            return val
    return ""


def _raw_reasoning_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if not isinstance(value, list):
        return ""
    parts: list[str] = []
    for item in value:
        if isinstance(item, str):
            parts.append(item)
        elif isinstance(item, Mapping):
            text = _reasoning_block_text(item)
            if text:
                parts.append(text)
    return "".join(parts)


def _split_content_text(value: Any) -> tuple[str, int]:
    """Extract visible text and count typed reasoning blocks without regex editing."""
    if isinstance(value, str):
        return value, 0
    if not isinstance(value, list):
        return "", 0
    parts: list[str] = []
    reasoning_chars = 0
    for item in value:
        if isinstance(item, str):
            parts.append(item)
        elif isinstance(item, Mapping):
            kind = _block_type(item)
            if kind in _REASONING_BLOCK_TYPES:
                reasoning_chars += len(_reasoning_block_text(item))
                continue
            text = item.get("text")
            if (not kind or kind in _VISIBLE_TEXT_BLOCK_TYPES) and isinstance(
                text, str
            ):
                parts.append(text)
    return "".join(parts), reasoning_chars


def _stream_content_text(value: Any) -> str:
    return _split_content_text(value)[0]


def strip_reasoning_fields(payload: Any) -> Any:
    """Strip ephemeral reasoning fields and typed reasoning blocks from JSON envelopes."""
    if not isinstance(payload, Mapping):
        return payload
    cleaned = dict(payload)
    choices = cleaned.get("choices")
    if not isinstance(choices, list):
        return cleaned
    total_reasoning_chars = 0
    total_content_chars = 0
    new_choices: list[Any] = []
    changed = False
    for choice in choices:
        if not isinstance(choice, Mapping):
            new_choices.append(choice)
            continue
        choice_copy = dict(choice)
        for msg_key in ("message", "delta"):
            raw_msg = choice_copy.get(msg_key)
            if not isinstance(raw_msg, Mapping):
                continue
            msg_copy = dict(raw_msg)
            msg_changed = False
            for r_key in ("reasoning_content", "reasoning"):
                if r_key in msg_copy:
                    r_val = msg_copy.pop(r_key)
                    total_reasoning_chars += len(_raw_reasoning_text(r_val))
                    msg_changed = True
            content_val = msg_copy.get("content")
            if isinstance(content_val, list):
                kept_blocks: list[Any] = []
                for item in content_val:
                    if isinstance(item, Mapping) and _block_type(item) in _REASONING_BLOCK_TYPES:
                        total_reasoning_chars += len(_reasoning_block_text(item))
                        msg_changed = True
                        continue
                    kept_blocks.append(item)
                if msg_changed:
                    msg_copy["content"] = kept_blocks
                total_content_chars += len(_split_content_text(kept_blocks)[0])
            elif isinstance(content_val, str):
                total_content_chars += len(content_val)
            if msg_changed:
                choice_copy[msg_key] = msg_copy
                changed = True
        new_choices.append(choice_copy)
    if changed:
        cleaned["choices"] = new_choices
    if total_reasoning_chars > 0 and "stream_summary" not in cleaned:
        cleaned["reasoning_diagnostics"] = {
            "reasoning_present": True,
            "reasoning_chars": total_reasoning_chars,
            "content_chars": total_content_chars,
        }
    return cleaned


SyncTransportCallable = Callable[
    [str, Mapping[str, str], Mapping[str, Any], float], Mapping[str, Any]
]


class CallableTransport:
    """Adapter for deterministic tests and the legacy synchronous business hook."""

    def __init__(self, callback: SyncTransportCallable) -> None:
        self.callback = callback

    async def send(
        self,
        url: str,
        headers: Mapping[str, str],
        payload: Mapping[str, Any],
        timeout_seconds: float,
    ) -> TransportResponse:
        try:
            if inspect.iscoroutinefunction(self.callback):
                result = await self.callback(url, headers, payload, timeout_seconds)
            else:
                # This adapter exists for deterministic tests and the legacy synchronous
                # business hook. Running it directly avoids creating a default executor
                # that a short-lived asyncio.run() must drain during shutdown.
                result = self.callback(url, headers, payload, timeout_seconds)
            if inspect.isawaitable(result):
                result = await result  # type: ignore[assignment]
        except LlmError:
            raise
        except Exception as exc:
            raise LlmTransientTransportError("legacy LLM transport callback failed") from exc
        if isinstance(result, TransportResponse):
            return result
        if not isinstance(result, Mapping):
            raise LlmResponseParseError("fake/provider transport did not return an object")
        return TransportResponse(
            status_code=int(result.get("status_code", 200)),
            data=result.get("data", result),
            headers=(
                {str(k).lower(): str(v) for k, v in (result.get("headers", {}) or {}).items()}
                if isinstance(result.get("headers", {}), Mapping)
                else {}
            ),
            provider_request_id=(
                str(result.get("provider_request_id"))
                if result.get("provider_request_id")
                else (str(result.get("id")) if result.get("id") else None)
            ),
        )

    async def close(self) -> None:
        return None
