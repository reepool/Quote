"""_retry_on_failure 装饰器的单次尝试超时行为验证。

背景：2026-10-02 港股日更被开场通知阻塞 2 小时以上，根因之一是
网络黑洞时单次 Telethon 发送无限挂起，重试逻辑形同虚设。
"""

import asyncio
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import utils.tgbot as tgbot_module
from utils import worker_context
from utils.tgbot import _retry_on_failure


class FakeBot:
    """仅提供装饰器读取的重试配置属性。"""

    def __init__(self, attempt_timeout=0, retry_interval=0.01, retry_times=3):
        self.tg_msg_attempt_timeout = attempt_timeout
        self.tg_msg_retry_interval = retry_interval
        self.tg_msg_retry_times = retry_times
        self.attempts = 0


@_retry_on_failure
async def hanging_send(bot, chat_id, message):
    bot.attempts += 1
    await asyncio.sleep(30)
    return "never"


@_retry_on_failure
async def flaky_send(bot, chat_id, message):
    bot.attempts += 1
    if bot.attempts < 3:
        raise RuntimeError("transient")
    return f"sent:{chat_id}"


def test_attempt_timeout_gives_up_without_resubmitting():
    """超时后不得盲目重试：投递状态未知，重发可能在网络恢复后重复投递。"""
    bot = FakeBot(attempt_timeout=0.05)

    started = time.monotonic()
    result = asyncio.run(hanging_send(bot, 1, "m"))
    elapsed = time.monotonic() - started

    assert result is None
    assert bot.attempts == 1
    assert elapsed < 5


def test_retry_returns_result_when_attempt_succeeds():
    bot = FakeBot(attempt_timeout=5)

    result = asyncio.run(flaky_send(bot, 42, "m"))

    assert result == "sent:42"
    assert bot.attempts == 3


def test_flood_wait_still_retries_with_server_mandated_wait():
    """显式抛出的限流（FloodError）仍按服务器要求等待并重试，不受单次超时影响。"""
    from telethon.errors import FloodWaitError

    bot = FakeBot(attempt_timeout=0.05, retry_interval=0.01, retry_times=3)
    # seconds = int(capture)，取 1 秒以真实验证服务器要求的等待
    flood = FloodWaitError(request=None, capture=1)

    @_retry_on_failure
    async def flood_then_send(bot_self, chat_id, message):
        bot_self.attempts += 1
        if bot_self.attempts == 1:
            raise flood
        return "sent"

    started = time.monotonic()
    result = asyncio.run(flood_then_send(bot, 1, "m"))
    elapsed = time.monotonic() - started

    assert result == "sent"
    assert bot.attempts == 2
    # FloodError 分支等待了服务器要求的时长
    assert elapsed >= 0.95


def test_outer_cancellation_propagates_through_retry_wrapper():
    bot = FakeBot(attempt_timeout=30, retry_times=5)

    async def outer():
        await asyncio.wait_for(hanging_send(bot, 1, "m"), timeout=0.05)

    with pytest.raises(asyncio.TimeoutError):
        asyncio.run(outer())

    assert bot.attempts == 1


def test_send_message_async_returns_client_result(monkeypatch):
    """成功路径必须把 Telethon 的发送结果返回给上层，否则成功会被误计为失败。"""
    bot = tgbot_module.TelegramBot()
    fake_client = SimpleNamespace(send_message=AsyncMock(return_value="MSG_HANDLE"))
    monkeypatch.setattr(bot, "bot_thon", fake_client)

    result = asyncio.run(bot.send_message_async(471105519, "hello"))

    assert result == "MSG_HANDLE"
    fake_client.send_message.assert_awaited_once_with(471105519, "hello")


def test_send_notification_counts_timeout_giveup_as_failure(monkeypatch):
    """全链路验证：单次尝试超时放弃后 send_notification 必须返回失败。"""
    monkeypatch.setattr(
        tgbot_module,
        "telegram_config",
        {"enabled": True, "chat_id": ["471105519"]},
    )
    bot = tgbot_module.TelegramBot()
    monkeypatch.setattr(bot, "tg_msg_attempt_timeout", 0.01)

    async def slow_send(chat_id, message):
        await asyncio.sleep(30)

    fake_client = SimpleNamespace(send_message=slow_send)
    monkeypatch.setattr(bot, "bot_thon", fake_client)

    result = asyncio.run(bot.send_notification("hello", prefix="[t]", level="info"))

    assert result is False


def test_send_notification_returns_true_when_client_delivers(monkeypatch):
    monkeypatch.setattr(
        tgbot_module,
        "telegram_config",
        {"enabled": True, "chat_id": ["471105519"]},
    )
    bot = tgbot_module.TelegramBot()
    fake_client = SimpleNamespace(send_message=AsyncMock(return_value="MSG_HANDLE"))
    monkeypatch.setattr(bot, "bot_thon", fake_client)

    result = asyncio.run(bot.send_notification("hello", prefix="[t]", level="info"))

    assert result is True


def test_ensure_connection_handles_disconnect_exception_and_reconnects(monkeypatch):
    """重连前断开旧连接抛出常规 Exception 时应记录告警并继续重连。"""
    bot = tgbot_module.TelegramBot()
    stale_client = SimpleNamespace(disconnect=AsyncMock(side_effect=RuntimeError("disconnect boom")))
    bot.bot_thon = stale_client

    health_results = iter([False, True])

    async def fake_check_health():
        return next(health_results)

    recreated = []

    async def fake_create_bot_instance():
        recreated.append(True)
        bot.bot_thon = SimpleNamespace()

    warnings = []
    monkeypatch.setattr(bot, "check_connection_health", fake_check_health)
    monkeypatch.setattr(bot, "create_bot_instance", fake_create_bot_instance)
    monkeypatch.setattr(tgbot_module.tgbot_logger, "warning", lambda msg: warnings.append(msg))

    result = asyncio.run(bot.ensure_connection())

    assert result is True
    assert recreated == [True]
    stale_client.disconnect.assert_awaited_once()
    assert any("disconnect boom" in msg for msg in warnings)


def test_ensure_connection_does_not_swallow_cancelled_error(monkeypatch):
    """已移除裸 except:，BaseException 子类 CancelledError 不得被静默吞没。"""
    bot = tgbot_module.TelegramBot()
    stale_client = SimpleNamespace(disconnect=AsyncMock(side_effect=asyncio.CancelledError()))
    bot.bot_thon = stale_client

    monkeypatch.setattr(bot, "check_connection_health", AsyncMock(return_value=False))
    monkeypatch.setattr(bot, "create_bot_instance", AsyncMock())

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(bot.ensure_connection())


class _LoopBoundFakeClient:
    """模拟 Telethon TelegramClient：严格绑定创建时所在的事件循环。"""

    def __init__(self, session_name="test_session", api_id=1, api_hash="hash"):
        self.session_name = session_name
        self.api_id = api_id
        self.api_hash = api_hash
        self.bound_loop = asyncio.get_running_loop()
        self.connected = True
        self.calls = []

    def _assert_same_loop(self, op_name: str):
        current = asyncio.get_running_loop()
        if current is not self.bound_loop:
            raise RuntimeError(
                "The asyncio event loop must not change after connection (see the FAQ for details)"
            )
        self.calls.append((op_name, current))

    def is_connected(self) -> bool:
        return self.connected

    async def start(self, bot_token=None):
        self._assert_same_loop("start")
        self.connected = True
        return self

    async def get_me(self):
        self._assert_same_loop("get_me")
        return SimpleNamespace(username="quote_test_bot", id=1001)

    async def send_message(self, chat_id, message, **kwargs):
        self._assert_same_loop("send_message")
        return {"chat_id": chat_id, "message": message}

    async def disconnect(self):
        self._assert_same_loop("disconnect")
        self.connected = False


def _start_main_loop_thread():
    loop = asyncio.new_event_loop()
    ready = threading.Event()

    def _runner():
        asyncio.set_event_loop(loop)
        ready.set()
        loop.run_forever()

    thread = threading.Thread(target=_runner, daemon=True)
    thread.start()
    ready.wait(timeout=5)
    return loop, thread


def _stop_main_loop_thread(loop, thread):
    loop.call_soon_threadsafe(loop.stop)
    thread.join(timeout=5)
    loop.close()


def test_worker_loop_calls_marshal_to_main_loop_without_hijacking_client(monkeypatch):
    """从 scheduler worker 线程事件循环调用 TelegramBot 时，所有 Telethon 操作必须封送回主循环。"""
    main_loop, main_thread = _start_main_loop_thread()
    previous_main_loop = worker_context.get_main_loop()
    bot = tgbot_module.TelegramBot()

    created_clients = []

    def fake_client_factory(session_name, api_id, api_hash):
        client = _LoopBoundFakeClient(session_name, api_id, api_hash)
        created_clients.append(client)
        return client

    monkeypatch.setattr(tgbot_module, "TelegramClient", fake_client_factory)
    monkeypatch.setattr(
        tgbot_module,
        "telegram_config",
        {
            "enabled": True,
            "api_id": 12345,
            "api_hash": "fake_hash",
            "bot_token": "fake_token",
            "session_name": "test_bot_session",
            "chat_id": ["471105519"],
        },
    )
    monkeypatch.setattr(bot, "bot_thon", None)

    try:
        worker_context.set_main_loop(main_loop)

        # 1. 在主循环初始化客户端（模拟 QuoteSystem 主进程启动）
        init_fut = asyncio.run_coroutine_threadsafe(bot.create_bot_instance(), main_loop)
        init_fut.result(timeout=5)
        initial_client = bot.bot_thon
        assert isinstance(initial_client, _LoopBoundFakeClient)
        assert initial_client.bound_loop is main_loop

        # 2. 从独立 worker 事件循环调用健康检查、重连与通知发送
        async def worker_scenario():
            worker_loop = asyncio.get_running_loop()
            assert worker_loop is not main_loop
            assert worker_context.is_worker_loop() is True

            # 健康检查应留在主循环上执行，不得触发跨循环异常
            assert await bot.check_connection_health() is True
            assert bot.bot_thon is initial_client

            # 即使客户端主动掉线触发 ensure_connection 重连，新客户端也必须绑定主循环
            initial_client.connected = False
            assert await bot.ensure_connection() is True
            reconnected_client = bot.bot_thon
            assert reconnected_client is not initial_client
            assert reconnected_client.bound_loop is main_loop

            # worker 线程直接发通知与消息也应走主循环
            assert await bot.send_scheduler_notification("repaired", "success") is True
            sent = await bot.send_message_async(471105519, "worker direct message")
            assert sent == {"chat_id": 471105519, "message": "worker direct message"}
            return reconnected_client

        reconnected_client = asyncio.run(worker_scenario())

        # 3. worker 循环关闭后，主循环上的后续发送仍完全正常（复现 03:27 后 03:30 报告场景）
        post_worker_fut = asyncio.run_coroutine_threadsafe(
            bot.send_notification("03:30 daily report", prefix="[数据管理]", level="info"),
            main_loop,
        )
        assert post_worker_fut.result(timeout=5) is True

        # 4. 从另一个 worker 循环断开连接也应封送到主循环
        asyncio.run(bot.disconnect())
        assert bot.bot_thon is None

        # 验证所有 Telethon 客户端及其操作均严格发生在 main_loop
        assert len(created_clients) == 2
        for client in created_clients:
            assert client.bound_loop is main_loop
            assert all(call_loop is main_loop for _, call_loop in client.calls)
        assert ("disconnect", main_loop) in initial_client.calls
        assert ("disconnect", main_loop) in reconnected_client.calls
    finally:
        worker_context.set_main_loop(previous_main_loop)
        _stop_main_loop_thread(main_loop, main_thread)
