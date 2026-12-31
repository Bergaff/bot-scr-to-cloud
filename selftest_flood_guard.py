"""Настоящие типы RPC Telethon, транспорт подменён до первого обращения."""
import asyncio
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telethon.errors import FloodWaitError
from telethon.tl.functions.contacts import ResolveUsernameRequest
from telethon.tl.functions.messages import GetDialogsRequest

from core_telegram import FloodGuard, FloodWaitTooLong, Paced, make_client
from forwarder import Forwarder
from bot_panel import BotPanel
from monitor import HitStore, active_pauses, confirm_read


async def check(path):
    store = HitStore(path)
    acc = SimpleNamespace(name="fifth", session="test")
    client = make_client(":memory:", 12345, "0" * 32)
    client.flood_guard = FloodGuard(store, acc.name, acc.session)
    client._call = AsyncMock(side_effect=FloodWaitError(ResolveUsernameRequest("example_bot"), capture=3600))
    paced = Paced(0, 0)
    paced.max_wait = 0
    sender = Forwarder(client, "@example_bot", store, paced, account=acc.name)
    sender.scheduled = True
    for attempt in range(2):
        try:
            await sender.prepare()
        except FloodWaitTooLong as exc:
            assert exc.method == "contacts.ResolveUsername"
            assert 4310 < exc.retry_after <= 4325
        else:
            raise AssertionError("ожидалась пауза")
        assert client._call.await_count == 1
        if not attempt:
            store.conn.close()
            store = HitStore(path)
            sender.store = store
            client.flood_guard = FloodGuard(store, acc.name, acc.session)
    assert await sender.send(object(), {"chat_key": "city", "msg_id": 14}) == "limit"
    assert store.deferred_queue("fifth") == [("city", 14)]
    assert len(active_pauses(store, [acc])) == 1
    assert "username" in active_pauses(store, [acc])[0]
    assert not FloodGuard(store, "other", "s").waits
    client._call = AsyncMock(return_value="OK")
    assert await client(GetDialogsRequest(None, 0, None, 1, 0)) == "OK"
    panel = BotPanel(store, accounts=[acc, SimpleNamespace(name="main", session="other")])
    summary = panel.dispatch("/api").text
    assert "fifth · вызовов 2 · пропущено 1 · FloodWait 1" in summary, summary
    assert "поиск получателя 1" in summary and "main · вызовов 0" in summary
    detail = panel.dispatch("/api fifth").text
    assert "contacts.ResolveUsername (получатель)" in detail and "на 3600 с" in detail
    assert "messages.GetDialogs" in detail and "example_bot" not in detail
    assert "ResolveUsername" not in panel.dispatch("/api main").text
    assert "Неизвестный" in panel.dispatch("/api unknown").text
    with patch("monitor.time.time", return_value=time.time() + 86401):
        assert not store.rpc_usage()
    service = SimpleNamespace(send=AsyncMock(return_value=True))
    monitor = SimpleNamespace(last_history_read=time.time())
    await confirm_read(store, service, acc, monitor)
    service.send.assert_not_awaited()
    with patch("monitor.time.time", return_value=time.time() + 4400):
        await confirm_read(store, service, acc, monitor)
        service.send.assert_not_awaited()
        monitor.last_history_read += 4400
        await confirm_read(store, service, acc, monitor)
        await confirm_read(store, service, acc, monitor)
    service.send.assert_awaited_once()
    store.conn.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        asyncio.run(check(str(Path(root) / "test.sqlite3")))
    print("FloodWait по типу запроса, очередь и восстановление: OK")
