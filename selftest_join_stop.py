"""Офлайн-проверка остановки попыток доступа после перезапуска."""
import asyncio
import json
import tempfile
from pathlib import Path
from types import SimpleNamespace

from bot_panel import BotPanel
from core_telegram import (FloodWaitTooLong, Paced, _memo_key, _memo_requests, record_access_read,
                           resolve_targets, stopped_chat, take_gave_up)
from monitor import HitStore

Channel = type("Channel", (SimpleNamespace,), {})
Private = type("ChannelPrivateError", (Exception,), {})
NotMember = type("UserNotParticipantError", (Exception,), {})


class Client:
    def __init__(self, mode):
        self.mode = mode
        self.calls = self.joins = 0

    async def get_entity(self, target):
        self.calls += 1
        if self.mode == "missing":
            raise ValueError('No user has "gone" as username')
        if self.mode == "expired":
            raise type("InviteHashExpiredError", (Exception,), {})()
        if self.mode == "flood":
            raise FloodWaitTooLong("wait")
        if self.mode == "timeout":
            raise TimeoutError()
        if self.mode == "invite":
            raise ValueError("Cannot get entity from a channel that you are not part of")
        return Channel(id=123, title="Example", left=True)

    async def __call__(self, request):
        self.calls += 1
        if type(request).__name__ == "GetParticipantRequest":
            raise NotMember()
        self.joins += 1
        if self.mode == "denied":
            raise Private()
        return SimpleNamespace(chats=[Channel(id=123, title="Example", left=False)])


async def check(path, mode):
    account = "main"
    target = "https://t.me/+EXAMPLE1" if mode in ("invite", "expired") else "@gone"
    client = Client(mode)
    key = _memo_key(account, target)
    store = HitStore(path)

    async def run():
        report = {}
        await resolve_targets(client, [target, target], Paced(0, 0), auto_join=True,
                              report=report, memory=store, account=account)
        return report[target][0]

    for _ in range(12):
        if await run() == "gave_up":
            break
        if mode in ("timeout", "flood"):
            assert _memo_requests(store, account, target) == 0
            continue
        data = json.loads(store.bot_state_get(key))
        if data["code"] == "joined":
            continue
        before = client.calls
        await run()
        assert _memo_requests(store, account, target) == data["n"]
        if mode != "denied":
            assert client.calls == before
        data["ts"] = "2020-01-01T00:00:00+00:00"
        store.bot_state_set(key, json.dumps(data))
    if mode in ("timeout", "flood"):
        store.conn.close()
        return
    assert (client.calls if mode in ("missing", "expired") else client.joins) == 5, mode
    assert take_gave_up(account).keys() == {target}
    store.conn.close()
    store = HitStore(path)
    before = client.calls
    assert await run() == "gave_up"
    assert client.calls == before and not take_gave_up(account)
    assert not stopped_chat(store, "other", target)
    panel = BotPanel(store)
    assert "сброшен" in panel.dispatch(f"/retrychat {account} {target}").text
    await run()
    assert client.calls > before
    store.conn.close()


async def main():
    with tempfile.TemporaryDirectory() as root:
        for mode in ("missing", "expired", "denied", "invite", "ejected", "timeout", "flood"):
            await check(str(Path(root) / mode), mode)
    store = HitStore(":memory:")
    for _ in range(5):
        record_access_read(store, "main", "@hidden", Private())
    assert stopped_chat(store, "main", "@hidden")
    store.conn.close()
    print("Остановка после пяти неудач: OK")


if __name__ == "__main__":
    asyncio.run(main())
