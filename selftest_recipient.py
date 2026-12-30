"""Офлайн-проверка с реальной SQLite-сессией Telethon и подменой сети."""
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from telethon.errors import FloodWaitError
from telethon.sessions import SQLiteSession
from telethon.tl.types import User
from core_telegram import Paced, reserve_join
from forwarder import Forwarder
from monitor import HitStore


class Client:
    calls = sends = 0

    async def get_entity(self, target):
        self.calls += 1
        user = User(id=12345, access_hash=67890, username=target[1:])
        self.session.process_entities([user])
        self.session.save()
        return user

    async def forward_messages(self, target, messages):
        self.sends += 1
        raise FloodWaitError(request=None, capture=20101)


async def check(root):
    client = Client()
    db = str(root / "state.sqlite3")
    session = str(root / "user")
    for run in range(2):
        store = HitStore(db)
        client.session = SQLiteSession(session)
        sender = Forwarder(client, "@example_bot", store, Paced(0), account="third")
        sender.scheduled = True
        assert await sender.prepare()
        assert client.calls == 1
        assert sender.target.access_hash == 67890
        hit = dict(chat_key="chat", msg_id=run+1)
        assert await asyncio.wait_for(sender.send(object(), hit), 2) == "limit"
        assert client.sends == 1
        assert len(store.deferred_queue("third")) == run+1
        if run:
            other = Forwarder(client, "@example_bot", store, Paced(0), account="fourth")
            assert await other.prepare() and client.calls == 2
            store.bot_state_set(sender.cache_key, "0:12345")
            assert await sender.prepare() and client.calls == 3
            assert not reserve_join(store, "third", 5)
            assert reserve_join(store, "fourth", 5)
            with patch("core_telegram.time.time", return_value=9999999999):
                assert reserve_join(store, "third", 5)
        else:
            assert all(reserve_join(store, "third", 5) for _ in range(5))
        client.session.close()
        store.conn.close()


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(check(Path(directory)))
    print("Кеш, очередь и дневной лимит: OK")
