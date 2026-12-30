"""Офлайн-проверки совместимости снимков, отметок Telegram и пауз."""
import asyncio
import gzip
import os
import sqlite3
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace as Item
from unittest.mock import patch

from telethon.tl.types import InputPeerChannel, PeerChannel
from core_telegram import Paced
from deploy.r2_state import upload_db, download_db
from monitor import HitStore, Monitor, Source, active_pauses


class Bucket:
    def upload(self, path, key):
        self.data = path.read_bytes()
        return "ok"

    def download(self, key, path):
        path.write_bytes(self.data)
        return "ok"


def snapshots(root):
    bucket = Bucket()
    db = root / "old"
    dest = root / "new"
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE seen(chat_key TEXT,msg_id INTEGER,PRIMARY KEY(chat_key,msg_id))")
    con.executemany("INSERT INTO seen VALUES ('chat',?)", [(1,), (2,), (5,)])
    con.commit()
    con.close()
    bucket.data = db.read_bytes()
    download_db(bucket, dest)
    assert db.read_bytes() == dest.read_bytes()
    with patch.dict(os.environ, RADAR_DB_GZIP="1", RADAR_DB_COMPACT="1"):
        upload_db(bucket, db)
    assert gzip.decompress(bucket.data).startswith(b"SQLite format 3")
    download_db(bucket, dest)
    con = sqlite3.connect(dest)
    assert con.execute("SELECT msg_id FROM seen ORDER BY msg_id").fetchall() == [(1,), (2,), (5,)]
    assert "WITHOUT ROWID" in con.execute("SELECT sql FROM sqlite_master WHERE name='seen'").fetchone()[0]
    con.close()
    original = dest.read_bytes()
    bucket.data = bucket.data[:-8]
    try:
        download_db(bucket, dest)
    except EOFError:
        assert dest.read_bytes() == original
    else:
        raise AssertionError("принят неполный архив")
    with patch.dict(os.environ, RADAR_DB_GZIP="0"):
        upload_db(bucket, dest)
    assert bucket.data == original


class Client:
    def __init__(self):
        self.calls = []

    async def __call__(self, request):
        return Item(dialogs=[Item(peer=PeerChannel(i), top_message=10) for i in (1, 2, 3)])

    async def get_messages(self, entity, limit, **opts):
        self.calls.append(opts)
        if opts.get("reply_to") == 77 and "min_id" in opts:
            raise ValueError("unavailable")
        return [Item(id=opts.get("min_id", 0) + 10, text="", out=False)]


async def check(root):
    store = HitStore(str(root / "test"))
    accounts = [Item(name="third", session="s")]
    store.bot_state_set("forward:flood_until:third:s", "3700")
    store.bot_state_set("forward:send_until:third", "200")
    assert len(active_pauses(store, accounts, 100)) == 2
    assert "00:50:00" in active_pauses(store, accounts, 700)[0]
    assert "04:01:40 МСК" in active_pauses(store, accounts, 700)[0]
    assert not active_pauses(store, accounts, 3700)
    store.conn.execute("INSERT INTO text_seen VALUES ('x','y','2001-01-01')")
    store.optimize_history(72)
    assert not store.conn.execute("SELECT * FROM text_seen").fetchall()
    sources = [Source(f"@chat{i}", catchup=5) for i in range(1, 5)]
    sources[-1].topics = (77, 88)
    client = Client()
    monitor = Monitor(client, store, sources, None, Paced(0, 0), account="third",
                      deadline=time.monotonic() + 120)
    monitor.entities = {s.target: InputPeerChannel(i, 100) for i, s in enumerate(sources, 1)}
    await monitor.catch_up(sources)
    assert len(client.calls) == 5
    await monitor.catch_up(sources)
    assert len(client.calls) == 7
    assert client.calls[-1] == {"min_id": 10, "reverse": True, "reply_to": 88}
    assert store.bot_state_get(monitor._cursor_key(sources[-1], 77)) == "10"
    assert store.bot_state_get(monitor._cursor_key(sources[-1], 88)) == "20"
    store.conn.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        snapshots(Path(directory))
        asyncio.run(check(Path(directory)))
    print("Снимки, интервалы чтения и паузы: OK")
