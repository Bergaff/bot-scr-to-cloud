#!/usr/bin/env python3
"""
Офлайн-тесты мониторинга: аккаунт Telegram и сеть НЕ нужны.
Проверяем матчер (размеченные корпуса + реальный новостной) и весь конвейер
мониторинга на фейковом клиенте: catch-up, дедупликация, SQLite, ссылки, уведомления.

Запуск:  python3 selftest_monitor.py
"""
from __future__ import annotations

import asyncio
import random
import json
import ast
import os
import re
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import sqlite3 as _sqlite3

import core_telegram
from core_telegram import (Paced, call, format_hit, hidden_author_reason,
                           message_link)
import monitor as monitor_module

from matcher import analyze
from forwarder import Forwarder
from monitor import (SCHEMA, HitStore, Monitor, Source, build_parser, find_nested_project,
                     load_config, order_sources, resend_pending, resolve_accounts,
                     resolve_forward_settings, sources_for_account, titles_by_key)

TESTS = Path("tests")
NOW = datetime.now(timezone.utc).replace(microsecond=0)   # свежие тесты: не протухают со временем


def fake_message(mid, text, minutes_ago=0, sender_id=777, out=False):
    return SimpleNamespace(id=mid, text=text, raw_text=None, date=NOW - timedelta(minutes=minutes_ago),
                           sender_id=sender_id, out=out)


class FakeEntity:
    def __init__(self, entity_id, title, username=None):
        self.id, self.title, self.username = entity_id, title, username


class FakeClient:
    """get_entity/get_messages в стиле Telethon."""
    def __init__(self, entity, corpus):
        self.entity, self.corpus, self.calls = entity, corpus, 0

    async def get_entity(self, target):
        self.calls += 1
        if isinstance(target, int):                       # резолв автора сообщения
            return SimpleNamespace(id=target, first_name="Иван", last_name="Тестов", username="ivan_test", title=None)
        return self.entity

    async def get_messages(self, entity, limit=None, **kwargs):
        self.calls += 1
        return list(self.corpus)[:limit] if limit else list(self.corpus)


def section(title: str) -> None:
    print(f"\n── {title} " + "─" * max(0, 66 - len(title)))


async def main() -> None:
    checks: list[tuple[str, bool, str]] = []
    workdir = Path("tests/_tmp")

    # ---------------------------------------------------------- 1. матчер
    pos = [line.strip() for line in (TESTS / "labeled_pos.txt").read_text(encoding="utf-8").splitlines() if line.strip()]
    neg = [line.strip() for line in (TESTS / "labeled_neg.txt").read_text(encoding="utf-8").splitlines() if line.strip()]
    news = []
    for line in (TESTS / "news_corpus.jsonl").read_text(encoding="utf-8").splitlines():
        if line.strip():
            news.append(json.loads(line)["text"])

    found_pos = [t for t in pos if analyze(t).matched]
    missed_pos = [t for t in pos if not analyze(t).matched]
    false_neg = [t for t in neg if analyze(t).matched]
    false_news = [t for t in news if analyze(t, profile="news").matched]

    section("Матчер")
    checks.append((f"объявления найдены: {len(found_pos)}/{len(pos)}", len(found_pos) == len(pos), ""))
    checks.append((f"реклама/новости/вакансии отсеяны: {len(neg) - len(false_neg)}/{len(neg)}", not false_neg, ""))
    checks.append((f"новостной канал (profile=news): ложных {len(false_news)}/{len(news)}",
                   len(false_news) <= max(2, len(news) * 0.02), ""))
    # реальные объявления из чатов (23.09.2026, телефоны и ники убраны): нужны при ОБОИХ порогах —
    # 4 (@travelersminsk) и 5 (остальные чаты)
    real_pos = [json.loads(line)["text"] for line in
                (TESTS / "real_pos.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    for threshold in (4, 5):
        real_missed = [t for t in real_pos if not analyze(t, min_score=threshold).matched]
        checks.append((f"реальные объявления из чатов найдены (порог {threshold}): "
                       f"{len(real_pos) - len(real_missed)}/{len(real_pos)}", not real_missed, ""))
        for text in real_missed:
            print(f"   пропущено (порог {threshold}): {text[:80]!r}")
        neg_missed = [t for t in neg if analyze(t, min_score=threshold).matched]
        checks.append((f"шум и вопросы не проходят при пороге {threshold}: {len(neg) - len(neg_missed)}/{len(neg)}",
                       not neg_missed, ""))
    for text in missed_pos:
        print(f"   пропущено: {text[:80]}")
    for text in false_neg:
        print(f"   ложное: {text[:80]}")

    # категории: попутчики vs посылки vs смешанные + вакансия не проходит
    category_cases = [
        ("19.09 первая половина дня еду Варшава-Минск. Возьму попутчиков.", "ride"),
        ("Еду сегодня в 12.00 Варшава-Минск есть свободные места и место для багажа.", "ride"),
        ("23/09 Рига-Вильнюс-Молодечно Выезд из Риги около 7:00 Посылки, передачи. В ЛС", "parcel"),
        ("24.09 ищу два места Гданьск-Минск. Два чемодана. Пишите в лс.", "ride"),
        ("#водитель 18.09 сегодня Вильнюс - Минск Есть 4 места посылки и передачи +48 576 081 977", "mixed"),
        # реальные сообщения из чатов пользователя
        ("Есть предложение для тех, кто едет мимо Вроцлава в сторону Бялы. Забрать лобовое стекло и довести до Бялы. За оплату", "parcel"),
        ("Добрый день! Ищу место Гродно - Варшава, 20.09, после обеда. Из вещей один чемодан", "ride"),
        ("Сегодня 18.09 еду Варшава - Брест - Минск, есть 1 место. Могу взять документы/передачки.", "mixed"),
        ("Сегодня примерно в 22-23 еду Брест Варшава есть места без предоплаты", "ride"),
    ]
    # проверяем ещё и намерение там, где оно важно
    intent_cases = [
        ("Есть предложение для тех, кто едет мимо Вроцлава. Забрать лобовое стекло и довести до Бялы. За оплату", "request"),
        ("Сегодня примерно в 22-23 еду Брест Варшава есть места без предоплаты", "offer"),
        ("19.09 Ищу место Бобруйск , Минск , Брест - Седлеце 1 чемодан 1 сумка", "request"),
    ]
    bad_intent = [(t, analyze(t).intent) for t, want in intent_cases if analyze(t).intent != want]
    checks.append((f"намерение определено верно: {len(intent_cases) - len(bad_intent)}/{len(intent_cases)}",
                   not bad_intent, str(bad_intent)))
    bad_category = [(t, analyze(t).category) for t, want in category_cases if analyze(t).category != want]
    checks.append((f"категории определены верно: {len(category_cases) - len(bad_category)}/{len(category_cases)}",
                   not bad_category, ""))
    for text, got in bad_category:
        print(f"   категория не та: {got} — {text[:60]}")

    vacancy = ("Нужны водители и перевозчики. Можно работать как на личном автомобиле, так и без машины. "
               "График гибкий, можно совмещать с основной занятостью. По оплате не обижу.")
    checks.append(("вакансия «нужны водители… по оплате не обижу» отсеяна", not analyze(vacancy).matched, ""))

    # ---------- очередь отложенных пересылок: лимит не должен терять находки
    qstore = HitStore(":memory:")
    qmessages = {}

    class QueueClient:
        """Фейковый клиент: forward_messages всегда удаётся, история не нужна."""
        def __init__(self):
            self.sent = []
            self.floods = []
        async def get_entity(self, target):
            return FakeEntity(500500, "parcel_transfer_bot", "parcel_transfer_bot")
        async def forward_messages(self, target, messages=None):
            self.sent.append(messages[0].id)

    def queue_hit(mid, text="Еду Брест-Варшава, возьму передачу"):
        msg = SimpleNamespace(id=mid, text=text, date=NOW, sender_id=1, out=False,
                              chat_id=-1001999, chat_title="Граница BY-LT-PL")
        hit = {"chat_key": "granica_by_lt_pl", "chat_title": "Граница BY-LT-PL",
               "username": "granica_BY_LT_PL", "date": NOW.isoformat(),
               "sender_id": 777, "sender_name": "Дмитрий",
               "chat_id": -1001999, "msg_id": mid, "text": text,
               "link": f"https://t.me/granica_BY_LT_PL/{mid}",
               "score": 9, "category": "parcel", "intent": "offer", "direction": "BY->PL",
               "countries": ["PL"], "hits": ["передачу"],
               "found_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        qstore.save_hit(hit)
        qmessages[mid] = msg
        return msg, hit

    thin = Forwarder(QueueClient(), "@parcel_transfer_bot", qstore, Paced(0), max_per_day=1)
    qmsg1, hit1 = queue_hit(9001)
    qmsg2, hit2 = queue_hit(9002)
    await thin.prepare()
    first = await thin.send(qmsg1, hit1)
    second = await thin.send(qmsg2, hit2)
    checks.append(("при исчерпании лимита находка уходит в очередь, а не теряется",
                   first == "forwarded" and second == "limit"
                   and not qstore.was_forwarded("granica_by_lt_pl", 9002)
                   and qstore.deferred_queue() == [("granica_by_lt_pl", 9002)],
                   f"{first}/{second}, в очереди {qstore.deferred_count()}"))
    checks.append(("отложенная находка не считается отправленной",
                   thin.sent_today == 1 and qstore.forwarded_today() == 1, str(thin.sent_today)))
    checks.append(("статистика видит отложенные",
                   "отложено на добор" in qstore.stats_report() and "сейчас в очереди: 1" in qstore.stats_report(), ""))

    flusher = Forwarder(QueueClient(), "@parcel_transfer_bot", qstore, Paced(0), max_per_day=5)
    await flusher.prepare()

    async def fetch_queued(chat_key, msg_id):
        return qmessages.get(msg_id)

    drain = await flusher.flush_deferred(fetch_queued)
    checks.append(("добор из очереди: отложенное уходит в следующий запуск",
                   drain["sent"] == 1 and drain["leftover"] == 0 and qstore.deferred_count() == 0, str(drain)))
    checks.append(("после добора отметка об отправке стоит",
                   qstore.was_forwarded("granica_by_lt_pl", 9002) and qstore.forwarded_today() == 2,
                   str(qstore.forwarded_today())))

    drain2 = await flusher.flush_deferred(fetch_queued)
    checks.append(("добор не отправляет одно и то же дважды",
                   drain2["sent"] == 0 and flusher.sent_today == 2, str(drain2)))

    # сообщение, которого больше нет: снимаем с очереди, а не копим вечно
    _msg3, hit3 = queue_hit(9003)
    qstore.queue_forward("granica_by_lt_pl", 9003)

    async def fetch_nothing(chat_key, msg_id):
        return None

    drain3 = await flusher.flush_deferred(fetch_nothing)
    checks.append(("пропавшее сообщение снимается с очереди",
                   drain3["gone"] == 1 and qstore.deferred_count() == 0, str(drain3)))

    # ---------- сквозная проверка: Monitor сам добирает очередь при запуске
    mstore = HitStore(":memory:")
    entity = FakeEntity(-1001999888777, "Граница BY-LT-PL", "granica_BY_LT_PL")
    live_message = SimpleNamespace(id=9101, text="Еду Брест-Варшава, возьму передачу", date=NOW,
                                   sender_id=1, out=False, chat_id=-1001999888777,
                                   chat_title="Граница BY-LT-PL")

    class MonClient:
        def __init__(self):
            self.forwarded = []
        async def get_entity(self, target):
            return FakeEntity(500500, "parcel_transfer_bot", "parcel_transfer_bot") \
                if "@parcel" in str(target) else entity
        async def get_messages(self, ent, ids=None, limit=None, **kwargs):
            return live_message if ids else []
        async def forward_messages(self, target, messages=None):
            self.forwarded.append(messages[0].id)

    mon_hit = {"chat_key": "granica_by_lt_pl", "chat_title": "Граница BY-LT-PL",
               "username": "granica_BY_LT_PL", "date": NOW.isoformat(), "sender_id": 777,
               "sender_name": "Дмитрий", "chat_id": -1001999888777, "msg_id": 9101,
               "text": "Еду Брест-Варшава, возьму передачу",
               "link": "https://t.me/granica_BY_LT_PL/9101", "score": 9, "category": "parcel",
               "intent": "offer", "direction": "BY->PL", "countries": ["PL"], "hits": ["передачу"],
               "found_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    mstore.save_hit(mon_hit)
    mstore.queue_forward("granica_by_lt_pl", 9101)

    mon_client = MonClient()
    mforwarder = Forwarder(mon_client, "@parcel_transfer_bot", mstore, Paced(0), max_per_day=10)
    await mforwarder.prepare()
    src = Source(target="@granica_BY_LT_PL", title="Граница BY-LT-PL", profile="chat", min_score=5, catchup=20)
    monitor = Monitor(mon_client, mstore, [src], lambda hit: None, Paced(0), forwarder=mforwarder)
    monitor.entities = {src.target: entity}
    monitor.meta = {src.target: src}
    drained = await monitor.flush_deferred()
    checks.append(("Monitor при запуске первым делом добирает очередь",
                   drained.get("sent") == 1 and mon_client.forwarded == [9101]
                   and mstore.deferred_count() == 0 and mstore.forwarded_today() == 1,
                   f"{drained}, отправлено {mon_client.forwarded}"))
    checks.append(("добранное попало в статистику по своему чату",
                   "granica_by_lt_pl" in mstore.stats_report(), ""))

    # ---------- большая очередь не съедает проход: время на добор ограничено, чтение — пачкой
    bq_store = HitStore(":memory:")
    bq_entity = FakeEntity(-1001999888777, "Граница BY-LT-PL", "granica_BY_LT_PL")
    bq_msgs = {}

    class BatchClient:
        def __init__(self):
            self.forwarded, self.get_calls = [], []
        async def get_entity(self, target):
            return FakeEntity(500500, "parcel_transfer_bot", "parcel_transfer_bot") \
                if "@parcel" in str(target) else bq_entity
        async def get_messages(self, ent, ids=None, limit=None, **kwargs):
            self.get_calls.append(ids)
            if isinstance(ids, list):
                return [bq_msgs.get(i) for i in ids]
            return bq_msgs.get(ids)
        async def forward_messages(self, target, messages=None):
            self.forwarded.append(messages[0].id)

    for mid in range(7001, 7007):
        bq_msgs[mid] = SimpleNamespace(id=mid, text="Еду Брест-Варшава, возьму передачу", date=NOW,
                                       sender_id=1, out=False, chat_id=-1001999888777,
                                       chat_title="Граница BY-LT-PL")
        bq_store.save_hit(dict(mon_hit, msg_id=mid, link=f"https://t.me/granica_BY_LT_PL/{mid}"))
        bq_store.queue_forward("granica_by_lt_pl", mid)
    del bq_msgs[7006]                       # это сообщение автор удалил

    bq_client = BatchClient()
    bq_fwd = Forwarder(bq_client, "@parcel_transfer_bot", bq_store, Paced(0), max_per_day=100)
    await bq_fwd.prepare()
    bq_src = Source(target="@granica_BY_LT_PL", title="Граница BY-LT-PL", profile="chat", min_score=5, catchup=20)
    bq_mon = Monitor(bq_client, bq_store, [bq_src], lambda hit: None, Paced(0), forwarder=bq_fwd)
    bq_mon.entities = {bq_src.target: bq_entity}
    bq_mon.meta = {bq_src.target: bq_src}
    bq_result = await bq_mon.flush_deferred()
    checks.append(("добор читает очередь пачкой: 6 сообщений — один запрос в Telegram, а не шесть",
                   len(bq_client.get_calls) == 1 and len(bq_client.get_calls[0]) == 6, str(bq_client.get_calls)))
    checks.append(("добор пачкой: пять ушло, удалённое списано, очередь пуста",
                   bq_result.get("sent") == 5 and bq_result.get("gone") == 1
                   and bq_store.deferred_count() == 0 and bq_client.forwarded == [7001, 7002, 7003, 7004, 7005],
                   str(bq_result)))

    # время вышло: добор останавливается, остаток очереди цел
    tb_store = HitStore(":memory:")
    for mid in range(7101, 7106):
        bq_msgs[mid] = SimpleNamespace(id=mid, text="Еду Брест-Варшава, возьму передачу", date=NOW,
                                       sender_id=1, out=False, chat_id=-1001999888777,
                                       chat_title="Граница BY-LT-PL")
        tb_store.save_hit(dict(mon_hit, msg_id=mid, link=f"https://t.me/granica_BY_LT_PL/{mid}"))
        tb_store.queue_forward("granica_by_lt_pl", mid)
    tb_client = BatchClient()
    tb_fwd = Forwarder(tb_client, "@parcel_transfer_bot", tb_store, Paced(0), max_per_day=100)
    await tb_fwd.prepare()
    stops = iter([False, False, True, True, True, True, True])
    tb_result = await tb_fwd.flush_deferred(
        lambda k, m: asyncio.sleep(0, result=bq_msgs.get(m)), should_stop=lambda: next(stops))
    checks.append(("добор вышел по времени: отправлено 2, остальные 3 ждут следующего прохода",
                   tb_result["sent"] == 2 and tb_result["leftover"] == 3 and tb_result["timeboxed"] is True
                   and tb_store.deferred_count() == 3, str(tb_result)))

    # бюджет прохода почти исчерпан (осталось меньше 30 с): добор не начинается вовсе
    ob_store = HitStore(":memory:")
    ob_store.save_hit(dict(mon_hit, msg_id=7201, link="https://t.me/granica_BY_LT_PL/7201"))
    ob_store.queue_forward("granica_by_lt_pl", 7201)
    bq_msgs[7201] = SimpleNamespace(id=7201, text="Еду Брест-Варшава, возьму передачу", date=NOW,
                                    sender_id=1, out=False, chat_id=-1001999888777,
                                    chat_title="Граница BY-LT-PL")
    ob_client = BatchClient()
    ob_fwd = Forwarder(ob_client, "@parcel_transfer_bot", ob_store, Paced(0), max_per_day=100)
    await ob_fwd.prepare()
    ob_mon = Monitor(ob_client, ob_store, [bq_src], lambda hit: None, Paced(0), forwarder=ob_fwd,
                     deadline=time.monotonic() + 10)
    ob_mon.entities = {bq_src.target: bq_entity}
    ob_mon.meta = {bq_src.target: bq_src}
    ob_result = await ob_mon.flush_deferred()
    checks.append(("мало времени до конца бюджета: добор уступает место остальному проходу",
                   ob_result.get("sent") == 0 and ob_result.get("timeboxed") is True
                   and ob_store.deferred_count() == 1 and not ob_client.forwarded, str(ob_result)))

    # ---------- скрытые авторы («hidden by user»): такие не пересылаем
    from telethon.tl import types as _t

    def forwarded_message(mid, text, from_id=None, from_name=None, saved_name=None):
        fwd = _t.MessageFwdHeader(date=NOW, from_id=from_id, from_name=from_name,
                                 saved_from_name=saved_name)
        return SimpleNamespace(id=mid, text=text, date=NOW, sender_id=None, out=False,
                               chat_id=-1001999888777, chat_title="Граница BY-LT-PL",
                               fwd_from=fwd, reply_to=None, action=None)

    hid_entity = FakeEntity(-1001999888777, "Граница BY-LT-PL", "granica_BY_LT_PL")
    hid_source = Source(target="@granica_BY_LT_PL", title="Граница BY-LT-PL", profile="chat",
                        min_score=4, catchup=10)

    class HidClient:
        """Минимальный клиент: нужен только для разрешения имени автора."""
        async def get_entity(self, target):
            return FakeEntity(777, "Иван Тестов", "ivan_test")

    async def hid_notify(hit):
        return True

    hidden_store = HitStore(":memory:")
    hidden_monitor = Monitor(HidClient(), hidden_store, [hid_source], hid_notify, Paced(0),
                             dedup_scope="chat", dedup_window=0)
    hidden_monitor.entities = {hid_source.target: hid_entity}
    hidden_monitor.meta = {hid_source.target: hid_source}

    # как в примере: «Forwarded from Olga OlgaB_O» без идентификатора автора
    # ровно как в примере: «Forwarded from Olga OlgaB_O», без идентификатора (peer-id = 0)
    hidden_msg = forwarded_message(
        9300, "Лечу 10/10 Москва - Подгорица. Лекарства, документы, посылки. Оплата по факту получения.",
        from_name="Olga OlgaB_O")
    checks.append(("скрытый автор распознаётся по forward без id (имя есть, аккаунта нет)",
                   hidden_author_reason(hidden_msg) is not None, str(hidden_author_reason(hidden_msg))))
    result = await hidden_monitor.process_message(hidden_msg, hid_source)
    checks.append(("сообщение от скрытого автора не сохраняется и не пересылается",
                   result is None and hidden_monitor.counter["hidden"] == 1
                   and "0 совпадений" in hidden_store.stats()
                   and hidden_store.pending_count() == 0,
                   f"hidden={hidden_monitor.counter['hidden']}, в базе {hidden_store.stats()}"))

    # обычный forward от пользователя (id есть) — пропускать нельзя
    normal_fwd = forwarded_message(
        9301, "Еду Брест-Варшава, возьму передачу и документы",
        from_id=_t.PeerUser(user_id=8824170368))
    checks.append(("forward от обычного пользователя не считается скрытым",
                   hidden_author_reason(normal_fwd) is None, ""))
    kept = await hidden_monitor.process_message(normal_fwd, hid_source)
    checks.append(("forward от пользователя с открытым профилем доходит до базы",
                   kept is not None and hidden_monitor.counter["hidden"] == 1,
                   f"hidden={hidden_monitor.counter['hidden']}, saved={hidden_monitor.counter['saved']}"))

    # forward из канала — тоже нормально (новостные каналы так и пересылают)
    channel_fwd = forwarded_message(
        9302, "Еду Минск-Варшава 20.09, есть места для посылок",
        from_id=_t.PeerChannel(channel_id=1234567890))
    checks.append(("forward из канала не считается скрытым автором",
                   hidden_author_reason(channel_fwd) is None, ""))
    await hidden_monitor.process_message(channel_fwd, hid_source)
    checks.append(("forward из канала попадает в находки",
                   hidden_monitor.counter["saved"] == 2, str(hidden_monitor.counter["saved"])))

    # обычное сообщение (не forward) — фильтр не вмешивается
    plain = fake_message(9303, "Еду Брест-Варшава, возьму посылку и документы")
    checks.append(("обычное сообщение фильтр скрытых авторов не трогает",
                   hidden_author_reason(plain) is None, ""))
    await hidden_monitor.process_message(plain, hid_source)
    checks.append(("обычное сообщение проходит дальше фильтра",
                   hidden_monitor.counter["saved"] == 3, str(hidden_monitor.counter["saved"])))

    # скрытый источник (saved_from_name)
    saved_hidden = forwarded_message(9304, "Нужно передать документы в Вильнюс, кто едет?",
                                     saved_name="Скрытый источник")
    checks.append(("пересылка из скрытого источника тоже отсекается",
                   hidden_author_reason(saved_hidden) is not None, str(hidden_author_reason(saved_hidden))))

    # --keep-hidden возвращает такие сообщения
    keep_store = HitStore(":memory:")
    keep_monitor = Monitor(HidClient(), keep_store, [hid_source], hid_notify, Paced(0),
                           dedup_scope="chat", dedup_window=0, keep_hidden=True)
    keep_monitor.entities = {hid_source.target: hid_entity}
    keep_monitor.meta = {hid_source.target: hid_source}
    kept_hidden = await keep_monitor.process_message(
        forwarded_message(9305, "Лечу Москва - Подгорица, возьму посылки и документы",
                          from_name="Olga OlgaB_O"),
        hid_source)
    checks.append(("с --keep-hidden сообщение от скрытого автора не отсекается",
                   kept_hidden is not None and keep_monitor.counter["hidden"] == 0
                   and "1 совпадений" in keep_store.stats(), str(keep_monitor.counter)))

    # отчёт и пульс
    hidden_store.bump_stats("granica_by_lt_pl", hidden=3)
    report_text = hidden_store.stats_report()
    checks.append(("в статистике есть строка про скрытых авторов",
                   "скрытых авторов" in report_text and "hidden by user" in report_text,
                   [l for l in report_text.splitlines() if "скрыт" in l][:1]))
    pulse_text = hidden_monitor.heartbeat_text()
    checks.append(("пульс показывает, сколько скрытых авторов отсеяно",
                   "скрытых авторов 1" in pulse_text, pulse_text))
    checks.append(("фильтр скрытых не срабатывает, когда отключён флагом",
                   "скрытых авторов" not in keep_monitor.heartbeat_text(),
                   keep_monitor.heartbeat_text()))

    # ---------- настройки пересылки: флаги не должны перекрывать конфиг «по умолчанию»
    parser = build_parser()
    bare = parser.parse_args([])
    checks.append(("у флагов пересылки нет собственных значений по умолчанию",
                   bare.forward_max_per_day is None and bare.forward_mode is None
                   and bare.forward_fallback is None and bare.forward_to is None,
                   f"лимит={bare.forward_max_per_day}, режим={bare.forward_mode}, "
                   f"fallback={bare.forward_fallback}"))

    fwd_defaults = {"forward": {"to": "@bot", "mode": "copy", "max_per_day": 180, "fallback": "skip"}}
    effective = resolve_forward_settings(bare, fwd_defaults)
    checks.append(("без флагов берётся всё из sources.yaml (был баг: всегда 100)",
                   effective == {"to": "@bot", "mode": "copy", "max_per_day": 180, "fallback": "skip"},
                   str(effective)))

    overridden = resolve_forward_settings(
        parser.parse_args(["--forward-max-per-day", "250", "--forward-mode", "forward"]), fwd_defaults)
    checks.append(("явно указанный флаг важнее конфига",
                   overridden["max_per_day"] == 250 and overridden["mode"] == "forward"
                   and overridden["fallback"] == "skip", str(overridden)))

    empty_cfg = resolve_forward_settings(bare, {})
    checks.append(("если в конфиге нет forward — встроенные значения (100/forward/link)",
                   empty_cfg == {"to": None, "mode": "forward", "max_per_day": 100, "fallback": "link"},
                   str(empty_cfg)))

    zero = resolve_forward_settings(parser.parse_args(["--forward-max-per-day", "0"]), fwd_defaults)
    checks.append(("лимит 0 (без ограничения) не подменяется значением из конфига",
                   zero["max_per_day"] == 0, str(zero)))

    # ---------- диагностика конфига: какой файл прочитан, не расходятся ли YAML и JSON
    import contextlib
    import io as _io

    diag_dir = workdir / "diag"
    diag_dir.mkdir(parents=True, exist_ok=True)
    (diag_dir / "sources.yaml").write_text(
        "forward:\n  to: \"@parcel_transfer_bot\"\n  max_per_day: 150\n"
        "sources:\n  - target: \"@one\"\n  - target: \"@two\"\n", encoding="utf-8")
    (diag_dir / "sources.json").write_text(json.dumps({
        "forward": {"max_per_day": 100}, "sources": [{"target": "@one"}]}, ensure_ascii=False),
        encoding="utf-8")

    buffer = _io.StringIO()
    with contextlib.redirect_stderr(buffer):
        diag_defaults, diag_sources = load_config(str(diag_dir / "sources.yaml"))
    diag_out = buffer.getvalue()
    checks.append(("в логе видно, какой конфиг прочитан и какой лимит взят",
                   "конфиг:" in diag_out and "sources.yaml" in diag_out
                   and "лимит пересылок 150/сутки" in diag_out and "источников 2" in diag_out,
                   diag_out.strip().splitlines()[0]))
    checks.append(("предупреждение, когда sources.json рядом расходится с YAML",
                   "не совпадает" in diag_out and "100 против 150" in diag_out,
                   [line for line in diag_out.splitlines() if "не совпадает" in line][:1]))
    checks.append(("после запуска известен путь конфига (для --doctor)",
                   str(monitor_module.LAST_CONFIG_PATH).endswith("sources.yaml"),
                   str(monitor_module.LAST_CONFIG_PATH)))

    # вложенная копия проекта (след распаковки архива «в себя»)
    nested_root = workdir / "nested"
    nested_root.mkdir(parents=True, exist_ok=True)
    (nested_root / "monitor.py").write_text("# копия\n", encoding="utf-8")
    (nested_root / "sources.yaml").write_text("sources: []\n", encoding="utf-8")
    inside = nested_root / "telegram-scraper"
    inside.mkdir(exist_ok=True)
    (inside / "monitor.py").write_text("# копия\n", encoding="utf-8")
    (inside / "sources.yaml").write_text("sources: []\n", encoding="utf-8")
    found_nested = find_nested_project(nested_root)
    checks.append(("--doctor находит вложенную копию проекта",
                   found_nested == [inside], str(found_nested)))
    checks.append(("обычная папка не подозревается во вложенной копии",
                   find_nested_project(workdir / "diag") == [], ""))

    # ---------- смена суток в живом режиме: лимит обнуляется, очередь добирается сама
    night_store = HitStore(":memory:")
    night_msg = SimpleNamespace(id=9200, text="Еду Брест-Варшава, возьму передачу", date=NOW,
                                sender_id=1, out=False, chat_id=-1001999888777,
                                chat_title="Граница BY-LT-PL")

    class NightClient:
        def __init__(self):
            self.forwarded = []
        async def get_entity(self, target):
            return FakeEntity(500500, "parcel_transfer_bot", "parcel_transfer_bot") \
                if "@parcel" in str(target) else entity
        async def get_messages(self, ent, ids=None, limit=None, **kwargs):
            return night_msg if ids else []
        async def forward_messages(self, target, messages=None):
            self.forwarded.append(messages[0].id)

    night_hit = {"chat_key": "granica_by_lt_pl", "chat_title": "Граница BY-LT-PL",
                 "username": "granica_BY_LT_PL", "date": NOW.isoformat(), "sender_id": 777,
                 "sender_name": "Дмитрий", "chat_id": -1001999888777, "msg_id": 9200,
                 "text": "Еду Брест-Варшава, возьму передачу",
                 "link": "https://t.me/granica_BY_LT_PL/9200", "score": 9, "category": "parcel",
                 "intent": "offer", "direction": "BY->PL", "countries": ["PL"], "hits": ["передачу"],
                 "found_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    night_store.save_hit(night_hit)
    night_store.queue_forward("granica_by_lt_pl", 9200)

    night_client = NightClient()
    night_forwarder = Forwarder(night_client, "@parcel_transfer_bot", night_store, Paced(0),
                                max_per_day=1)
    await night_forwarder.prepare()
    night_forwarder.sent_today = 1              # лимит выработан ещё вчера
    night_forwarder.stopped_reason = "daily_limit"
    night_source = Source(target="@granica_BY_LT_PL", title="Граница BY-LT-PL", profile="chat",
                          min_score=4, catchup=10)
    async def night_notify(hit):        # локально: silent определяется ниже по файлу
        return True

    night_monitor = Monitor(night_client, night_store, [night_source], night_notify, Paced(0),
                            forwarder=night_forwarder, heartbeat_minutes=1)
    night_monitor.entities = {night_source.target: entity}
    night_monitor.meta = {night_source.target: night_source}

    drained_night = await night_monitor.on_new_day()
    checks.append(("смена суток: лимит обнуляется и очередь добирается без перезапуска",
                   drained_night.get("sent") == 1 and night_client.forwarded == [9200]
                   and night_store.deferred_count() == 0, str(drained_night)))
    checks.append(("смена суток: остановка по лимиту снимается",
                   night_forwarder.stopped_reason is None and night_forwarder.sent_today == 1,
                   f"sent_today={night_forwarder.sent_today}, stop={night_forwarder.stopped_reason}"))

    # пульс предупреждает, что лимит на сегодня выбран
    night_forwarder.sent_today = 1
    checks.append(("пульс поясняет, что дневной лимит выбран и обнулится в полночь",
                   "лимит обнулится в 00:00" in night_monitor.heartbeat_text(),
                   night_monitor.heartbeat_text()))

    # суточный цикл работает и корректно останавливается
    daily_task = asyncio.create_task(night_monitor._daily_loop())
    await asyncio.sleep(0.1)
    daily_task.cancel()
    try:
        await daily_task
    except asyncio.CancelledError:
        pass
    checks.append(("суточный цикл останавливается без ошибок", daily_task.cancelled(), ""))

    # ---------- сутки считаются по местной полуночи
    daystore = HitStore(":memory:")
    boundary = datetime.fromisoformat(HitStore.day_start_utc())
    now_local = datetime.now().astimezone()
    checks.append(("начало суток = местная полночь",
                   boundary.astimezone().hour == 0 and boundary.astimezone().minute == 0
                   and boundary.astimezone().date() == now_local.date(), HitStore.day_start_utc()))

    local_midnight = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday_late = (local_midnight - timedelta(minutes=30)).astimezone(timezone.utc).isoformat(timespec="seconds")
    today_early = (local_midnight + timedelta(minutes=30)).astimezone(timezone.utc).isoformat(timespec="seconds")
    daystore.conn.execute("INSERT OR REPLACE INTO forwarded (chat_key, msg_id, ok, mode, error, at) "
                                       "VALUES (?, ?, 1, 'forwarded', '', ?)",
                          ("granica_by_lt_pl", 8001, yesterday_late))
    daystore.conn.execute("INSERT OR REPLACE INTO forwarded (chat_key, msg_id, ok, mode, error, at) "
                                       "VALUES (?, ?, 1, 'forwarded', '', ?)",
                          ("granica_by_lt_pl", 8002, today_early))
    daystore.conn.commit()
    checks.append(("в счётчик суток попадает только сегодняшнее по местному времени",
                   daystore.forwarded_today() == 1, str(daystore.forwarded_today())))

    # старая база без колонки deferred должна мигрировать, а не падать
    legacy_path = ":memory:"
    legacy = _sqlite3.connect(legacy_path)
    legacy_schema = SCHEMA.replace("    deferred    INTEGER DEFAULT 0," + chr(10), "")
    assert "deferred" not in legacy_schema, "тест миграции: колонка не убрана из старой схемы"
    legacy.executescript(legacy_schema)
    legacy.commit()
    old_store = HitStore.__new__(HitStore)
    old_store.path, old_store.conn = legacy_path, legacy
    old_store._migrate()
    columns_after = {row[1] for row in legacy.execute("PRAGMA table_info(stats)")}
    checks.append(("старая база догоняет схему (ALTER TABLE)", "deferred" in columns_after, str(sorted(columns_after))))

    # приватные ссылки-приглашения: ключ, отображение, авто-подписка
    from core_telegram import invite_hash, resolve_targets

    checks.append(("invite_hash достаёт hash из ссылки",
                   invite_hash("https://t.me/+CmQyl50rf-NlODFi") == "CmQyl50rf-NlODFi"
                   and invite_hash("https://t.me/joinchat/AbCdEf") == "AbCdEf"
                   and invite_hash("@travelersminsk") is None, ""))

    invite_source = Source(target="https://t.me/+CmQyl50rf-NlODFi", title="Приватный", profile="chat", min_score=4)
    invite_key = Monitor.chat_key(None, invite_source)
    checks.append(("приватный чат получает отдельный ключ и метку",
                   invite_key == "invite:CmQyl50rf-NlODFi"
                   and HitStore._chat_ref(invite_key) == "+CmQyl50rf-NlODFi", invite_key))

    class InviteClient:
        """Не участник: get_entity падает, ImportChatInvite возвращает чат."""
        def __init__(self, already_member=False):
            self.joined, self.already_member = [], already_member
        async def get_entity(self, target):
            if self.already_member:
                return FakeEntity(-1001999888777, "Приватный чат", None)
            raise ValueError("Cannot get entity from a channel (or group) that you are not part of. "
                             "Join the group and retry")
        async def __call__(self, request):
            self.joined.append(request)
            return SimpleNamespace(chats=[FakeEntity(-1001999888777, "Приватный чат", None)])

    invite_client = InviteClient()
    resolved = await resolve_targets(invite_client, ["https://t.me/+CmQyl50rf-NlODFi"], Paced(0), auto_join=True)
    checks.append(("--auto-join: подписка по приглашению и разрешение чата",
                   len(resolved) == 1 and len(invite_client.joined) == 1, f"подписок: {len(invite_client.joined)}"))

    no_join_client = InviteClient()
    resolved2 = await resolve_targets(no_join_client, ["https://t.me/+CmQyl50rf-NlODFi"], Paced(0), auto_join=False)
    checks.append(("без --auto-join чат не разрешается и не подписывает",
                   resolved2 == {} and not no_join_client.joined, ""))

    already_client = InviteClient(already_member=True)
    resolved3 = await resolve_targets(already_client, ["https://t.me/+CmQyl50rf-NlODFi"], Paced(0), auto_join=True)
    checks.append(("если аккаунт уже в чате — подписка не нужна",
                   len(resolved3) == 1 and not already_client.joined, ""))

    # пачка приглашений: за проход вступаем не больше лимита, остальное — в следующий раз
    batch_client = InviteClient()
    batch_links = [f"https://t.me/joinchat/Hash{i}" for i in range(5)]
    batch = await resolve_targets(batch_client, batch_links, Paced(0), auto_join=True)
    checks.append(("пачка приглашений: за проход вступаем не больше 3, остальные ждут следующего",
                   len(batch) == 3 and len(batch_client.joined) == 3, f"подписок: {len(batch_client.joined)}"))
    batch_all = await resolve_targets(InviteClient(already_member=True), batch_links, Paced(0), auto_join=True)
    checks.append(("лимит вступлений не мешает чатам, где аккаунт уже состоит", len(batch_all) == 5, ""))

    # публичные чаты: аккаунт вступает сам, заявку подаёт и не повторяет её каждый проход
    class Channel(FakeEntity):
        def __init__(self, entity_id, title, username=None, left=True):
            super().__init__(entity_id, title, username)
            self.left = left

    class PublicClient:
        """get_entity отдаёт канал; JoinChannelRequest ведёт себя по сценарию."""
        def __init__(self, left=True, join_error=None, member=None):
            self.left, self.join_error, self.joins, self.member = left, join_error, [], member
        async def get_entity(self, target):
            return Channel(-100500, "Публичный чат " + target, target.lstrip("@"), left=self.left)
        async def __call__(self, request):
            if type(request).__name__ == "GetParticipantRequest":      # проверка «я участник?»
                if self.member:
                    return SimpleNamespace(participant=object())
                raise type("UserNotParticipantError", (Exception,), {})("not in")
            self.joins.append(request)
            if self.join_error:
                raise type(self.join_error, (Exception,), {})("boom")
            return SimpleNamespace(chats=[Channel(-100500, "Вступили", "x", left=False)])

    pub_store = HitStore(":memory:")
    pub_client = PublicClient()
    pub_rep: dict = {}
    pub_res = await resolve_targets(pub_client, ["@pubchat"], Paced(0), auto_join=True, report=pub_rep,
                                    memory=pub_store, account="second")
    checks.append(("публичный чат, где аккаунта нет: радар вступает сам и читает его",
                   len(pub_client.joins) == 1 and "@pubchat" in pub_res
                   and pub_rep["@pubchat"] == ("ok", "вступил в этом проходе"), str(pub_rep)))
    member_client = PublicClient(left=False)
    await resolve_targets(member_client, ["@pubchat"], Paced(0), auto_join=True, memory=pub_store, account="second")
    checks.append(("аккаунт уже в чате — вступление не вызывается", not member_client.joins, ""))
    nojoin_client = PublicClient()
    await resolve_targets(nojoin_client, ["@pubchat"], Paced(0), auto_join=False)
    checks.append(("без --auto-join радар никуда не вступает", not nojoin_client.joins, ""))
    req_store = HitStore(":memory:")
    req_client = PublicClient(join_error="InviteRequestSentError")
    req_rep: dict = {}
    await resolve_targets(req_client, ["@closed"], Paced(0), auto_join=True, report=req_rep, memory=req_store, account="main")
    req_rep2: dict = {}
    await resolve_targets(req_client, ["@closed"], Paced(0), auto_join=True, report=req_rep2, memory=req_store, account="main")
    checks.append(("чат с одобрением: заявка подаётся один раз, повторно сутки не подаётся",
                   req_rep["@closed"][0] == "requested" and "одобрения" in req_rep["@closed"][1]
                   and req_rep2["@closed"][0] == "pending" and len(req_client.joins) == 1, str(req_rep2)))
    stale = json.loads(req_store.bot_state_get("join:main:@closed"))
    stale["ts"] = (datetime.now(timezone.utc) - timedelta(hours=25)).isoformat(timespec="seconds")
    req_store.bot_state_set("join:main:@closed", json.dumps(stale))
    await resolve_targets(req_client, ["@closed"], Paced(0), auto_join=True, memory=req_store, account="main")
    checks.append(("через сутки заявка подаётся заново (вдруг админ не заметил)", len(req_client.joins) == 2, ""))
    # цикл «вступил -> Telegram снова не участник»: вступаем один раз, а не каждые 10 минут
    loop_store = HitStore(":memory:")
    loop_client = PublicClient()
    loop_reps: list[dict] = []
    for _ in range(4):
        rep_i: dict = {}
        await resolve_targets(loop_client, ["@batumi"], Paced(0), auto_join=True, report=rep_i,
                              memory=loop_store, account="second")
        loop_reps.append(rep_i)
    checks.append(("вступил, а Telegram всё ещё «не участник»: вступление не повторяется каждый проход",
                   len(loop_client.joins) == 1 and loop_reps[0]["@batumi"][1] == "вступил в этом проходе"
                   and all(r["@batumi"][0] == "error" and "вступил недавно" in r["@batumi"][1] for r in loop_reps[1:]),
                   str(loop_reps[-1])))
    stale_j = json.loads(loop_store.bot_state_get("join:second:@batumi"))
    stale_j["ts"] = (datetime.now(timezone.utc) - timedelta(hours=25)).isoformat(timespec="seconds")
    loop_store.bot_state_set("join:second:@batumi", json.dumps(stale_j))
    await resolve_targets(loop_client, ["@batumi"], Paced(0), auto_join=True, memory=loop_store, account="second")
    checks.append(("через сутки вступление пробуется ещё раз", len(loop_client.joins) == 2, ""))
    keep_client = PublicClient(left=False)
    await resolve_targets(keep_client, ["@batumi"], Paced(0), auto_join=True, memory=loop_store, account="second")
    checks.append(("пока вступление свежее, память о нём не стирается, даже если чат уже виден участником",
                   json.loads(loop_store.bot_state_get("join:second:@batumi")).get("code") == "joined", ""))
    already_rep: dict = {}
    await resolve_targets(PublicClient(join_error="UserAlreadyParticipantError"), ["@z"], Paced(0), auto_join=True,
                          report=already_rep, memory=HitStore(":memory:"), account="second")
    checks.append(("«уже участник»: это не «вступил», сообщения в бот не будет",
                   already_rep["@z"][0] == "ok" and not already_rep["@z"][1].startswith("вступил"), str(already_rep)))
    many_client = PublicClient()
    many_rep: dict = {}
    await resolve_targets(many_client, [f"@c{i}" for i in range(5)], Paced(0), auto_join=True, report=many_rep,
                          memory=HitStore(":memory:"), account="main")
    checks.append(("публичные чаты тоже в лимите «не больше 3 вступлений за проход», остальные ждут",
                   len(many_client.joins) == 3 and sorted(v[0] for v in many_rep.values()).count("deferred") == 2, ""))
    full_client = PublicClient(join_error="ChannelsTooMuchError")
    full_rep: dict = {}
    await resolve_targets(full_client, ["@x"], Paced(0), auto_join=True, report=full_rep, memory=HitStore(":memory:"))
    checks.append(("предел чатов у аккаунта объясняется человеческим текстом",
                   full_rep["@x"][0] == "error" and "500" in full_rep["@x"][1], str(full_rep)))
    spoken: list[str] = []
    class SpyService:
        async def send(self, text, key="", force=False):
            spoken.append(text)
            return True
    await monitor_module.announce_joins(SpyService(), "second", [Source(target="@closed", title="Закрытый"),
                                                                   Source(target="@pubchat", title="Публичный")],
                                        pub_res, {"@closed": ("requested", "x"), "@pubchat": ("ok", "вступил в этом проходе"),
                                                  "@other": ("ok", "")})
    checks.append(("в бот приходят сообщения: заявка подана и вступил (про обычные чаты — молчим)",
                   len(spoken) == 2 and "подал заявку" in spoken[0] and "вступил" in spoken[1], str(spoken)[:100]))
    spoken.clear()
    for _ in range(2):
        await monitor_module.announce_joins(SpyService(), "second", [Source(target="@batumi", title="Батуми")], {},
                                            {"@batumi": ("error", "вступил недавно, но Telegram снова …")})
    checks.append(("цикл вступления: в бот уходит понятное предупреждение (без force: ключ гасит повторы)",
                   len(spoken) == 2 and "антибот" in spoken[0], str(spoken)[:80]))
    # приватные ссылки-приглашения: не проверять каждую ссылку каждый проход (Telegram ставит FloodWait на 4 минуты)
    from core_telegram import FloodWaitTooLong as _FWTL, take_join_failures as _tjf
    class InvClient:
        def __init__(self, mode="notpart", ids_ok=True):
            self.mode, self.calls, self.id_calls, self.imports, self.ids_ok = mode, [], [], [], ids_ok
        async def get_entity(self, target):
            if isinstance(target, (list, tuple, int)):
                self.id_calls.append(target)
                if not self.ids_ok:
                    raise ValueError("нет в кэше")
                return [Channel(-100000 - i, f"Чат {i}", None, left=False) for i, _t in enumerate(target)] \
                    if isinstance(target, (list, tuple)) else Channel(-100000, "Чат", None, left=False)
            self.calls.append(target)
            if self.mode == "flood":
                raise _FWTL("get_entity: Telegram просит ждать 238 с, а в бюджете осталось 45 с")
            if self.mode == "expired":
                raise type("InviteHashExpiredError", (Exception,), {})("expired")
            raise ValueError("Cannot get entity from a channel (or group) that you are not part of. Join the group and retry")
        async def __call__(self, request):
            self.imports.append(request)
            return SimpleNamespace(chats=[Channel(-100777, "Вступили", None, left=False)])
    _tjf("third")
    flood_client = InvClient("flood")
    flood_rep: dict = {}
    await resolve_targets(flood_client, ["https://t.me/+AAAA1111", "https://t.me/+BBBB2222", "https://t.me/+CCCC3333"],
                          Paced(0), auto_join=True, report=flood_rep, memory=HitStore(":memory:"), account="third")
    checks.append(("FloodWait на проверке приглашения: пропускаем остальные приглашения без запросов, это не поломка чата и снимка нет",
                   len(flood_client.calls) == 1 and all(v[0] == "deferred" for v in flood_rep.values())
                   and _tjf("third") == {}, str(flood_rep)[:120]))
    exp_store = HitStore(":memory:")
    exp_client = InvClient("expired")
    exp_rep: dict = {}
    await resolve_targets(exp_client, ["https://t.me/+DEAD0001"], Paced(0), auto_join=True, report=exp_rep,
                          memory=exp_store, account="sixth")
    exp_fail = _tjf("sixth")
    await resolve_targets(exp_client, ["https://t.me/+DEAD0001"], Paced(0), auto_join=True, report={}, memory=exp_store, account="sixth")
    checks.append(("устаревшая ссылка-приглашение: сразу понятная ошибка «нужна новая» и не проверяется заново каждый проход",
                   exp_rep["https://t.me/+DEAD0001"][0] == "error" and "нужна новая" in exp_rep["https://t.me/+DEAD0001"][1]
                   and len(exp_client.calls) == 1 and list(exp_fail) == ["https://t.me/+DEAD0001"], str(exp_rep)[:120]))
    many_client = InvClient("notpart")
    many_rep: dict = {}
    many_targets = [f"https://t.me/+LINK{i:04d}" for i in range(6)]
    await resolve_targets(many_client, many_targets, Paced(0), auto_join=True, report=many_rep,
                          memory=HitStore(":memory:"), account="fourth", max_joins=2)
    checks.append(("много приглашений: за проход проверяются и вступаются только в пределах лимита, остальные отложены без запросов",
                   len(many_client.imports) == 2 and len(many_client.calls) == 2
                   and sum(1 for v in many_rep.values() if v[0] == "deferred") == 4, str(many_rep)[:140]))
    # чаты, где аккаунт уже был: одним запросом по id из прошлого прохода, без проверки ссылок
    ids_store = HitStore(":memory:")
    monitor_module._state_put(ids_store, "account:fifth:chats", {"items": [
        {"target": "https://t.me/+KNOWN001", "status": "ok", "id": -1001111111111},
        {"target": "https://t.me/+KNOWN002", "status": "ok", "id": -1002222222222}]})
    ids_client = InvClient("notpart")
    ids_res = await resolve_targets(ids_client, ["https://t.me/+KNOWN001", "https://t.me/+KNOWN002"], Paced(0),
                                    auto_join=True, report={}, memory=ids_store, account="fifth")
    checks.append(("приватные чаты, где аккаунт уже есть: находятся одним запросом по id, ссылки не проверяются",
                   len(ids_client.id_calls) == 1 and not ids_client.calls and len(ids_res) == 2, str(ids_client.id_calls)))
    ids_client2 = InvClient("notpart", ids_ok=False)
    ids_rep2: dict = {}
    await resolve_targets(ids_client2, ["https://t.me/+KNOWN001"], Paced(0), auto_join=True, report=ids_rep2,
                          memory=ids_store, account="fifth")
    checks.append(("по id не нашлось (кэш сессии пуст) — обычный путь по ссылке, ничего не ломается",
                   len(ids_client2.calls) == 1, str(ids_rep2)[:100]))
    # заявки на вступление: после 5 подач без ответа админа больше не подаём (вступит сам пользователь, с другого аккаунта)
    import json as _json_req
    from core_telegram import JOIN_REQUEST_LIMIT as _LIM, _memo_key as _mkey, take_gave_up as _tgu
    def _age_memo(store_, account_, target_):
        raw_ = _json_req.loads(store_.bot_state_get(_mkey(account_, target_)))
        raw_["ts"] = "2020-01-01T00:00:00+00:00"
        store_.bot_state_set(_mkey(account_, target_), _json_req.dumps(raw_))
    class RequestClient:
        def __init__(self, member=False):
            self.imports, self.member = [], member
        async def get_entity(self, target):
            if self.member:
                return Channel(-100888, "Вступили", None, left=False)
            raise ValueError("Cannot get entity from a channel (or group) that you are not part of. Join the group and retry")
        async def __call__(self, request):
            self.imports.append(request)
            raise type("InviteRequestSentError", (Exception,), {})("sent")
    _tgu("fifth")
    req_store = HitStore(":memory:")
    req_client = RequestClient()
    req_target = "https://t.me/+REQUEST01"
    req_codes = []
    for _ in range(_LIM + 2):
        rep_ = {}
        await resolve_targets(req_client, [req_target], Paced(0), auto_join=True, report=rep_, memory=req_store, account="fifth")
        req_codes.append(rep_[req_target][0])
        _age_memo(req_store, "fifth", req_target)          # «прошли сутки»
    gave_text = rep_[req_target][1]
    checks.append(("после 5 поданных заявок радар больше не подаёт: 5 попыток, дальше «отказ» без запросов к Telegram",
                   len(req_client.imports) == _LIM and req_codes[:_LIM-1] == ["requested"] * (_LIM-1)
                   and req_codes[_LIM-1:] == ["gave_up"] * 3, str(req_codes)))
    checks.append(("в отказе — ссылка для ручного вступления и «5 раз»",
                   "https://t.me/+REQUEST01" in gave_text and "5 раз" in gave_text, gave_text[:90]))
    spoken_g: list[str] = []
    class GaveService:
        async def send(self, text, key="", force=False):
            spoken_g.append(text)
            return True
    # первое сообщение — один раз, в момент отказа (счётчик «новых отказов» забираем при анонсе)
    from core_telegram import GAVE_UP_NOW as _GUN
    checks.append(("об отказе запомнено ровно один раз (не при каждом проходе)",
                   list(_GUN) == [("fifth", req_target)], str(list(_GUN))))
    await monitor_module.announce_joins(GaveService(), "fifth", [Source(target=req_target, title="Чат")], {},
                                        {req_target: ("gave_up", gave_text)})
    await monitor_module.announce_joins(GaveService(), "fifth", [Source(target=req_target, title="Чат")], {},
                                        {req_target: ("gave_up", gave_text)})
    checks.append(("в бот уходит одно сообщение «не принимают заявки, вступи вручную» со ссылкой",
                   len(spoken_g) == 1 and "вступи вручную" in spoken_g[0].lower() and "REQUEST01" in spoken_g[0], str(spoken_g)[:120]))
    from core_telegram import reset_chat
    assert reset_chat(req_store, "fifth", req_target)
    member_req = RequestClient(member=True)
    mem_rep: dict = {}
    await resolve_targets(member_req, [req_target], Paced(0), auto_join=True, report=mem_rep, memory=req_store, account="fifth")
    checks.append(("пользователь вступил сам и снял остановку, чат читается, заявок не подаём",
                   mem_rep[req_target][0] == "ok" and not member_req.imports
                   and not req_store.bot_state_get(_mkey("fifth", req_target)), str(mem_rep)))
    # публичный чат с заявкой: то же самое
    pub_req_store = HitStore(":memory:")
    pub_req = PublicClient(join_error="InviteRequestSentError")
    pub_codes = []
    for _ in range(_LIM + 1):
        rep_ = {}
        await resolve_targets(pub_req, ["@needsapproval"], Paced(0), auto_join=True, report=rep_, memory=pub_req_store, account="sixth")
        pub_codes.append(rep_["@needsapproval"][0])
        _age_memo(pub_req_store, "sixth", "@needsapproval")
    checks.append(("публичный чат с одобрением админа: после 5 заявок тоже отказ без вступлений",
                   len(pub_req.joins) == _LIM and pub_codes[-1] == "gave_up", str(pub_codes)))
    _tgu("sixth")
    # много публичных чатов, уже разрешённых раньше: по id пачками, без поиска по имени на каждый (иначе 97 чатов × ~2 с)
    class BatchClient:
        def __init__(self, forbidden=()):
            self.name_calls, self.batches, self.forbidden = [], [], set(forbidden)
        async def get_entity(self, target):
            if isinstance(target, (list, tuple)):
                self.batches.append(list(target))
                return [type("ChannelForbidden", (), {"id": abs(i)})() if i in self.forbidden
                        else Channel(i, f"Чат {i}", f"u{abs(i)}", left=False) for i in target]
            self.name_calls.append(target)
            return Channel(-100999, "по имени", target.lstrip("@"), left=False)
    pre_store = HitStore(":memory:")
    pre_targets = [f"@pub{i}" for i in range(85)]
    monitor_module._state_put(pre_store, "account:fourth:chats", {"items": [
        {"target": t, "status": "ok", "id": -1001000000000 - i} for i, t in enumerate(pre_targets)]})
    pre_client = BatchClient()
    pre_res = await resolve_targets(pre_client, pre_targets, Paced(0), auto_join=True, report={}, memory=pre_store, account="fourth")
    checks.append(("85 уже известных публичных чатов: 3 запроса по id (по 40), поиска по имени нет",
                   len(pre_client.batches) == 3 and not pre_client.name_calls and len(pre_res) == 85,
                   f"пачек {len(pre_client.batches)}, по имени {len(pre_client.name_calls)}"))
    forb_client = BatchClient(forbidden=[-1001000000001])
    forb_rep: dict = {}
    forb_res = await resolve_targets(forb_client, pre_targets[:3], Paced(0), auto_join=False, report=forb_rep,
                                     memory=pre_store, account="fourth")
    checks.append(("чат закрыт/удалён (Forbidden в ответе): он идёт обычным путём, остальные — из пачки",
                   forb_client.name_calls == ["@pub1"] and len(forb_res) == 3, str(forb_client.name_calls)))
    new_client = BatchClient()
    await resolve_targets(new_client, ["@brand_new"], Paced(0), auto_join=True, report={}, memory=pre_store, account="fourth")
    checks.append(("новый чат без записи о прошлом проходе — как раньше, по имени",
                   new_client.name_calls == ["@brand_new"] and not new_client.batches, str(new_client.name_calls)))
    # бюджет подготовки: новые чаты в пределах бюджета, остальные откладываются — чтение не остаётся без времени
    class SlowClient(BatchClient):
        async def get_entity(self, target):
            await asyncio.sleep(0.05)
            return await BatchClient.get_entity(self, target)
    bud_store = HitStore(":memory:")
    monitor_module._state_put(bud_store, "account:third:chats", {"items": [
        {"target": "@broken", "status": "error", "id": None},
        {"target": "@was_deferred", "status": "deferred", "id": None}]})
    bud_targets = ["@broken", "@was_deferred"] + [f"@fresh{i}" for i in range(20)]
    bud_client, bud_rep = SlowClient(), {}
    bud_res = await resolve_targets(bud_client, bud_targets, Paced(0), auto_join=False, report=bud_rep,
                                    memory=bud_store, account="third", time_budget=0.2)
    deferred_n = sum(1 for v in bud_rep.values() if v[0] == "deferred")
    checks.append(("бюджет подготовки вышел: часть чатов откладывается, остальные разобраны, проход не ждёт всех",
                   0 < len(bud_res) < len(bud_targets) and deferred_n == len(bud_targets) - len(bud_res),
                   f"разобрано {len(bud_res)}, отложено {deferred_n}"))
    checks.append(("в первую очередь — новые и отложенные, «битый» чат с прошлой ошибки — в конец",
                   "@was_deferred" in bud_res and "@broken" not in bud_res and "@fresh0" in bud_res,
                   str(sorted(bud_res)[:4])))
    # кэш сессии: в пачку идут только известные сессии чаты; незнакомый id не роняет пачку
    class CachedSession:
        def __init__(self, known): self.known = set(known)
        def get_input_entity(self, cid):
            if cid not in self.known:
                raise ValueError("Could not find the input entity")
            return ("input", cid)
    class SessClient(BatchClient):
        def __init__(self, known, **kw):
            super().__init__(**kw)
            self.session = CachedSession(known)
        async def get_entity(self, target):
            if isinstance(target, (list, tuple)):
                self.batches.append(list(target))
                return [Channel(i[1], f"Чат {i[1]}", f"u{abs(i[1])}", left=False) for i in target]
            self.name_calls.append(target)
            return Channel(-100999, "по имени", target.lstrip("@"), left=False)
    sess_store = HitStore(":memory:")
    sess_targets = [f"@s{i}" for i in range(6)]
    monitor_module._state_put(sess_store, "account:fifth:chats", {"items": [
        {"target": t, "status": "ok" if i % 2 == 0 else "deferred", "id": -1002000000000 - i} for i, t in enumerate(sess_targets)]})
    sess_client = SessClient(known=[-1002000000000 - i for i in (0, 1, 2, 3)])
    sess_res = await resolve_targets(sess_client, sess_targets, Paced(0), auto_join=False, report={}, memory=sess_store, account="fifth")
    checks.append(("пачка по id только для чатов из кэша сессии (4 из 6), два чужих — по имени, никто не потерян",
                   len(sess_client.batches) == 1 and len(sess_client.batches[0]) == 4
                   and sorted(sess_client.name_calls) == ["@s4", "@s5"] and len(sess_res) == 6,
                   f"пачка {[len(b) for b in sess_client.batches]}, по имени {sess_client.name_calls}"))
    # Если username перестал разрешаться, но сохранённый id/access_hash есть в session cache,
    # разрешаем прежний чат по id — не превращаем его в постоянную ValueError.
    class ErrorByNameClient(SessClient):
        async def get_entity(self, target):
            if isinstance(target, (list, tuple)):
                return await super().get_entity(target)
            self.name_calls.append(target)
            raise ValueError(f'No user has "{target.lstrip("@")}" as username')
    stale_id = -1002000000999
    stale_store = HitStore(":memory:")
    monitor_module._state_put(stale_store, "account:third:chats", {"items": [
        {"target": "@renamed", "status": "error", "id": stale_id}]})
    stale_client, stale_report = ErrorByNameClient(known=[stale_id]), {}
    stale_res = await resolve_targets(stale_client, ["@renamed"], Paced(0), auto_join=False,
                                      report=stale_report, memory=stale_store, account="third")
    checks.append(("ошибка username с сохранённым id: чат повторно находится по кэшу сессии",
                   "@renamed" in stale_res and stale_report.get("@renamed", ())[0] == "ok"
                   and not stale_client.name_calls and len(stale_client.batches) == 1,
                   str(stale_report)))
    class NotOccupiedClient(BatchClient):
        async def get_entity(self, target):
            if isinstance(target, (list, tuple)):
                return await super().get_entity(target)
            self.name_calls.append(target)
            raise ValueError(f'No user has "{target.lstrip("@")}" as username')
    detail_client, detail_report = NotOccupiedClient(), {}
    await resolve_targets(detail_client, ["@unoccupied"], Paced(0), auto_join=False, report=detail_report)
    checks.append(("/chats сохраняет понятное пояснение к ValueError username",
                   "ValueError" in detail_report["@unoccupied"][1]
                   and "No user has" in detail_report["@unoccupied"][1], detail_report["@unoccupied"][1]))
    # очередь вращается: отложенные в прошлый раз — первыми, уже читавшиеся — после них, ошибки — в самом конце
    rot_store = HitStore(":memory:")
    monitor_module._state_put(rot_store, "account:fifth:chats", {"items": [
        {"target": "@okchat", "status": "ok", "id": None}, {"target": "@later", "status": "deferred", "id": None},
        {"target": "@bad", "status": "error", "id": None}]})
    order_client = BatchClient()
    await resolve_targets(order_client, ["@okchat", "@bad", "@later", "@brand"], Paced(0), auto_join=False, report={},
                          memory=rot_store, account="fifth")
    checks.append(("порядок разбора: отложенные и новые первыми, потом читавшиеся, ошибки в конце",
                   order_client.name_calls == ["@later", "@brand", "@okchat", "@bad"], str(order_client.name_calls)))
    full_res = await resolve_targets(SlowClient(), bud_targets[:6], Paced(0), auto_join=False, report={},
                                     memory=bud_store, account="third", time_budget=None)
    checks.append(("без бюджета (живой режим) разбирается всё, как раньше", len(full_res) == 6, str(len(full_res))))
    # публичный чат, где аккаунт не участник: читается без вступления — тревоги нет; закрытый (без username) — как раньше
    spoken.clear()
    pub_chan = SimpleNamespace(username="vgruzii", title="Грузия", id=1, broadcast=True, megagroup=False)
    priv_chan = SimpleNamespace(username=None, title="Закрытый", id=2, broadcast=False, megagroup=True)
    await monitor_module.announce_join_failures(
        SpyService(), PublicClient(), Paced(0), "third",
        [Source(target="@vgruzii", title="Грузия"), Source(target="https://t.me/+AbC", title="Закрытый")],
        {"@vgruzii": {"stage": "flap", "kind": "NotMemberAfterJoin", "detail": "не участник", "entity": pub_chan, "hash": ""},
         "https://t.me/+AbC": {"stage": "flap", "kind": "NotMemberAfterJoin", "detail": "не участник", "entity": priv_chan, "hash": ""}})
    joined_text = "\n".join(spoken)
    checks.append(("публичный чат, где аккаунт не участник (читается без вступления): снимок и тревога не шлются; закрытый — шлётся",
                   "vgruzii" not in joined_text and "Закрытый" in joined_text, joined_text[:120]))
    # «снимок» в бот, когда вступить не вышло: ответ Telegram, сведения о чате, последние сообщения с кнопками
    from core_telegram import take_join_failures
    take_join_failures("second")
    snap_client = PublicClient(join_error="ChannelsTooMuchError")
    async def fake_get_messages(entity, limit=3):
        btn = SimpleNamespace(text="Я не бот")
        return [SimpleNamespace(date=datetime(2026, 10, 16, 12, 5, tzinfo=timezone.utc),
                                message="Нажмите <кнопку>, чтобы подтвердить, что вы человек", buttons=[[btn]])]
    snap_client.get_messages = fake_get_messages
    await resolve_targets(snap_client, ["@closed2"], Paced(0), auto_join=True, report={},
                          memory=HitStore(":memory:"), account="second")
    snap_failures = take_join_failures("second")
    checks.append(("неудачное вступление запоминается с точным ответом Telegram",
                   list(snap_failures) == ["@closed2"] and snap_failures["@closed2"]["kind"] == "ChannelsTooMuchError"
                   and "boom" in snap_failures["@closed2"]["detail"], str(snap_failures)[:100]))
    checks.append(("после забора неудачи стираются (не повторяются в следующем аккаунте)",
                   take_join_failures("second") == {}, ""))
    spoken.clear()
    await monitor_module.announce_join_failures(SpyService(), snap_client, Paced(0), "second",
                                                [Source(target="@closed2", title="Закрытый 2")], snap_failures)
    snap_text = spoken[0] if spoken else ""
    checks.append(("снимок в боте: чат, ответ Telegram, последние сообщения с кнопками и что делать (HTML экранирован)",
                   "Снимок" in snap_text and "ChannelsTooMuchError" in snap_text and "Я не бот" in snap_text
                   and "&lt;кнопку&gt;" in snap_text and "500" in snap_text and "16.10 12:05" in snap_text, snap_text[:120]))
    spoken.clear()
    await monitor_module.announce_joins(SpyService(), "second", [Source(target="@batumi", title="Батуми")], {},
                                        {"@batumi": ("error", "вступил недавно, но …")},
                                        failures={"@batumi": {"stage": "flap"}})
    checks.append(("цикл вступления со снимком: короткое предупреждение не дублируется", spoken == [], str(spoken)[:60]))
    take_join_failures("main")
    await resolve_targets(PublicClient(left=True, join_error="InviteRequestSentError"), ["@req2"], Paced(0),
                          auto_join=True, report={}, memory=HitStore(":memory:"), account="main")
    checks.append(("заявка админу — не неудача: снимок не нужен", take_join_failures("main") == {}, ""))

    # признак left устарел: Telegram подтверждает, что аккаунт участник, — тревоги нет
    mem_store = HitStore(":memory:")
    mem_client = PublicClient(member=True)
    take_join_failures("second")
    await resolve_targets(mem_client, ["@memb"], Paced(0), auto_join=True, report={}, memory=mem_store, account="second")
    mem_rep: dict = {}
    mem_res = await resolve_targets(mem_client, ["@memb"], Paced(0), auto_join=True, report=mem_rep,
                                    memory=mem_store, account="second")
    checks.append(("«left» есть, но GetParticipant подтверждает членство: чат читается, снимка и повторных вступлений нет",
                   mem_rep["@memb"][0] == "ok" and "@memb" in mem_res and len(mem_client.joins) == 1
                   and take_join_failures("second") == {}, str(mem_rep)))
    not_store = HitStore(":memory:")
    not_client = PublicClient(member=False)
    await resolve_targets(not_client, ["@nomemb"], Paced(0), auto_join=True, report={}, memory=not_store, account="second")
    await resolve_targets(not_client, ["@nomemb"], Paced(0), auto_join=True, report={}, memory=not_store, account="second")
    not_fail = take_join_failures("second")
    checks.append(("Telegram подтверждает «не участник»: тревога с этим доказательством",
                   "подтверждает" in not_fail.get("@nomemb", {}).get("detail", ""), str(not_fail)[:120]))

    # много неудач сразу: одно сводное сообщение + подробный снимок первого чата, остальным — отметка
    class DigestService:
        def __init__(self):
            self.store, self.texts = HitStore(":memory:"), []
        def _due(self, key):
            return not self.store.bot_state_get("service:" + key)
        async def send(self, text, key="", force=False):
            self.texts.append((key, text))
            self.store.bot_state_set("service:" + key, "now")
            return True
    digest_service = DigestService()
    many_fail = {f"@c{i}": {"stage": "flap", "kind": "NotMemberAfterJoin", "detail": "не участник", "entity": None, "hash": ""}
                 for i in range(5)}
    digest_sources = [Source(target=f"@c{i}", title=f"Чат {i}") for i in range(5)]
    await monitor_module.announce_join_failures(digest_service, snap_client, Paced(0), "second", digest_sources, many_fail)
    await monitor_module.announce_join_failures(digest_service, snap_client, Paced(0), "second", digest_sources, many_fail)
    checks.append(("5 неудач за проход: сводка и один подробный снимок, повтор в тот же срок молчит",
                   len(digest_service.texts) == 2 and "5 чатов" in digest_service.texts[0][1]
                   and "Чат 4" in digest_service.texts[0][1] and "Снимок" in digest_service.texts[1][1],
                   str([k for k, _ in digest_service.texts])))
    two_service = DigestService()
    await monitor_module.announce_join_failures(two_service, snap_client, Paced(0), "second", digest_sources,
                                                {k: many_fail[k] for k in list(many_fail)[:2]})
    checks.append(("две неудачи — обычные отдельные снимки", len(two_service.texts) == 2
                   and all("Снимок" in t for _, t in two_service.texts), ""))

    checks.append(("нет файла сессии в проходе: аккаунт пропускается, а не ждёт телефон и код",
                   (lambda src: "SessionFileMissing" in src and 'Path(f"{acc.session}.session").exists()' in src)(
                       Path("monitor.py").read_text(encoding="utf-8")), ""))

    # итог по каждой цели для /chats в боте
    rep_ok: dict = {}
    await resolve_targets(InviteClient(already_member=True), ["https://t.me/+CmQyl50rf-NlODFi"], Paced(0),
                          auto_join=True, report=rep_ok)
    rep_no: dict = {}
    await resolve_targets(InviteClient(), ["https://t.me/+CmQyl50rf-NlODFi"], Paced(0), auto_join=False, report=rep_no)
    rep_batch: dict = {}
    await resolve_targets(InviteClient(), batch_links, Paced(0), auto_join=True, report=rep_batch)

    class PendingClient(InviteClient):
        async def __call__(self, request):
            raise type("InviteRequestSentError", (Exception,), {})("sent")
    rep_pending: dict = {}
    await resolve_targets(PendingClient(), ["https://t.me/+CmQyl50rf-NlODFi"], Paced(0), auto_join=True,
                          report=rep_pending)
    checks.append(("отчёт resolve_targets: читается / не в чате / отложено / заявка ждёт админа",
                   list(rep_ok.values())[0][0] == "ok" and list(rep_no.values())[0][0] == "not_member"
                   and sorted(v[0] for v in rep_batch.values()) == ["deferred", "deferred", "ok", "ok", "ok"]
                   and list(rep_pending.values())[0][0] == "requested"
                   and "одобрения" in list(rep_pending.values())[0][1], str(rep_pending)))

    # ссылки: публичный чат и приватный
    checks.append(("ссылка публичного чата", message_link("travelersminsk", -1001, 91532) == "https://t.me/travelersminsk/91532", ""))
    checks.append(("ссылка приватного чата (t.me/c)", message_link(None, -1001234567890, 55) == "https://t.me/c/1234567890/55", ""))

    # ---------------------------------------------------------- 2. конвейер
    section("Конвейер мониторинга (фейковый клиент)")
    shutil.rmtree(workdir, ignore_errors=True)
    workdir.mkdir(parents=True)
    db_path, log_path = str(workdir / "hits.sqlite3"), str(workdir / "hits.log")

    corpus = [
        fake_message(100, "Привет всем, кто сегодня на границе?"),
        fake_message(101, "Возьму посылку из Минска в Варшаву, еду 20.09, есть 2 места в машине"),
        fake_message(102, "Правительство Литвы продлило ограничения до 30 ноября"),
        fake_message(103, "нужно передать документы в Вильнюс, кто едет на этой неделе?"),
        fake_message(104, "Возьму посылку из Минска в Варшаву, еду 20.09, есть 2 места в машине"),  # дубль по тексту, другой id
        fake_message(105, "Подписывайтесь на канал, скидки 50%"),
        fake_message(106, "Возьму посылку в Варшаву, есть место", out=True),   # своё сообщение — пропускаем
    ]
    entity = FakeEntity(-1001234567890, "Посылки/Передачи/Попутчики", username="travelersminsk")
    client = FakeClient(entity, corpus)
    source = Source(target="@travelersminsk", title=entity.title, profile="chat", min_score=4, catchup=10)

    async def silent(hit):        # уведомления в консоль в тесте не нужны
        return None

    store = HitStore(db_path)
    monitor = Monitor(client, store, [source], silent, Paced(0))
    monitor.entities = {source.target: entity}
    monitor.meta = {source.target: source}
    await monitor.catch_up([source])

    checks.append(("найдено 2 уникальных объявления (101, 103)", monitor.counter["matched"] == 2, str(monitor.counter)))
    checks.append(("повтор текста 104 отсеян как дубль", monitor.counter["text_duplicates"] == 1, ""))
    checks.append(("своё сообщение 106 пропущено (out=True)", monitor.counter["matched"] == 2, ""))
    hits = store.export_csv(str(workdir / "hits.csv"))
    checks.append(("совпадения легли в SQLite/CSV", hits == 2, f"строк: {hits}"))
    checks.append(("ссылка на сообщение в базе",
                   store.conn.execute("SELECT link FROM hits LIMIT 1").fetchone()[0] == "https://t.me/travelersminsk/101", ""))

    # повторный запуск на том же чате: ничего не должно задублироваться
    monitor2 = Monitor(client, store, [source], silent, Paced(0))
    monitor2.entities = {source.target: entity}
    monitor2.meta = {source.target: source}
    await monitor2.catch_up([source])
    total = store.conn.execute("SELECT COUNT(*) FROM hits").fetchone()[0]
    checks.append(("перезапуск не создаёт дублей", monitor2.counter["matched"] == 0
                   and monitor2.counter["duplicates"] == 7 and total == 2,
                   f"matched={monitor2.counter['matched']}, seen-дублей={monitor2.counter['duplicates']}, в базе {total}"))

    # новое живое сообщение проходит дальше
    live = fake_message(200, "Еду в Ригу в пятницу, могу взять небольшую коробку")
    hit = await monitor2.process_message(live, source)
    checks.append(("живое сообщение обработано", hit is not None and hit["category"] == "parcel" and hit["intent"] == "offer",
                   f"{hit['category'] if hit else None}/{hit['intent'] if hit else None}"))
    checks.append(("автор сообщения подтянут", (hit or {}).get("sender_name") == "Иван Тестов", str((hit or {}).get("sender_name"))))

    # уведомление в файл
    from core_telegram import notify_file
    await notify_file(hit, log_path)
    checks.append(("уведомление записано в файл", Path(log_path).exists() and "Ригу" in Path(log_path).read_text(encoding="utf-8"), ""))

    # кэш резолва автора: повторный хит не дёргает API лишний раз
    calls_before = client.calls
    await monitor2.process_message(fake_message(201, "Нужно передать ключи в Брест, кто едет?"), source)
    checks.append(("резолв автора кэшируется", client.calls == calls_before, f"вызовов API: {client.calls - calls_before}"))

    # кросс-чат дубликат: тот же текст из другого чата не должен уведомлять повторно
    other_entity = FakeEntity(-1001987654321, "Граница (чат)", username="belgranica")
    other_source = Source(target="@belgranica", title=other_entity.title, profile="chat", min_score=4, catchup=5)
    monitor_other = Monitor(client, store, [other_source], silent, Paced(0))
    monitor_other.entities = {other_source.target: other_entity}
    monitor_other.meta = {other_source.target: other_source}
    duplicate = await monitor_other.process_message(
        fake_message(91532, "Возьму посылку из Минска в Варшаву, еду 20.09, есть 2 места в машине"), other_source)
    checks.append(("кросс-чат дубль не уведомляет повторно",
                   duplicate is None and monitor_other.counter["cross_chat_duplicates"] == 1,
                   str(monitor_other.counter)))

    # фильтры: только «ищу» и только нужное направление
    filtered = Monitor(client, store, [source], silent, Paced(0), only_intents=("request",),
                       dedup_scope="chat", dedup_window=0, drop_seekers=False)
    filtered.entities = {source.target: entity}
    filtered.meta = {source.target: source}
    offer_hit = await filtered.process_message(fake_message(3001, "Везу в Вильнюс, есть места, возьму передачки"), source)
    want_hit = await filtered.process_message(fake_message(3002, "Ищу место Минск-Варшава, 2 человека"), source)
    checks.append(("--only-intent=request отсекает «предлагаю» и пропускает «ищу»",
                   offer_hit is None and want_hit is not None, f"filtered={filtered.counter['filtered']}"))

    direction_filter = Monitor(client, store, [source], silent, Paced(0),
                               only_directions=("BY->PL",), dedup_scope="chat", dedup_window=0)
    direction_filter.entities = {source.target: entity}
    direction_filter.meta = {source.target: source}
    wrong_dir = await direction_filter.process_message(fake_message(3003, "Везу в Берлин, есть места"), source)
    right_dir = await direction_filter.process_message(fake_message(3004, "Еду Минск-Варшава, возьму посылки"), source)
    checks.append(("--only-direction=BY->PL фильтрует направления",
                   wrong_dir is None and right_dir is not None, f"filtered={direction_filter.counter['filtered']}"))

    # те, кто ищет место для себя, не нужны; водитель с «ищу попутчиков» и «возьму» — нужны
    seeker_mon = Monitor(client, HitStore(":memory:"), [source], silent, Paced(0), dedup_scope="chat", dedup_window=0)
    seeker_mon.entities = {source.target: entity}
    seeker_mon.meta = {source.target: source}
    seek_texts = ["Ищу одно место 14.10. Варшава-Минск. 1 большой чемодан.",
                  "Нужно одно место на 10.10 Минск - Вроцлав( Варшава)",
                  "Ищу место в машине Варшава-Брест, 1 чемодан"]
    seek_res = [await seeker_mon.process_message(fake_message(7100 + i, t), source) for i, t in enumerate(seek_texts)]
    keep_texts = ["Еду Брест-Варшава завтра в 7.00, возьму попутчиков без предоплаты",
                  "Ищу попутчиков Минск-Варшава 20.09, есть места в машине",
                  "Хочу передать посылку из Минска в Варшаву, кто едет?"]
    keep_res = [await seeker_mon.process_message(fake_message(7200 + i, t), source) for i, t in enumerate(keep_texts)]
    checks.append(("«ищу одно место» отсеивается как не водитель и не посылка",
                   all(r is None for r in seek_res) and seeker_mon.counter["filtered"] == 3, str(seeker_mon.counter)))
    checks.append(("водитель («еду, возьму», «ищу попутчиков») и посылка проходят",
                   all(r is not None for r in keep_res), str([r is not None for r in keep_res])))
    seeker_keep = Monitor(client, HitStore(":memory:"), [source], silent, Paced(0), dedup_scope="chat", dedup_window=0,
                          drop_seekers=False)
    seeker_keep.entities = {source.target: entity}
    seeker_keep.meta = {source.target: source}
    checks.append(("--keep-seekers возвращает прежнее поведение",
                   await seeker_keep.process_message(fake_message(7300, seek_texts[0]), source) is not None, ""))

    # перепост того же автора с мелкими правками — дубль; другой маршрут/автор — нет
    near_mon = Monitor(client, HitStore(":memory:"), [source], silent, Paced(0), dedup_scope="chat", dedup_window=72)
    near_mon.entities = {source.target: entity}
    near_mon.meta = {source.target: source}
    first_post = await near_mon.process_message(
        fake_message(7400, "Еду завтра в 7.00 Брест-Варшава возьму попутчиков без предоплаты", sender_id=555), source)
    edited = await near_mon.process_message(
        fake_message(7401, "Завтра утром в 7.00 еду Брест-Варшава, возьму попутчиков без предоплаты", sender_id=555), source)
    edited2 = await near_mon.process_message(
        fake_message(7402, "Еду в воскресенье в 7.00 Брест-Варшава возьму попутчиков без предоплаты", sender_id=555), source)
    reverse = await near_mon.process_message(
        fake_message(7403, "Еду завтра в 7.00 Варшава-Брест возьму попутчиков без предоплаты", sender_id=555), source)
    other_city = await near_mon.process_message(
        fake_message(7404, "Еду завтра в 7.00 Брест-Познань возьму попутчиков без предоплаты", sender_id=555), source)
    other_person = await near_mon.process_message(
        fake_message(7405, "Завтра утром в 7.00 еду Брест-Варшава, возьму попутчиков без предоплаты и багаж", sender_id=556), source)
    checks.append(("тот же автор перепостил объявление чуть иначе — дубль",
                   first_post is not None and edited is None and edited2 is None
                   and near_mon.counter["text_duplicates"] == 2, str(near_mon.counter)))
    checks.append(("обратное направление, другой город и другой автор — не дубль",
                   reverse is not None and other_city is not None and other_person is not None, ""))
    near_store = HitStore(":memory:")
    checks.append(("окно дублей считается от первого поста, а не продлевается дублями",
                   not near_store.sender_near_duplicate(9, "Еду Брест-Варшава завтра возьму попутчиков", "BY->PL", 72)
                   and near_store.sender_near_duplicate(9, "Еду Брест-Варшава завтра возьму попутчиков", "BY->PL", 72)
                   and not near_store.sender_near_duplicate(9, "Еду Брест-Варшава завтра возьму попутчиков", "BY->PL", 0)
                   and not near_store.sender_near_duplicate("", "Еду Брест-Варшава завтра возьму попутчиков", "BY->PL", 72), ""))
    old_rows = near_store.conn.execute("SELECT COUNT(*) FROM sender_seen").fetchone()[0]
    near_store.conn.execute("UPDATE sender_seen SET seen_at=?",
                            ((datetime.now(timezone.utc) - timedelta(hours=73)).isoformat(timespec="seconds"),))
    checks.append(("через 73 часа тот же текст снова проходит",
                   old_rows >= 1 and not near_store.sender_near_duplicate(
                       9, "Еду Брест-Варшава завтра возьму попутчиков", "BY->PL", 72), ""))

    # окно свежести: старое не уведомляет, свежее — да
    fresh_store = HitStore(str(workdir / "fresh.sqlite3"))
    fresh_monitor = Monitor(client, fresh_store, [source], silent, Paced(0),
                            max_age=24, dedup_scope="chat")
    fresh_monitor.entities = {source.target: entity}
    fresh_monitor.meta = {source.target: source}
    await fresh_monitor.process_message(
        fake_message(5001, "Возьму посылку Минск-Варшава, есть места", minutes_ago=11 * 60), source)
    await fresh_monitor.process_message(
        fake_message(5002, "Возьму посылку Минск-Варшава, есть места", minutes_ago=30 * 60), source)
    await fresh_monitor.process_message(
        fake_message(5003, "Нужно передать документы в Вильнюс, кто едет?", minutes_ago=72 * 60), source)
    checks.append(("окно свежести --max-age 24: 11 ч берём, 30 ч и 3 суток — нет",
                   fresh_monitor.counter["matched"] == 1 and fresh_monitor.counter["too_old"] == 2,
                   str(fresh_monitor.counter)))

    # TXT-отчёт: человекочитаемый, с ссылкой и без эмодзи
    txt_path = str(workdir / "hits.txt")
    n_txt = fresh_store.export_txt(txt_path)
    txt = Path(txt_path).read_text(encoding="utf-8")
    checks.append(("TXT-отчёт содержит заголовок, текст и ссылку",
                   n_txt == 1 and "Telegram-радар" in txt and "t.me/travelersminsk/5001" in txt,
                   f"строк отчёта: {n_txt}"))
    checks.append(("TXT-отчёт фильтруется по часам (--export-hours)",
                   fresh_store.export_txt(str(workdir / "last2.txt"), hours=48) == 1
                   and fresh_store.export_txt(str(workdir / "last0.txt"), hours=0.5) == 0, ""))

    # фильтр по категории: --category parcel отсекает чисто пассажирские объявления
    parcel_only = Monitor(client, store, [source], silent, Paced(0), only_categories=("parcel", "mixed"),
                          dedup_scope="chat", dedup_window=0)
    parcel_only.entities = {source.target: entity}
    parcel_only.meta = {source.target: source}
    ride_hit = await parcel_only.process_message(
        fake_message(4001, "Еду сегодня в 11:00 Брест-Тересполь-Бяла могу взять попутчиков, комфортное авто"), source)
    parcel_hit = await parcel_only.process_message(
        fake_message(4002, "#водитель 19.09 Вильнюс-Минск есть 4 места посылки и передачи"), source)
    checks.append(("--category parcel,mixed: чистое «возьму попутчиков» отсеяно, посылки+попутчики прошли",
                   ride_hit is None and parcel_hit is not None and parcel_hit["category"] == "mixed",
                   f"filtered={parcel_only.counter['filtered']}"))

    # ================= пересылка боту и статистика =================
    section("Пересылка и статистика")

    class BotEntity:
        id, title, username = 500500, "parcel_transfer_bot", "parcel_transfer_bot"

    class FwdClient(FakeClient):
        """Клиент, который умеет пересылать и умеет запрещать пересылку в конкретных чатах."""
        def __init__(self, entity, corpus, restricted_ids=()):
            super().__init__(entity, corpus)
            self.forwarded, self.sent, self.restricted = [], [], set(restricted_ids)
            self.replies, self.fail_reply = [], False          # ответы-ссылки после настоящей пересылки

        async def get_entity(self, target):
            if isinstance(target, str) and target.startswith("@"):
                return BotEntity()
            return await super().get_entity(target)

        async def forward_messages(self, peer, messages=None, **kwargs):
            message = messages[0]
            if message.id in self.restricted:
                from telethon.errors import ChatForwardsRestrictedError
                raise ChatForwardsRestrictedError(request=None)
            self.forwarded.append(message.id)
            return message

        async def send_message(self, peer, text, **kwargs):
            if kwargs.get("reply_to") is not None:
                if self.fail_reply:
                    raise RuntimeError("reply failed")
                self.replies.append((text, kwargs["reply_to"]))
                return None
            self.sent.append(text)
            return None

    fwd_store = HitStore(str(workdir / "fwd.sqlite3"))
    class LimitedRecipient:
        async def get_entity(self, target):
            from telethon.errors import FloodWaitError
            raise FloodWaitError(request=None, capture=20101)

    limited = Forwarder(LimitedRecipient(), "@parcel_transfer_bot", fwd_store, Paced(0))
    limited.paced.max_wait = 0
    try:
        await asyncio.wait_for(limited.prepare(), timeout=2)
    except _FWTL as exc:
        assert exc.retry_after >= 20101
    else:
        raise AssertionError("FloodWait получателя должен отложить только его аккаунт")

    fwd_client = FwdClient(entity, [], restricted_ids={1010})
    forwarder = Forwarder(fwd_client, "@parcel_transfer_bot", fwd_store, Paced(0),
                          mode="forward", max_per_day=2, fallback="link")
    checks.append(("получатель-бот разрешается", await forwarder.prepare() is True, ""))

    fwd_monitor = Monitor(fwd_client, fwd_store, [source], silent, Paced(0), forwarder=forwarder,
                          dedup_scope="chat", dedup_window=0)
    fwd_monitor.entities = {source.target: entity}
    fwd_monitor.meta = {source.target: source}
    await fwd_monitor.process_message(
        fake_message(1001, "Возьму посылку Минск-Варшава 20.09, есть места"), source)
    await fwd_monitor.process_message(
        fake_message(1010, "Нужно передать документы в Вильнюс, кто едет?"), source)   # чат с запретом
    copied_1001 = [text for text in fwd_client.sent if "t.me/travelersminsk/1001" in text]
    checks.append(("после пересылки уходит ответ только со ссылкой на оригинал (для сайта)",
                   fwd_client.replies == [("https://t.me/travelersminsk/1001", 1001)], str(fwd_client.replies)))
    from core_telegram import message_link as _ml
    checks.append(("ссылка с темой форума: /user/тема/сообщение; у первого сообщения темы — короткая; /c/ — тоже с темой",
                   _ml("chat", 1, 153048, 153043) == "https://t.me/chat/153043/153048"
                   and _ml("chat", 1, 153043, 153043) == "https://t.me/chat/153043"
                   and _ml(None, -1001234, 9, 5) == "https://t.me/c/1234/5/9" and _ml("chat", 1, 7) == "https://t.me/chat/7", ""))
    off_client = FwdClient(entity, [])
    off_forwarder = Forwarder(off_client, "@parcel_transfer_bot", HitStore(":memory:"), Paced(0),
                              mode="forward", max_per_day=5, link_reply=False)
    await off_forwarder.prepare()
    off_status = await off_forwarder.send(fake_message(2001, "Возьму посылку"), {"chat_key": "x", "msg_id": 2001,
                                          "link": "https://t.me/x/2001", "text": "t"})
    bad_client = FwdClient(entity, [])
    bad_client.fail_reply = True
    bad_forwarder = Forwarder(bad_client, "@parcel_transfer_bot", HitStore(":memory:"), Paced(0), mode="forward", max_per_day=5)
    await bad_forwarder.prepare()
    bad_status = await bad_forwarder.send(fake_message(2002, "Возьму посылку"), {"chat_key": "x", "msg_id": 2002,
                                          "link": "https://t.me/x/2002", "text": "t"})
    checks.append(("link_reply: false — ответа нет; сбой ответа не портит пересылку",
                   off_status == "forwarded" and off_client.replies == [] and bad_status == "forwarded", f"{off_status} {bad_status}"))
    checks.append(("пересылка выполнена как forward (не копия)",
                   1001 in fwd_client.forwarded and not copied_1001, str(fwd_client.forwarded)))
    checks.append(("в чате с запретом пересылки ушёл текст со ссылкой",
                   len(fwd_client.sent) == 1 and "t.me/travelersminsk/1010" in fwd_client.sent[0], ""))

    # чат с запретом пересылки (флаг noforwards у сообщения): пересылку даже не пробуем, уходит текст с автором
    prot_store = HitStore(":memory:")
    prot_client = FwdClient(entity, [])
    prot_fwd = Forwarder(prot_client, "@parcel_transfer_bot", prot_store, Paced(0), mode="forward",
                         max_per_day=10, fallback="link")
    await prot_fwd.prepare()
    prot_mon = Monitor(prot_client, prot_store, [source], silent, Paced(0), forwarder=prot_fwd,
                       dedup_scope="chat", dedup_window=0)
    prot_mon.entities = {source.target: entity}
    prot_mon.meta = {source.target: source}
    prot_msg = fake_message(1201, "Еду Брест-Варшава завтра в 7.00, возьму посылки и попутчиков")
    prot_msg.noforwards = True
    await prot_mon.process_message(prot_msg, source)
    checks.append(("флаг noforwards: пересылка не пробуется, в бот уходит текст со ссылкой и автором",
                   not prot_client.forwarded and len(prot_client.sent) == 1
                   and "t.me/travelersminsk/1201" in prot_client.sent[0] and "@ivan_test" in prot_client.sent[0]
                   and "Автор" not in prot_client.sent[0] and "запрещена" not in prot_client.sent[0]
                   and "Иван" not in prot_client.sent[0],
                   str(prot_client.sent)[:160]))
    # контакт: телефон из самого сообщения важнее username; нет ни того ни другого — строки нет, имени профиля тоже
    phone_msg = fake_message(1202, "Еду Брест-Варшава завтра, возьму посылку. Звоните +375 29 123-45-67")
    phone_msg.noforwards = True
    await prot_mon.process_message(phone_msg, source)
    class NoNameClient(FwdClient):
        async def get_entity(self, target):
            if isinstance(target, int):
                return SimpleNamespace(id=target, first_name="Анна", last_name=None, username=None, title=None)
            return await super().get_entity(target)
    noname_client = NoNameClient(entity, [])
    noname_fwd = Forwarder(noname_client, "@parcel_transfer_bot", HitStore(":memory:"), Paced(0), mode="forward",
                           max_per_day=10, fallback="link")
    await noname_fwd.prepare()
    noname_mon = Monitor(noname_client, noname_fwd.store, [source], silent, Paced(0), forwarder=noname_fwd,
                         dedup_scope="chat", dedup_window=0)
    noname_mon.entities = {source.target: entity}
    noname_mon.meta = {source.target: source}
    noname_msg = fake_message(1203, "Нужно передать документы в Вильнюс, кто едет?")
    noname_msg.noforwards = True
    await noname_mon.process_message(noname_msg, source)
    offer_msg = fake_message(1204, "Еду Брест-Варшава завтра в 7.00, возьму посылки и попутчиков", sender_id=778)
    offer_msg.noforwards = True
    await noname_mon.process_message(offer_msg, source)
    mention_msg = fake_message(1205, "Еду Брест-Варшава завтра, возьму посылки, пишите @driver_by1", sender_id=779)
    mention_msg.noforwards = True
    await noname_mon.process_message(mention_msg, source)
    offer_state = noname_fwd.store.conn.execute(
        "SELECT ok, mode, error FROM forwarded WHERE msg_id=1204").fetchone()
    checks.append(("защищённый чат: предложение без контакта в бот не уходит, просьба без контакта — только текст и ссылка",
                   len(noname_client.sent) == 2 and "t.me/travelersminsk/1203" in noname_client.sent[0]
                   and "(" not in noname_client.sent[0].splitlines()[-1]
                   and not any("t.me/travelersminsk/1204" in t for t in noname_client.sent)
                   and offer_state is not None and offer_state[1] == "skipped" and offer_state[2] == "no_contact_offer"
                   and "@driver_by1" in noname_client.sent[1], str(noname_client.sent)[:200]))
    checks.append(("контакт: телефон из текста, иначе @username; без них строки нет и имя профиля не пишем",
                   "+375 29 123-45-67" in prot_client.sent[1] and "@ivan_test" not in prot_client.sent[1]
                   and "Анна" not in noname_client.sent[0]
                   and noname_client.sent[0].splitlines()[-1].startswith("https://t.me/"),
                   str(noname_client.sent)[:160]))
    # контакт не должен быть адресом самого чата: сообщение «от имени группы» и подпись «пишите в @чат»
    ChannelLike = type("Channel", (), {})
    class ChatSenderClient(FwdClient):
        async def get_entity(self, target):
            if isinstance(target, int) and target == 790:
                chan = ChannelLike()
                chan.id, chan.username, chan.title, chan.broadcast, chan.megagroup = 790, "granica_chat_as_sender", "Чат", False, True
                return chan
            if isinstance(target, int) and target == 791:
                return SimpleNamespace(id=791, first_name="Бот", last_name=None, username="some_helper_bot", bot=True)
            return await super().get_entity(target)
    cs_client = ChatSenderClient(entity, [])
    cs_fwd = Forwarder(cs_client, "@parcel_transfer_bot", HitStore(":memory:"), Paced(0), mode="forward",
                       max_per_day=10, fallback="link")
    await cs_fwd.prepare()
    cs_mon = Monitor(cs_client, cs_fwd.store, [source], silent, Paced(0), forwarder=cs_fwd,
                     dedup_scope="chat", dedup_window=0)
    cs_mon.entities = {source.target: entity}
    cs_mon.meta = {source.target: source}
    as_chat = fake_message(1301, "Еду Брест-Варшава завтра в 7.00, возьму посылки и попутчиков", sender_id=790)
    as_chat.noforwards = True
    as_bot = fake_message(1302, "Нужно передать документы в Вильнюс, кто едет?", sender_id=791)
    as_bot.noforwards = True
    own_sign = fake_message(1303, "Нужно передать документы в Вильнюс, кто едет? Группа: @travelersminsk", sender_id=792)
    own_sign.noforwards = True
    mixed = fake_message(1304, "Нужно передать посылку в Варшаву, пишите @travelersminsk или @real_person77", sender_id=793)
    mixed.noforwards = True
    for msg in (as_chat, as_bot, own_sign, mixed):
        await cs_mon.process_message(msg, source)
    cs_state = cs_fwd.store.conn.execute("SELECT error FROM forwarded WHERE msg_id=1301").fetchone()
    cs_text = {m: next((t for t in cs_client.sent if f"/{m}" in t), "") for m in (1301, 1302, 1303, 1304)}
    checks.append(("контакт: сообщение от имени группы (не человек) — предложение пропущено, ник группы контактом не стал",
                   not cs_text[1301] and cs_state is not None and cs_state[0] == "no_contact_offer", str(cs_text[1301])[:80]))
    checks.append(("контакт: автор-бот — без контакта; подпись «@сам чат» не берётся, контакт — автор сообщения",
                   cs_text[1302] and "@some_helper_bot" not in cs_text[1302]
                   and cs_text[1302].splitlines()[-1].startswith("https://t.me/")
                   and cs_text[1303].splitlines()[-3:-2] == ["@ivan_test"], str(cs_text[1303])[-80:]))
    checks.append(("контакт: среди упоминаний выбран человек, а не сам чат",
                   "@real_person77" in cs_text[1304].replace("пишите @travelersminsk или @real_person77", "")
                   or cs_text[1304].splitlines()[-2:-1] == ["@real_person77"], str(cs_text[1304])[-90:]))
    checks.append(("телефон ищется в разных записях и не путается с датами и ценами",
                   Forwarder.phone_in("8 029 123 45 67 звоните") == "8 029 123 45 67"
                   and Forwarder.phone_in("пишите +48(500)123-456") == "+48(500)123-456"
                   and Forwarder.phone_in("375291234567") == "375291234567"
                   and Forwarder.phone_in("выезд 17.10.2026 в 7.00, 1 500 000 руб") == ""
                   and Forwarder.phone_in("https://t.me/c/1234567890/77") == "", ""))

    # защищённые чаты: отметка в /chats, одно сообщение в бот, проверка всех подписок
    class Channel:
        def __init__(self, title, username=None, noforwards=False, broadcast=False, entity_id=-1001000000001):
            self.title, self.username, self.noforwards, self.broadcast, self.id = title, username, noforwards, broadcast, entity_id

    class User:
        first_name, noforwards = "Вася", True
        id = 5

    prot_chat_store = HitStore(":memory:")
    prot_sources = [Source(target="@secret", title="Секретный"), Source(target="@open", title="Открытый")]
    prot_resolved = {"@secret": Channel("Секретный чат", "secret", noforwards=True, entity_id=-1001000000007),
                     "@open": Channel("Открытый чат", "open", entity_id=-1001000000008)}
    first_new = monitor_module.record_account_chats(prot_chat_store, "main", prot_sources, prot_resolved)
    second_new = monitor_module.record_account_chats(prot_chat_store, "main", prot_sources, prot_resolved)
    saved_items = json.loads(prot_chat_store.bot_state_get("account:main:chats"))["items"]
    checks.append(("запрет пересылки записывается по чату и о нём сообщают один раз",
                   first_new == [("@secret", "Секретный чат")] and second_new == []
                   and [i["protected"] for i in saved_items] == [True, False], str(saved_items)[:100]))
    said: list[str] = []

    class SaySvc:
        async def send(self, text, key="", force=False):
            said.append(text)
            return True
    await monitor_module.announce_protected(SaySvc(), "main", first_new)
    checks.append(("в бот приходит 🔒-сообщение про чат с запретом", len(said) == 1 and "🔒" in said[0]
                   and "/protected" in said[0], str(said)[:80]))

    class DialogClient:
        calls = 0
        async def get_dialogs(self, limit=None):
            DialogClient.calls += 1
            return [SimpleNamespace(entity=Channel("Закрытая группа", "closed", noforwards=True,
                                                   entity_id=-1001000000007)),
                    SimpleNamespace(entity=Channel("Обычный канал", "plain", broadcast=True)),
                    SimpleNamespace(entity=Channel("Защищённый канал", None, noforwards=True, broadcast=True,
                                                   entity_id=-1001000000099)),
                    SimpleNamespace(entity=User())]
    scan_store = HitStore(":memory:")
    scan = await monitor_module.scan_protected_dialogs(DialogClient(), scan_store, "main", Paced(0))
    again = await monitor_module.scan_protected_dialogs(DialogClient(), scan_store, "main", Paced(0))
    checks.append(("проверка подписок: найдены чаты с запретом, личные диалоги не считаются, повтор раз в сутки",
                   scan is not None and scan["scanned"] == 3 and [i["title"] for i in scan["items"]]
                   == ["Закрытая группа", "Защищённый канал"] and again is None and DialogClient.calls == 1,
                   str(scan)[:120]))

    # ---------- форум-чаты: определение темы, чтение по темам, фильтр в живом режиме
    from core_telegram import collect_topics, topic_of, topic_title_of

    def forum_message(mid, topic_id, text="Еду Брест-Варшава, возьму передачу", title=None):
        header = SimpleNamespace(reply_to_top_id=topic_id, reply_to_msg_id=topic_id, forum_topic=True)
        action = SimpleNamespace(title=title) if title else None
        return SimpleNamespace(id=mid, text=text, date=NOW, sender_id=1, out=False,
                               chat_id=-1001777, reply_to=header, action=action)

    checks.append(("тема сообщения определяется по reply_to_top_id",
                   topic_of(forum_message(1, 555)) == 555
                   and topic_of(SimpleNamespace(id=2, reply_to=None, text="обычный чат")) is None, ""))
    debate = SimpleNamespace(id=3, reply_to=SimpleNamespace(reply_to_top_id=None, reply_to_msg_id=777,
                                                            forum_topic=True), text="первое в теме")
    checks.append(("первое сообщение темы определяется по reply_to_msg_id",
                   topic_of(debate) == 777, str(topic_of(debate))))
    checks.append(("название темы берётся из служебного сообщения о создании",
                   topic_title_of(forum_message(4, 555, title="Посылки и передачи")) == "Посылки и передачи"
                   and topic_title_of(forum_message(5, 555)) is None, ""))

    class ForumClient:
        def __init__(self, messages):
            self.messages = messages
            self.requested_topics = []
        async def get_messages(self, entity, limit=None, reply_to=None, **kwargs):
            if reply_to is None:
                return self.messages[:limit] if limit else list(self.messages)
            self.requested_topics.append(reply_to)
            return [m for m in self.messages if topic_of(m) == reply_to]

    forum_messages = [
        forum_message(700, 501, title="Посылки Минск-Варшава"),
        forum_message(701, 501),
        forum_message(702, 502, title="Попутчики"),
        forum_message(703, 502),
        forum_message(704, 502),
    ]
    forum_client = ForumClient(forum_messages)
    forum_entity = FakeEntity(-1001777, "Форум-чат", "forum_chat")
    topics = await collect_topics(forum_client, forum_entity, Paced(0), limit=100)
    checks.append(("--list-topics собирает темы с названиями и считает сообщения",
                   (501, "Посылки Минск-Варшава", 2) in topics
                   and (502, "Попутчики", 3) in topics and len(topics) == 2, str(topics)))
    checks.append(("темы сортируются по активности",
                   topics[0][0] == 502, str([t[0] for t in topics])))

    forum_store = HitStore(":memory:")
    forum_source = Source(target="@forum_chat", title="Форум-чат", profile="chat", min_score=4,
                          catchup=10, topics=(501,))
    forum_monitor = Monitor(forum_client, forum_store, [forum_source], silent, Paced(0),
                            dedup_scope="chat", dedup_window=0)
    forum_monitor.entities = {forum_source.target: forum_entity}
    forum_monitor.meta = {forum_source.target: forum_source}
    await forum_monitor.catch_up([forum_source])
    seen_ids = {row[0] for row in forum_store.conn.execute("SELECT msg_id FROM hits").fetchall()}
    checks.append(("catch-up с topics: читается только выбранная тема",
                   forum_client.requested_topics == [501] and seen_ids == {700, 701},
                   f"запрошены темы {forum_client.requested_topics}, находки {sorted(seen_ids)}"))
    topic_row = forum_store.conn.execute(
        "SELECT topic_id, topic_name FROM hits WHERE msg_id=701").fetchone()
    checks.append(("у находки сохранена тема и её название",
                   topic_row == (501, "Посылки Минск-Варшава"), str(topic_row)))

    # без topics читается весь чат
    forum_client.requested_topics.clear()
    open_source = Source(target="@forum_chat", title="Форум-чат", profile="chat", min_score=4, catchup=10)
    open_store = HitStore(":memory:")
    open_monitor = Monitor(forum_client, open_store, [open_source], silent, Paced(0),
                           dedup_scope="chat", dedup_window=0)
    open_monitor.entities = {open_source.target: forum_entity}
    open_monitor.meta = {open_source.target: open_source}
    await open_monitor.catch_up([open_source])
    open_ids = {row[0] for row in open_store.conn.execute("SELECT msg_id FROM hits").fetchall()}
    checks.append(("без topics форум-чат читается целиком",
                   forum_client.requested_topics == [] and len(open_ids) == 5, str(sorted(open_ids))))

    # живой режим: сообщения из других тем игнорируются
    class LiveEvent:
        def __init__(self, message):
            self.message = message
            self.chat_id = message.chat_id

    filtered_store = HitStore(":memory:")
    filtered_monitor = Monitor(forum_client, filtered_store, [forum_source], silent, Paced(0),
                               dedup_scope="chat", dedup_window=0)
    filtered_monitor.entities = {forum_source.target: forum_entity}
    filtered_monitor.meta = {forum_source.target: forum_source}

    async def run_handler(message):
        target = filtered_monitor._target_by_entity(message.chat_id)
        source_here = filtered_monitor.meta.get(target)
        if source_here.topics and topic_of(message) not in source_here.topics:
            filtered_monitor.counter["other_topic"] = filtered_monitor.counter.get("other_topic", 0) + 1
            return
        await filtered_monitor.process_message(message, source_here)

    await run_handler(forum_message(800, 999))          # чужая тема
    await run_handler(forum_message(801, 501))          # наша тема
    live_ids = {row[0] for row in filtered_store.conn.execute("SELECT msg_id FROM hits").fetchall()}
    checks.append(("живой режим: чужая тема отбрасывается, наша ловится",
                   live_ids == {801} and filtered_monitor.counter.get("other_topic") == 1,
                   f"находки {sorted(live_ids)}, отброшено {filtered_monitor.counter.get('other_topic')}"))

    # тема в уведомлении
    notice = format_hit({"chat_title": "Форум-чат", "topic_name": "Посылки Минск-Варшава",
                         "date": NOW.isoformat(), "score": 9, "text": "текст",
                         "link": "https://t.me/forum_chat/801", "category": "parcel",
                         "intent": "offer", "direction": "BY->PL"})
    checks.append(("тема показана в уведомлении",
                   "тема «Посылки Минск-Варшава»" in notice, notice.splitlines()[1]))

    # topics из конфига (числа, строки и ссылки)
    tmp_dir = workdir / "cfg"
    tmp_dir.mkdir(exist_ok=True)
    cfg_path = tmp_dir / "topics.json"
    cfg_path.write_text(json.dumps({
        "sources": [
            {"target": "@forum_chat", "topics": [501, "502"]},
            {"target": "@plain_chat"},
            {"target": "@link_chat", "topics": ["https://t.me/link_chat/777/9"]},
        ]
    }, ensure_ascii=False), encoding="utf-8")
    _defaults, cfg_sources = load_config(str(cfg_path))
    by_target = {s.target: s.topics for s in cfg_sources}
    checks.append(("topics читаются из конфига: числа, строки и ссылка",
                   by_target["@forum_chat"] == (501, 502) and by_target["@plain_chat"] == ()
                   and by_target["@link_chat"] == (777,), str(by_target)))

    # старая база без колонок темы должна мигрировать
    legacy2 = _sqlite3.connect(":memory:")
    legacy_hits = SCHEMA.replace(",\n    topic_id   INTEGER, topic_name TEXT", "")
    legacy2.executescript(legacy_hits)
    old_store2 = HitStore.__new__(HitStore)
    old_store2.path, old_store2.conn = ":memory:", legacy2
    old_store2._migrate()
    hit_cols = {row[1] for row in legacy2.execute("PRAGMA table_info(hits)")}
    checks.append(("старая база получает колонки темы (ALTER TABLE)",
                   {"topic_id", "topic_name"} <= hit_cols, str(sorted(hit_cols))[:120]))

    # ---------- пульс живого режима
    pulse_store = HitStore(":memory:")
    pulse_client = ForumClient(forum_messages)
    pulse_monitor = Monitor(pulse_client, pulse_store, [forum_source], silent, Paced(0),
                            heartbeat_minutes=1)
    pulse_monitor.entities = {forum_source.target: forum_entity}
    first = pulse_monitor.heartbeat_text()
    pulse_monitor.counter.update({"events": 37, "scanned": 37, "matched": 3, "duplicates": 20,
                                  "filtered": 4})
    second = pulse_monitor.heartbeat_text()
    # ---------- регрессия живого режима: event.chat_id — «маркированный» id (-100…)
    from core_telegram import peer_id as _peer_id
    from telethon.tl import types as _tl

    real_channel = _tl.Channel(id=1665760449, title="Частный чат", photo=None, date=None,
                               creator=None, left=None, broadcast=False, verified=None, megagroup=True,
                               restricted=None, signatures=None, min=None, scam=None, has_link=None,
                               has_geo=None, slowmode_enabled=None, access_hash=123, username=None)
    id_source = Source(target="https://t.me/+hash", title="Частный чат", profile="chat",
                       min_score=4, catchup=10)
    id_store = HitStore(":memory:")
    id_monitor = Monitor(ForumClient(forum_messages), id_store, [id_source], silent, Paced(0),
                         dedup_scope="chat", dedup_window=0)
    id_monitor.entities = {id_source.target: real_channel}
    id_monitor.meta = {id_source.target: id_source}
    marked = _peer_id(real_channel)
    checks.append(("живой режим: событие с id -100… находит источник (раньше молча отбрасывалось)",
                   marked == -1001665760449 and id_monitor._target_by_entity(marked) == id_source.target,
                   f"entity.id={real_channel.id}, event.chat_id={marked}"))
    checks.append(("живой режим: сырой id тоже принимается, чужой чат — нет",
                   id_monitor._target_by_entity(real_channel.id) == id_source.target
                   and id_monitor._target_by_entity(-1009999999999) == "", ""))

    class ChannelMessage:
        """Сообщение так, как его видит живой режим: chat_id — маркированный (-100…)."""
        def __init__(self, mid, marked_chat_id, text):
            self.id, self.text, self.date, self.sender_id, self.out = mid, text, NOW, 1, False
            self.chat_id, self.chat_title = marked_chat_id, "Частный чат"
            self.reply_to, self.action = None, None

    async def live_event(message):
        target = id_monitor._target_by_entity(message.chat_id)
        source_here = id_monitor.meta.get(target)
        if source_here is None:
            id_monitor.counter["unknown_chat"] = id_monitor.counter.get("unknown_chat", 0) + 1
            return
        id_monitor.counter["events"] = id_monitor.counter.get("events", 0) + 1
        id_monitor.last_event = (datetime.now().astimezone(), target)
        await id_monitor.process_message(message, source_here)

    await live_event(ChannelMessage(9100, marked, "Еду Брест-Варшава, возьму передачу"))
    live_hits = {row[0] for row in id_store.conn.execute("SELECT msg_id FROM hits").fetchall()}
    checks.append(("живой режим: сообщение из канала дошло до базы",
                   live_hits == {9100} and id_monitor.counter["events"] == 1, str(sorted(live_hits))))
    checks.append(("живой режим: чужой чат считается, но в находки не идёт",
                   id_monitor.counter.get("unknown_chat", 0) == 0, str(id_monitor.counter.get("unknown_chat"))))

    live_pulse = id_monitor.heartbeat_text()
    checks.append(("пульс показывает последнее принятое сообщение",
                   "последнее сообщение" in live_pulse and "+hash" in live_pulse, live_pulse))
    empty_pulse = Monitor(ForumClient(forum_messages), HitStore(":memory:"), [id_source], silent,
                          Paced(0)).heartbeat_text()
    checks.append(("пульс честно говорит, что сообщений ещё не было",
                   "с запуска ни одного сообщения" in empty_pulse, empty_pulse))

    checks.append(("пульс показывает источник, приход сообщений и находки за интервал",
                   "жив, слушаю 1 источник(ов)" in second and "пришло 37" in second
                   and "найдено 3" in second, second))
    checks.append(("пульс за первый интервал не приписывает себе весь прогон",
                   "сообщений не было" in first, first))

    pulse_store.queue_forward("forum_chat", 900)
    pulse_store.conn.execute("INSERT INTO hits (chat_key, msg_id, notified) VALUES ('forum_chat', 901, 0)")
    pulse_store.conn.commit()
    third = pulse_monitor.heartbeat_text()
    checks.append(("пульс сообщает про очередь и неотправленные уведомления",
                   "в очереди 1" in third and "не отправлено уведомлений 1" in third, third))

    pulse_monitor.forwarder = SimpleNamespace(max_per_day=150)
    pulse_store.conn.execute("INSERT INTO forwarded (chat_key, msg_id, ok, mode, error, at) "
                                "VALUES ('forum_chat', 902, 1, 'forwarded', '', ?)",
                             (datetime.now(timezone.utc).isoformat(timespec="seconds"),))
    pulse_store.conn.commit()
    fourth = pulse_monitor.heartbeat_text()
    checks.append(("пульс показывает пересылку сегодня и лимит",
                   "переслано сегодня 1/150" in fourth, fourth))

    # задача пульса реально печатает строки по таймеру и корректно останавливается
    pulse_monitor.heartbeat_minutes = 0.05      # 3 секунды
    task = asyncio.create_task(pulse_monitor._heartbeat_loop())
    await asyncio.sleep(0.2)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    checks.append(("задача пульса останавливается без ошибок", task.cancelled(), ""))

    # ---------- порядок обхода: случайный старт, но тот же состав чатов
    pool = [Source(target=f"@chat{i}", title=f"Чат {i}", profile="chat", min_score=5, catchup=10)
            for i in range(6)]
    same_order = order_sources(pool, "config")
    checks.append(("--order config сохраняет порядок из конфига",
                   [s.target for s in same_order] == [s.target for s in pool], ""))

    shuffled = order_sources(pool, "random", rng=random.Random(1234))
    checks.append(("случайный порядок не теряет и не добавляет чаты",
                   sorted(s.target for s in shuffled) == sorted(s.target for s in pool)
                   and len(shuffled) == len(pool), str([s.target for s in shuffled])))

    starts = {order_sources(pool, "random")[0].target for _ in range(60)}
    checks.append(("случайный порядок действительно меняет первый чат",
                   len(starts) >= 3, f"разных стартов за 60 прогонов: {len(starts)}"))

    checks.append(("один источник и пустой список не ломают случайный порядок",
                   [s.target for s in order_sources(pool[:1], "random")] == ["@chat0"]
                   and order_sources([], "random") == [], ""))

    # названия чатов из конфига подставляются в отчёт, даже если находок по ним не было
    tstore = HitStore(":memory:")
    tstore.bump_stats("granica_online", scanned=21, matched=0)
    plain = tstore.stats_report(days=1)
    titled = tstore.stats_report(days=1, titles_from_config={"granica_online": "Граница онлайн"})
    checks.append(("отчёт подписывает чаты из конфига, где находок ещё не было",
                   "Граница онлайн" not in plain and "Граница онлайн" in titled, ""))

    # ---------- уведомления ботом: 401 не спамит и не теряет находки
    import core_telegram as ct
    import os as _os

    env_backup = {k: _os.environ.get(k) for k in ("TG_BOT_TOKEN", "TG_NOTIFY_CHAT")}
    _os.environ["TG_BOT_TOKEN"] = "123456:FAKE_TOKEN"
    _os.environ["TG_NOTIFY_CHAT"] = "555"

    calls = {"n": 0}

    async def fake_bot_send(hit, token, chat):
        calls["n"] += 1
        return ("HTTP 401 Unauthorized — Telegram не принял токен бота", True)

    real_bot_send = ct.notify_telegram_bot
    ct.notify_telegram_bot = fake_bot_send
    try:
        broken = ct.build_notifier("bot")
        results = [await broken({"text": f"msg {i}", "link": "", "chat_title": "x",
                                 "date": NOW.isoformat(), "score": 1}) for i in range(5)]
        checks.append(("401 выключает уведомления ботом без спама (один запрос вместо пяти)",
                       calls["n"] == 1 and all(r is False for r in results),
                       f"запросов: {calls['n']}, ответы: {results}"))

        good_calls = {"n": 0}

        async def ok_bot_send(hit, token, chat):
            good_calls["n"] += 1
            return ("", False)

        ct.notify_telegram_bot = ok_bot_send
        working = ct.build_notifier("bot")
        ok_results = [await working({"text": "привет", "link": "", "chat_title": "x",
                                     "date": NOW.isoformat(), "score": 1}) for _ in range(3)]
        checks.append(("рабочий токен: каждое уведомление уходит и считается доставленным",
                       good_calls["n"] == 3 and all(r is True for r in ok_results), f"запросов: {good_calls['n']}"))
    finally:
        ct.notify_telegram_bot = real_bot_send
        for k, v in env_backup.items():
            if v is None:
                _os.environ.pop(k, None)
            else:
                _os.environ[k] = v

    # ---------- неотправленные уведомления не помечаются отправленными
    nstore = HitStore(":memory:")

    async def failing_notify(hit):
        return False

    nclient = FwdClient(entity, [])
    nmonitor = Monitor(nclient, nstore, [source], failing_notify, Paced(0),
                       dedup_scope="chat", dedup_window=0)
    nmonitor.entities = {source.target: entity}
    nmonitor.meta = {source.target: source}
    await nmonitor.process_message(fake_message(2001, "Возьму посылку Минск-Варшава 20.09"), source)
    checks.append(("сбой уведомления не помечает его отправленным",
                   nstore.pending_count() == 1 and nmonitor.counter.get("notify_failed") == 1,
                   f"pending={nstore.pending_count()}"))

    # догон: сначала сбой (ничего не отправлено), потом рабочий канал
    sent_hits = []

    async def good_notify(hit):
        sent_hits.append(hit["msg_id"])
        return True

    sent, left = await resend_pending(nstore, failing_notify, 10)
    checks.append(("догон при повторном сбое ничего не теряет",
                   sent == 0 and left == 1, f"sent={sent}, left={left}"))
    sent, left = await resend_pending(nstore, good_notify, 10)
    checks.append(("догон отправляет накопленное и снимает с очереди уведомлений",
                   sent == 1 and left == 0 and sent_hits == [2001], f"sent={sent}, left={left}"))
    sent2, left2 = await resend_pending(nstore, good_notify, 10)
    checks.append(("повторный догон ничего не дублирует", sent2 == 0 and left2 == 0, f"sent={sent2}"))

    # третий хит — превышен лимит 2/сутки
    await fwd_monitor.process_message(
        fake_message(1002, "Кто едет в Варшаву? нужно передать посылку"), source)
    checks.append(("дневной лимит пересылок соблюдается",
                   fwd_monitor.counter.get("forward_limit") == 1 and forwarder.stopped_reason == "daily_limit",
                   str(fwd_monitor.counter)))

    # повторная отправка того же сообщения не уходит снова
    again = await forwarder.send(fake_message(1001, "Возьму посылку Минск-Варшава 20.09, есть места"), {"chat_key": "travelersminsk", "msg_id": 1001})
    checks.append(("повторно то же сообщение не пересылается", again == "duplicate", again))

    # статистика по источникам
    fwd_monitor.flush_stats()
    report = fwd_store.stats_report()
    (workdir / "stats.txt").write_text(report, encoding="utf-8")
    fwd_store.stats_csv(str(workdir / "stats.csv"))
    checks.append(("файл статистики: источник с ключом чата, «переслано», итог за сегодня",
                   "ПО ИСТОЧНИКАМ" in report and "переслано" in report
                   and "@travelersminsk" in report and "СЕГОДНЯ (с местной полуночи): переслано 2" in report
                   and "Посылки/Передачи" in report,
                   ""))
    checks.append(("статистика выгружается в CSV", (workdir / "stats.csv").exists(), ""))

    # проверка пересылки на живом клиенте (--test-forward) — три сценария

    def test_args(**over):
        base = dict(forward_to="@parcel_transfer_bot", forward_mode="forward",
                    forward_fallback="link", forward_dry_run=False)
        return SimpleNamespace(**{**base, **over})

    def sample_message():
        return SimpleNamespace(id=777, text="Еду Минск-Варшава, возьму посылку", date=NOW, sender_id=1, out=False)

    class TfClient(FwdClient):
        async def get_messages(self, entity, limit=None, **kwargs):
            return [sample_message()] if limit == 1 else []

    tf_client = TfClient(entity, [])
    tf_store = HitStore(str(workdir / "tf.sqlite3"))
    tf_source = Source(target="@travelersminsk", title=entity.title, profile="chat", min_score=4, catchup=1)
    code = await monitor_module.test_forward(tf_client, tf_store, [tf_source], Paced(0),
                                             test_args(), {"forward": {"to": "@parcel_transfer_bot"}})
    checks.append(("--test-forward: реальное сообщение ушло боту как forward",
                   code == 0 and 777 in tf_client.forwarded and not tf_client.sent, f"код {code}"))

    tf_restricted = TfClient(entity, [], restricted_ids={777})
    tf_store2 = HitStore(str(workdir / "tf2.sqlite3"))
    code2 = await monitor_module.test_forward(tf_restricted, tf_store2, [tf_source], Paced(0),
                                              test_args(), {"forward": {"to": "@parcel_transfer_bot"}})
    checks.append(("--test-forward: при запрете пересылки уходит текст со ссылкой",
                   code2 == 0 and len(tf_restricted.sent) == 1, f"код {code2}"))

    tf_store_row = tf_store.conn.execute(
        "SELECT mode FROM forwarded WHERE chat_key='travelersminsk' AND msg_id=777").fetchone()
    checks.append(("--test-forward помечает отправку как test (не портит статистику)",
                   tf_store_row is not None and tf_store_row[0] == "test"
                   and tf_store.forwarded_today() == 0
                   and "СЕГОДНЯ (с местной полуночи): переслано 0" in tf_store.stats_report(),
                   f"mode={tf_store_row[0] if tf_store_row else None}, сегодня={tf_store.forwarded_today()}"))
    repeat_forwarder = Forwarder(TfClient(entity, []), "@parcel_transfer_bot", tf_store, Paced(0), mode="forward")
    await repeat_forwarder.prepare()
    repeat_status = await repeat_forwarder.send(sample_message(), {"chat_key": "travelersminsk", "msg_id": 777})
    checks.append(("--test-forward не даёт отправить то же сообщение повторно",
                   tf_store.was_forwarded("travelersminsk", 777) and repeat_status == "duplicate", repeat_status))

    tf_dry = TfClient(entity, [])
    tf_store3 = HitStore(str(workdir / "tf3.sqlite3"))
    code3 = await monitor_module.test_forward(tf_dry, tf_store3, [tf_source], Paced(0),
                                              test_args(forward_dry_run=True),
                                              {"forward": {"to": "@parcel_transfer_bot"}})
    checks.append(("--test-forward: dry-run ничего не отправляет",
                   code3 == 0 and not tf_dry.forwarded and not tf_dry.sent, f"код {code3}"))

    # вложенная структура профиля news: новостной пост не проходит
    news_source = Source(target="@granica_es", profile="news", min_score=6)
    monitor3 = Monitor(client, store, [news_source], silent, Paced(0))
    monitor3.entities = {news_source.target: entity}
    monitor3.meta = {news_source.target: news_source}
    news_hit = await monitor3.process_message(
        fake_message(300, "Электронная очередь в зоне ожидания: как зарегистрироваться, пошаговая инструкция"), news_source)
    checks.append(("profile=news отсекает новости", news_hit is None, ""))

    # ---------------------------------------------------------- 3. FloodWait
    section("FloodWait")
    from telethon.errors import FloodWaitError
    state = {"n": 0}

    async def flaky():
        state["n"] += 1
        if state["n"] == 1:
            raise FloodWaitError(request=None, capture=1)
        return "ok"

    result = await call(flaky, Paced(0), label="flood-test")
    checks.append(("FloodWait пережит, запрос повторён", result == "ok" and state["n"] == 2, str(state)))

    # ---------------------------------------------------------- несколько аккаунтов
    section("Аккаунты: конфиг, чаты, лимиты")

    multi_defaults = {"forward": {"to": "@parcel_transfer_bot", "mode": "forward", "max_per_day": 180},
                      "accounts": {"main": {"session": "monitor_session",
                                            "forward": {"to": "@bot_one", "max_per_day": 60}},
                                   "second": {"session": "second",
                                              "forward": {"to": "@bot_two", "max_per_day": 40}}}}
    fargs = SimpleNamespace(session="monitor_session", forward_to=None, forward_max_per_day=None,
                            forward_mode=None, forward_fallback=None, account=None)
    accs = resolve_accounts(fargs, multi_defaults)
    checks.append(("все аккаунты из конфига поднимаются в одном процессе",
                   [a.name for a in accs] == ["main", "second"],
                   ", ".join(a.name for a in accs)))
    checks.append(("у аккаунта своя сессия и свой получатель",
                   accs[0].session == "monitor_session" and accs[0].forward["to"] == "@bot_one"
                   and accs[1].session == "second" and accs[1].forward["to"] == "@bot_two",
                   f"{accs[0].session}/{accs[0].forward['to']} · {accs[1].session}/{accs[1].forward['to']}"))
    checks.append(("лимит пересылок у каждого аккаунта свой",
                   accs[0].forward["max_per_day"] == 60 and accs[1].forward["max_per_day"] == 40,
                   f"{accs[0].forward['max_per_day']} / {accs[1].forward['max_per_day']}"))
    checks.append(("общие настройки forward подхватываются аккаунтом без своих",
                   resolve_accounts(fargs, {"forward": {"to": "@bot", "mode": "copy", "max_per_day": 90},
                                            "accounts": {"main": {"session": "s1"}}})[0].forward["mode"] == "copy",
                   "mode=copy"))
    checks.append(("enabled: false выключает аккаунт",
                   [a.name for a in resolve_accounts(fargs, {
                       "forward": {}, "accounts": {"main": {"session": "s1"},
                                                   "old": {"enabled": False, "session": "s2"}}})] == ["main"],
                   "old пропущен"))
    checks.append(("--account выбирает один аккаунт",
                   [a.name for a in resolve_accounts(
                       SimpleNamespace(session="monitor_session", forward_to=None,
                                       forward_max_per_day=None, forward_mode=None,
                                       forward_fallback=None, account="second"),
                       multi_defaults)] == ["second"],
                   "second"))

    old_style = SimpleNamespace(session="monitor_session", forward_to=None, forward_max_per_day=None,
                                forward_mode=None, forward_fallback=None, account=None)
    legacy_accs = resolve_accounts(old_style, {"forward": {"to": "@bot", "max_per_day": 180}})
    checks.append(("конфиг без accounts работает как раньше: один аккаунт main",
                   len(legacy_accs) == 1 and legacy_accs[0].name == "main"
                   and legacy_accs[0].forward["max_per_day"] == 180,
                   f"{legacy_accs[0].name}, лимит {legacy_accs[0].forward['max_per_day']}"))

    split_sources = [Source(target="@chat_a", title="A", account="main"),
                     Source(target="@chat_b", title="B", account="second"),
                     Source(target="@chat_c", title="C", ),
                     Source(target="@chat_d", title="D", account="auto"),
                     Source(target="@chat_e", title="E", account="auto")]
    buckets = sources_for_account(split_sources, accs)
    checks.append(("чаты разложены по аккаунтам: каждый следит за своими",
                   [x.target for x in buckets["main"]] == ["@chat_a", "@chat_c", "@chat_d"]
                   and [x.target for x in buckets["second"]] == ["@chat_b", "@chat_e"],
                   f"main: {len(buckets['main'])} чатов, second: {len(buckets['second'])}"))
    checks.append(("чат без account уходит первому аккаунту",
                   "@chat_c" in [x.target for x in buckets["main"]], "@chat_c -> main"))
    checks.append(("account: auto распределяет по кругу",
                   [x.target for x in buckets["main"]] .count("@chat_d") == 1
                   and [x.target for x in buckets["second"]].count("@chat_e") == 1, "chat_d/chat_e разведены"))

    section("Аккаунты: лимиты, очередь и статистика по отдельности")

    acc_store = HitStore(str(workdir / "accounts.sqlite3"))
    for _ in range(3):
        acc_store.mark_forwarded("chat_a", 100 + _, ok=True, mode="forwarded", account="main")
    acc_store.mark_forwarded("chat_b", 200, ok=True, mode="forwarded", account="second")
    acc_store.mark_forwarded("chat_c", 300, ok=True, mode="forwarded", account="")  # старый стиль
    acc_store.mark_forwarded("chat_b", 201, ok=False, mode="queued", account="second")
    acc_store.mark_forwarded("chat_a", 104, ok=False, mode="queued", account="main")
    checks.append(("дневной счётчик считается по каждому аккаунту отдельно",
                   acc_store.forwarded_today("main") == 3 and acc_store.forwarded_today("second") == 1,
                   f"main={acc_store.forwarded_today('main')}, second={acc_store.forwarded_today('second')}"))
    checks.append(("без указания аккаунта счётчик видит всех",
                   acc_store.forwarded_today() == 5, str(acc_store.forwarded_today())))
    checks.append(("в очереди на добор только свои отложенные",
                   acc_store.deferred_queue("second") == [("chat_b", 201)]
                   and acc_store.deferred_queue("main") == [("chat_a", 104)]
                   and acc_store.deferred_count() == 2,
                   f"second={acc_store.deferred_queue('second')}, всего {acc_store.deferred_count()}"))

    acc_store.bump_stats("chat_a", account="main", scanned=50, matched=5, forwarded=3)
    acc_store.bump_stats("chat_b", account="second", scanned=40, matched=2, forwarded=1)
    acc_store.save_hit({"chat_key": "chat_b", "chat_title": "B", "chat_id": "1", "username": "b",
                        "msg_id": 200, "date": NOW.isoformat(), "sender_id": "1", "sender_name": "x",
                        "text": "Еду Варшава, возьму передачу", "score": 9, "category": "parcel",
                        "intent": "offer", "direction": "BY->PL", "countries": [], "hits": ["варшава"],
                        "link": "https://t.me/b/200", "found_at": NOW.isoformat(),
                        "topic_id": None, "topic_name": "", "account": "second"})
    report = acc_store.stats_report(titles_from_config={"chat_a": "A", "chat_b": "B"})
    checks.append(("в отчёте есть колонка «аккаунт» и сводка по аккаунтам",
                   "аккаунт" in report and "ПО АККАУНТАМ" in report
                   and "second" in report.split("ПО АККАУНТАМ")[1], "секции на месте"))
    checks.append(("хит помнит, каким аккаунтом найден",
                   acc_store.conn.execute("SELECT account FROM hits WHERE msg_id=200").fetchone()[0] == "second",
                   "second"))

    # старая база: записи без аккаунта должны стать main, чтобы лимит и статистика не обнулились
    legacy_db = workdir / "legacy_accounts.sqlite3"
    if legacy_db.exists():
        legacy_db.unlink()
    old_conn = _sqlite3.connect(legacy_db)
    old_conn.executescript("""CREATE TABLE forwarded (chat_key TEXT, msg_id INTEGER, ok INTEGER,
        mode TEXT, error TEXT, at TEXT, PRIMARY KEY (chat_key, msg_id));
        INSERT INTO forwarded VALUES ('chat_a', 1, 1, 'forwarded', '', '2026-01-01T00:00:00+00:00');""")
    old_conn.commit()
    old_conn.close()
    migrated = HitStore(str(legacy_db))
    checks.append(("старая база без аккаунтов: история помечена main",
                   migrated.conn.execute("SELECT account FROM forwarded WHERE msg_id=1").fetchone()[0] == "main",
                   "account=main"))

    section("Аккаунты: пересылка")

    class AccClient:
        def __init__(self, tag=""):
            self.sent = []
            self.tag = tag

        async def get_entity(self, target):
            return SimpleNamespace(id=1, title=target, username=str(target).lstrip("@"))

        async def forward_messages(self, target, messages=None):
            self.sent.append((self.tag or getattr(target, "username", "?"), messages[0].id))
            return SimpleNamespace(id=messages[0].id)

        async def send_message(self, target, text, **kw):
            self.sent.append((self.tag or getattr(target, "username", "?"), "link"))
            return SimpleNamespace(id=1)

    shared_store = HitStore(str(workdir / "shared.sqlite3"))
    main_fwd = Forwarder(AccClient("main"), "@bot_one", shared_store, Paced(0), max_per_day=2,
                         account="main")
    second_fwd = Forwarder(AccClient("second"), "@bot_two", shared_store, Paced(0), max_per_day=1,
                           account="second")
    await main_fwd.prepare()
    await second_fwd.prepare()

    def mk_hit(mid, chat="chat_a"):
        return {"chat_key": chat, "chat_id": "1", "msg_id": mid, "username": chat,
                "chat_title": chat, "date": NOW.isoformat(), "sender_name": "x", "text": "Еду Брест-Варшава"}

    r1 = await main_fwd.send(SimpleNamespace(id=501), mk_hit(501))
    r2 = await main_fwd.send(SimpleNamespace(id=502), mk_hit(502))
    r3 = await main_fwd.send(SimpleNamespace(id=503), mk_hit(503))
    s1 = await second_fwd.send(SimpleNamespace(id=601), mk_hit(601, "chat_b"))
    s2 = await second_fwd.send(SimpleNamespace(id=602), mk_hit(602, "chat_b"))
    checks.append(("лимит main не тратит лимит second: два аккаунта шлют параллельно",
                   (r1, r2, r3) == ("forwarded", "forwarded", "limit")
                   and (s1, s2) == ("forwarded", "limit"),
                   f"main {r1}/{r2}/{r3}, second {s1}/{s2}"))
    checks.append(("каждый аккаунт видит только свой дневной счётчик",
                   main_fwd.sent_today == 2 and second_fwd.sent_today == 1,
                   f"{main_fwd.sent_today} / {second_fwd.sent_today}"))
    checks.append(("отложенные разных аккаунтов не смешиваются",
                   shared_store.deferred_queue("main") == [("chat_a", 503)]
                   and shared_store.deferred_queue("second") == [("chat_b", 602)],
                   f"{shared_store.deferred_queue('main')} / {shared_store.deferred_queue('second')}"))
    checks.append(("дедуп общий: тот же хит вторым аккаунтом не отправляется",
                   shared_store.was_forwarded("chat_a", 501) and shared_store.was_forwarded("chat_b", 601),
                   "общая база"))

    section("Аккаунты: пульс и уведомления")

    class PulseStore2(HitStore):
        pass

    pulse_accounts = HitStore(str(workdir / "pulse_acc.sqlite3"))
    silent_acc = lambda *a, **k: asyncio.sleep(0, result=True)
    mon_a = Monitor(None, pulse_accounts, [Source(target="@chat_a", title="A")],
                    silent_acc, Paced(0), account="main", show_account=True, heartbeat_minutes=15)
    mon_a.entities = {"@chat_a": SimpleNamespace(id=1, title="A")}
    pulse = mon_a.heartbeat_text()
    checks.append(("пульс подписан именем аккаунта, когда их несколько",
                   "[main]" in pulse, pulse.split("·")[0].strip()))
    mon_solo = Monitor(None, pulse_accounts, [Source(target="@chat_a", title="A")],
                       silent_acc, Paced(0), account="main", show_account=False, heartbeat_minutes=15)
    mon_solo.entities = {"@chat_a": SimpleNamespace(id=1, title="A")}
    checks.append(("с одним аккаунтом пульс без подписи — как раньше",
                   "[main]" not in mon_solo.heartbeat_text(), mon_solo.heartbeat_text()[:12]))

    class NotifySpy:
        def __init__(self):
            self.texts = []

        async def __call__(self, text, notify=True):
            self.texts.append(text)
            return True

    spy = NotifySpy()
    mon_multi = Monitor(None, pulse_accounts, [Source(target="@chat_a", title="A")],
                        spy, Paced(0), account="second", show_account=True)
    mon_multi.source = SimpleNamespace(target="@chat_a")
    hit_payload = {"chat_key": "chat_a", "chat_title": "A", "chat_id": "1", "username": "a",
                   "msg_id": 700, "date": NOW.isoformat(), "sender_name": "x",
                   "text": "Еду Варшава, возьму передачу", "score": 9, "category": "parcel",
                   "intent": "offer", "direction": "BY->PL", "countries": [], "hits": ["варшава"],
                   "link": "https://t.me/a/700", "topic_id": None, "topic_name": "", "account": "second"}
    await spy(format_hit(hit_payload), notify=True)
    checks.append(("в уведомлении видно, чей аккаунт нашёл",
                   "аккаунт second" in spy.texts[0].lower(),
                   spy.texts[0].splitlines()[-1][:60]))

    section("Аккаунты: флаги, доктор, обход")

    parser = build_parser()
    parsed = parser.parse_args(["--account", "second"])
    checks.append(("есть флаг --account", parsed.account == "second", "--account second"))
    checks.append(("флаги пересылки по-прежнему None по умолчанию (чтобы не перекрывать конфиг)",
                   parsed.forward_max_per_day is None and parsed.forward_to is None,
                   "None"))
    doctor_src = Path("monitor.py").read_text()
    checks.append(("доктор показывает аккаунты и файлы сессий",
                   "аккаунты:" in doctor_src and "файла нет, потребуется вход" in doctor_src,
                   "секция в --doctor"))
    # несколько аккаунтов = несколько сессий, но ОДНА пара ключей приложения: частая ошибка —
    # вписать в TG_API_ID/TG_API_HASH значения через запятую, по аккаунту на каждое
    checks.append(("доктор отличает «несколько значений через запятую» от «обрезано»",
                   doctor_src.count("содержит несколько значений") == 2
                   and "общие для всех аккаунтов" in doctor_src,
                   "ветки для TG_API_ID и TG_API_HASH"))
    # получатель уведомлений один: список в TG_NOTIFY_CHAT означал бы молчаливую недоставку
    checks.append(("доктор требует числовой TG_NOTIFY_CHAT, а не «что-нибудь непустое»",
                   "это не числовой id" in doctor_src and "получатель уведомлений ОДИН" in doctor_src,
                   "ветка проверки chat_id"))
    order_check = order_sources(split_sources, "random")
    checks.append(("случайный порядок работает и с несколькими аккаунтами",
                   sorted(x.target for x in order_check) == sorted(x.target for x in split_sources),
                   f"{len(order_check)} чатов"))

    # ---------------------------------------------------------- схема B: пульс разового прохода
    section("Схема B: пульс разового прохода")
    once_src = Path("monitor.py").read_text(encoding="utf-8")
    checks.append(("разовый проход (--once) пишет пульс — иначе панель в схеме B не видит живость",
                   "monitor.log_pulse(read=read_total, found=found_total)" in once_src,
                   "ветка --once в main()"))

    b_store = HitStore(":memory:")
    b_source = Source(target="@once_chat", title="Разовый чат", profile="chat", min_score=4, catchup=10)
    b_other = Source(target="@other_chat", title="Чужой чат", profile="chat", min_score=4, catchup=10)
    b_entity = FakeEntity(-1009999999999, b_source.title, username="once_chat")

    async def b_pass(messages, account="main"):
        """Один разовый проход: catch-up -> flush_stats -> пульс (ровно как в ветке --once)."""
        client = FakeClient(b_entity, messages)
        mon = Monitor(client, b_store, [b_source], silent, Paced(0), account=account)
        mon.entities = {b_source.target: b_entity}
        mon.meta = {b_source.target: b_source}
        await mon.catch_up([b_source])
        mon.flush_stats()
        keys = [mon.chat_key(s) for s in mon.sources]
        read_total, found_total = b_store.totals_for_chats(keys)
        mon.log_pulse(read=read_total, found=found_total)
        return mon

    # база «помнит» проход двухчасовой давности: по нему панель считает окно «за час»
    two_hours_ago = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat(timespec="seconds")
    b_store.log_heartbeat("pulse", account="main", detail="прочитано 1, найдено 1", ts=two_hours_ago)

    pass1 = await b_pass([
        fake_message(200, "Возьму посылку из Минска в Варшаву, еду 20.09, есть 2 места в машине"),
        fake_message(201, "нужно передать документы в Вильнюс, кто едет на этой неделе?"),
        fake_message(202, "Подписывайтесь на канал, скидки 50%"),
    ])
    checks.append(("проход 1: 2 объявления из 3 сообщений",
                   pass1.counter["matched"] == 2 and pass1.counter["scanned"] == 3,
                   str(pass1.counter)))
    b_pulses = b_store.heartbeats_since(hours=24.0, kind="pulse", account="main")
    b_read, b_found = HitStore.parse_pulse_detail(b_pulses[-1]["detail"])
    checks.append(("пульс прохода хранит накопительные суммы из базы, а не счётчики процесса",
                   (b_read, b_found) == (3, 2) and len(b_pulses) == 2,
                   f"detail={b_pulses[-1]['detail']}"))
    checks.append(("суммы считаются только по чатам своего аккаунта (второй аккаунт не мешает)",
                   b_store.totals_for_chats([pass1.chat_key(b_other)]) == (0, 0)
                   and b_store.totals_for_chats([]) == (3, 2),
                   f"чужой чат: {b_store.totals_for_chats([pass1.chat_key(b_other)])}"))
    checks.append(("панель сразу видит аккаунт живым: пульс свежий",
                   b_store.heartbeat_age_minutes("pulse", account="main") < 1.0,
                   f"{b_store.heartbeat_age_minutes('pulse', account='main'):.2f} мин"))

    # второй проход — новый контейнер: счётчики процесса с нуля, суммы в базе растут
    pass2 = await b_pass([
        fake_message(203, "Еду завтра из Гродно в Белосток, возьму небольшую посылку, есть место"),
        fake_message(204, "Правительство Литвы продлило ограничения до 30 ноября"),
    ])
    checks.append(("проход 2: счётчики процесса снова с нуля, находка одна",
                   pass2.counter["scanned"] == 2 and pass2.counter["matched"] == 1,
                   str(pass2.counter)))
    b_progress = b_store.pulse_progress(hours=1.0, account="main")
    checks.append(("нагрузка за час считает оба прохода (4 прочитано, 2 найдено)",
                   b_progress == (4, 2), f"pulse_progress={b_progress}"))

    # контраст: если писать счётчики процесса (как было до этой правки), разница всегда ноль
    c_store = HitStore(":memory:")
    c_store.log_heartbeat("pulse", account="main", detail="прочитано 3, найдено 2", ts=two_hours_ago)
    c_store.log_heartbeat("pulse", account="main", detail="прочитано 3, найдено 2")   # проход 1
    c_store.log_heartbeat("pulse", account="main", detail="прочитано 2, найдено 1")   # проход 2
    checks.append(("без сумм из базы схема B показывала бы «прочитано 0 за час» — регрессия закрыта",
                   c_store.pulse_progress(hours=1.0, account="main") == (0, 0),
                   f"pulse_progress={c_store.pulse_progress(hours=1.0, account='main')}"))


    # ------------------------------------------------- диагностика источников
    section("Диагностика источников (--check-sources)")
    monitor_src = Path("monitor.py").read_text(encoding="utf-8", errors="replace")

    # Классификация ошибок Telegram: текст, а не тип исключения — проверяется без Telethon.
    cases = [
        ("ValueError: Cannot get entity from https://t.me/+abc", "https://t.me/+abc", "join"),
        ("ChannelPrivateError: The channel specified is private", "@closed", "join"),
        ("UsernameNotOccupiedError: Nobody is using this username", "@opechatka", "missing"),
        ("UsernameInvalidError: The username is invalid", "@opechatka", "missing"),
        ("FloodWaitError: A wait of 12 seconds is required", "@chan", "flood"),
        ("InviteHashExpiredError: invite hash expired", "https://t.me/+old", "expired"),
        ("RuntimeError: something odd", "@chan", "error"),
    ]
    for text, target, want in cases:
        verdict, advice = monitor_module.classify_source_error(text, target)
        checks.append((f"ошибка «{text.split(':')[0]}» = {want}",
                       verdict == want and bool(advice), f"{verdict}: {advice[:40]}"))

    # ссылка-приглашение отличается от обычного чата: про неё можно сказать «--auto-join»
    join_link = monitor_module.classify_source_error("Cannot get entity", "https://t.me/+abc")[1]
    join_plain = monitor_module.classify_source_error("Cannot get entity", "@closed")[1]
    checks.append(("совет для ссылки-приглашения упоминает --auto-join",
                   "--auto-join" in join_link, join_link[:60]))
    checks.append(("для закрытого чата без ссылки --auto-join не советуем (он не поможет)",
                   "--auto-join" not in join_plain, join_plain[:60]))

    # ключи чатов: по ним ищется статистика в базе
    mk = lambda target, **kw: monitor_module.Source(target=target, **kw)
    checks.append(("ключ @username = имя без @ в нижнем регистре",
                   monitor_module.source_chat_key(mk("@TravelersMinsk")) == "travelersminsk",
                   monitor_module.source_chat_key(mk("@TravelersMinsk"))))
    checks.append(("ключ ссылки-приглашения = invite:<hash>",
                   monitor_module.source_chat_key(mk("https://t.me/+CmQyl50rf-NlODFi"))
                   == "invite:CmQyl50rf-NlODFi",
                   monitor_module.source_chat_key(mk("https://t.me/+CmQyl50rf-NlODFi"))))
    checks.append(("Monitor.chat_key и общая функция дают одно и то же",
                   monitor_module.Monitor.chat_key(None, mk("@some_chat"))
                   == monitor_module.source_chat_key(mk("@some_chat")), "ok"))

    # замечания по конфигу без сети
    srcs = [mk("@a", account="main"), mk("@b", account="second"), mk("@c", account="")]
    accs = [monitor_module.AccountConfig(name="main", session="monitor_session", forward={}),
            monitor_module.AccountConfig(name="second", session="second_session", forward={})]
    buckets = monitor_module.sources_for_account(srcs, accs)
    notes = " ".join(monitor_module.diagnose_sources_config(srcs, accs, buckets, None))
    checks.append(("конфиг: источник без account: достаётся первому аккаунту — об этом сказано",
                   "без account:" in notes and "main" in notes, notes[:80]))

    dupes = [mk("@a", account="main"), mk("@a", account="main")]
    notes_dup = " ".join(monitor_module.diagnose_sources_config(
        dupes, accs, monitor_module.sources_for_account(dupes, accs), None))
    checks.append(("конфиг: чат-дубль замечается", "дважды" in notes_dup, notes_dup[:60]))

    idle = [mk("@a", account="main")]
    notes_idle = " ".join(monitor_module.diagnose_sources_config(
        idle, accs, monitor_module.sources_for_account(idle, accs), None))
    checks.append(("конфиг: аккаунт без чатов — простой виден заранее",
                   "простаивает" in notes_idle, notes_idle[:70]))

    off = [mk("@a", account="main", enabled=False)]
    notes_off = " ".join(monitor_module.diagnose_sources_config(
        off, accs, monitor_module.sources_for_account(off, accs), None))
    checks.append(("конфиг: выключенный источник назван", "выключено в конфиге" in notes_off,
                   notes_off[:70]))

    # «читался раньше, но пропал из конфига» — берётся из базы
    store_diag = monitor_module.HitStore(":memory:")
    store_diag.bump_stats("gone_chat", scanned=5, matched=1, saved=1, forwarded=0, account="main")
    notes_db = " ".join(monitor_module.diagnose_sources_config(idle, accs,
                                                        monitor_module.sources_for_account(idle, accs),
                                                        store_diag))
    checks.append(("конфиг: чат из базы, которого нет в списке, назван",
                   "нет в конфиге" in notes_db and "gone_chat" in notes_db, notes_db[:90]))

    # проверка читает конфиг, но не трогает базу: флаг есть и ведёт в свою функцию
    checks.append(("флаг --check-sources есть в monitor.py",
                   '"--check-sources"' in monitor_src, ""))
    checks.append(("--check-sources диспетчеризуется в check_sources()",
                   "await check_sources(args, defaults, sources, store, api_id, api_hash)"
                   in monitor_src, ""))
    checks.append(("--force отключает защиту «радар работает» (для контейнера)",
                   'getattr(args, "force", False)' in monitor_src, ""))

    # живая проверка источников на заглушке клиента: вердикты и сводка
    class FakeSourceClient:
        """get_entity/get_messages без сети: что отвечать — задаётся списком."""

        def __init__(self, behaviour: dict, messages: int = 1):
            self.behaviour, self.messages = behaviour, messages

        async def get_entity(self, target):
            if target in self.behaviour:
                raise RuntimeError(self.behaviour[target])
            return SimpleNamespace(id=1, title="fake")

        async def get_messages(self, entity, limit=1):
            if not self.messages:
                return []
            stamp = datetime(2026, 9, 27, 18, 41, tzinfo=timezone.utc)
            return [SimpleNamespace(id=5, date=stamp)]

    paced = monitor_module.Paced(0)
    ok_client = FakeSourceClient({})
    verdict, detail = await monitor_module.probe_source(ok_client, mk("@ok"), paced)
    checks.append(("живая проверка: доступный чат = «читается» с датой последнего сообщения",
                   verdict == "ok" and "27.09 18:41" in detail, f"{verdict}: {detail}"))

    empty_client = FakeSourceClient({}, messages=0)
    verdict, detail = await monitor_module.probe_source(empty_client, mk("@empty"), paced)
    checks.append(("живая проверка: пустой чат = «ПУСТО», а не «читается»",
                   verdict == "empty", f"{verdict}: {detail}"))

    join_client = FakeSourceClient({"@closed": "Cannot get entity from @closed"})
    verdict, detail = await monitor_module.probe_source(join_client, mk("@closed"), paced)
    checks.append(("живая проверка: закрытый чат = «нужно вступить»",
                   verdict == "join", f"{verdict}: {detail}"))

    missing_client = FakeSourceClient({"@opechatka": "Nobody is using this username"})
    verdict, detail = await monitor_module.probe_source(missing_client, mk("@opechatka"), paced)
    checks.append(("живая проверка: опечатка в имени = «не найден»",
                   verdict == "missing", f"{verdict}: {detail}"))


    # ------------------------------------------- служебные сообщения (не находки)
    section("Служебные сообщения: сводка и падения")

    # Находки уходят пересылкой аккаунта получателю из sources.yaml (forward.to), а
    # TG_NOTIFY_CHAT — канал хозяина: как прошёл проход, что упало. Разделяем.
    store_svc = monitor_module.HitStore(":memory:")
    saved_env = {k: os.environ.get(k) for k in ("TG_BOT_TOKEN", "TG_NOTIFY_CHAT")}
    os.environ["TG_BOT_TOKEN"] = "1234567890:AAH-test-token-abcdefghij"
    os.environ["TG_NOTIFY_CHAT"] = "999888777"
    try:
        svc = monitor_module.ServiceNotify(store_svc, mode="auto", every_hours=6.0)
        checks.append(("ServiceNotify: auto включает бота, когда токен и chat_id заданы",
                       svc.enabled is True and svc.why_disabled() == "", svc.why_disabled()))

        text = monitor_module.ServiceNotify.pass_summary(
            now=datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc), seconds=44.0,
            read=412, found=3, forwarded=3,
            per_account=[("main", 300, 2), ("second", 112, 1)],
            errors=0, db_total="27 совпадений", gap_minutes=None)
        checks.append(("сводка: новых/найдено/переслано и разбивка по аккаунтам",
                       "новых сообщений 412, найдено 3, переслано 3" in text
                       and "main: новых 300, найдено 2" in text
                       and "second: новых 112, найдено 1" in text, text.splitlines()[1]))
        seen_text = monitor_module.ServiceNotify.pass_summary(
            now=datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc), seconds=10.0,
            read=30, found=2, forwarded=2, per_account=[("main", 30, 2)], errors=0,
            db_total="10 совпадений", seen_before=740)
        checks.append(("«новых» и «взято из чата» — разные числа: повторы видны отдельной строкой",
                       "новых сообщений 30" in seen_text and "уже видели 740" in seen_text,
                       seen_text.splitlines()[2]))
        checks.append(("сводка: в шапке время прохода и длительность",
                       datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc).astimezone().strftime("%d.%m %H:%M") in text
                       and "44 с" in text, text.splitlines()[0]))

        gap_text = monitor_module.ServiceNotify.pass_summary(
            now=datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc), seconds=10.0,
            read=0, found=0, forwarded=0, per_account=[("main", 0, 0)], errors=0,
            db_total="0 совпадений", gap_minutes=45.0, expected_minutes=10.0)
        checks.append(("сводка: простой вдвое больше обычного виден",
                       "45 мин назад" in gap_text and "простаивал" in gap_text,
                       gap_text.splitlines()[-1]))

        quiet_text = monitor_module.ServiceNotify.pass_summary(
            now=datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc), seconds=10.0,
            read=0, found=0, forwarded=0, per_account=[("main", 0, 0)], errors=0,
            db_total="0 совпадений", gap_minutes=11.0, expected_minutes=10.0)
        checks.append(("сводка: обычная пауза между проходами не тревожит",
                       "простаивал" not in quiet_text, ""))

        # антиспам: плановая сводка — не чаще раза в every часов. Отметка лежит в базе,
        # поэтому перезапуск контейнера (в облаке он каждый проход) счётчик не сбрасывает.
        store_svc.bot_state_set("service:summary",
                                datetime.now(timezone.utc).isoformat(timespec="seconds"))
        checks.append(("антиспам: свежая отметка в базе держит паузу",
                       monitor_module.ServiceNotify(store_svc)._due("summary") is False,
                       str(store_svc.bot_state_get("service:summary"))[:40]))
        checks.append(("антиспам: на пустой базе плановая сводка уходит",
                       monitor_module.ServiceNotify(
                           monitor_module.HitStore(":memory:"))._due("summary") is True, ""))
        old_stamp = (datetime.now(timezone.utc) - timedelta(hours=7)).isoformat(timespec="seconds")
        store_svc.bot_state_set("service:summary", old_stamp)
        checks.append(("антиспам: через every часов сводка снова уходит",
                       monitor_module.ServiceNotify(store_svc)._due("summary") is True, old_stamp))
        store_svc.bot_state_set("service:summary", "не-дата")
        checks.append(("антиспам: испорченная отметка не блокирует отправку",
                       monitor_module.ServiceNotify(store_svc)._due("summary") is True, ""))

        # выключенные каналы
        os.environ["TG_NOTIFY_CHAT"] = ""
        no_chat = monitor_module.ServiceNotify(store_svc, mode="auto")
        checks.append(("без TG_NOTIFY_CHAT канал выключен и причина названа",
                       no_chat.enabled is False and "TG_NOTIFY_CHAT" in no_chat.why_disabled(),
                       no_chat.why_disabled()))
        os.environ["TG_NOTIFY_CHAT"] = "999888777"
        off = monitor_module.ServiceNotify(store_svc, mode="none")
        checks.append(("--service-notify none выключает канал",
                       off.enabled is False and "none" in off.why_disabled(), off.why_disabled()))
    finally:
        for key, value in saved_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    fail_text = monitor_module.ServiceNotify.failure_text(RuntimeError("контейнер не поднялся"))
    checks.append(("падение прохода: понятный текст с типом ошибки",
                   "Проход упал" in fail_text and "RuntimeError" in fail_text
                   and "контейнер не поднялся" in fail_text, fail_text[:60]))

    # флаги и проводка
    parser_src = Path("monitor.py").read_text(encoding="utf-8", errors="replace")
    checks.append(("флаг --service-notify есть, выбор auto/bot/none",
                   '"--service-notify", choices=("auto", "bot", "none")' in parser_src, ""))
    checks.append(("сводка отправляется после прохода, а не вместо него",
                   "# служебная сводка прохода" in parser_src
                   and 'await service.send(text, key="summary"' in parser_src, ""))
    checks.append(("падение прохода уходит в TG_NOTIFY_CHAT и пишется в журнал ошибок",
                   'key="failure", force=True' in parser_src
                   and "store.log_error(type(exc).__name__" in parser_src, ""))


    # ----------------------------------------------------- бюджет прохода (схема B)
    section("Бюджет прохода: радар укладывается в отведённое время")

    # В схеме B проход один: если его оборвут снаружи по таймауту, не успеют записаться
    # ни пульс, ни счётчики, ни очередь пересылок. Поэтому радар следит за временем сам.
    mon_src = Path("monitor.py").read_text(encoding="utf-8", errors="replace")

    class _FakeClient:
        def __init__(self):
            self.calls = 0

    mon = monitor_module.Monitor(_FakeClient(), monitor_module.HitStore(":memory:"), [], None,
                                 core_telegram.Paced(0.0), deadline=None)
    checks.append(("без бюджета времени читаем всё (своя машина, живой режим)",
                   mon.time_left() == float("inf") and mon.flood_budget() is None, ""))

    mon2 = monitor_module.Monitor(_FakeClient(), monitor_module.HitStore(":memory:"), [], None,
                                  core_telegram.Paced(0.0), deadline=time.monotonic() + 100,
                                  flood_wait_limit=30)
    checks.append(("с бюджетом: остаток виден и FloodWait им ограничен",
                   90 <= mon2.time_left() <= 100 and mon2.flood_budget() == 30.0,
                   f"{mon2.time_left():.0f} с, лимит {mon2.flood_budget()}"))

    mon3 = monitor_module.Monitor(_FakeClient(), monitor_module.HitStore(":memory:"), [], None,
                                  core_telegram.Paced(0.0), deadline=time.monotonic() + 10)
    checks.append(("без лимита FloodWait ждём не дольше остатка бюджета",
                   0 < mon3.flood_budget() <= 10.0, f"{mon3.flood_budget():.1f}"))

    # просроченный бюджет: catch_up не начинает новые чаты, а помечает их на следующий раз
    passed = monitor_module.Monitor(_FakeClient(), monitor_module.HitStore(":memory:"), [], None,
                                    core_telegram.Paced(0.0), deadline=time.monotonic() - 1)
    sources_left = [monitor_module.Source(target="@a", catchup=50, topics=(), min_score=0),
                    monitor_module.Source(target="@b", catchup=50, topics=(), min_score=0)]
    passed.entities = {"@a": object(), "@b": object()}
    await passed.catch_up(sources_left)
    checks.append(("просроченный бюджет: чаты не читаются, а откладываются на следующий проход",
                   passed.catchup_left == ["@a", "@b"], str(passed.catchup_left)))

    # закрытый чат (ChannelPrivateError) не повторяется: раньше 4 попытки с паузами 5+10+15 с съедали ~40 с на чат
    from telethon.errors import ChannelPrivateError as _CPE, ServerError as _SE
    perm_calls = {"n": 0}
    async def private_factory():
        perm_calls["n"] += 1
        raise _CPE(request=None)
    t_perm = time.monotonic()
    try:
        await core_telegram.call(private_factory, core_telegram.Paced(0.0), label="catchup(@closed)")
        perm_note = "прошло"
    except _CPE:
        perm_note = "ошибка"
    checks.append(("закрытый чат: ответ «нет» не повторяется (одна попытка и без пауз)",
                   perm_note == "ошибка" and perm_calls["n"] == 1 and time.monotonic() - t_perm < 3, str(perm_calls)))
    srv_calls = {"n": 0}
    async def server_factory():
        srv_calls["n"] += 1
        if srv_calls["n"] < 2:
            raise _SE(request=None, message="x")
        return "ok"
    _orig_sleep = asyncio.sleep
    async def _fast_sleep(_s, *a, **k):
        await _orig_sleep(0)
    asyncio.sleep = _fast_sleep
    try:
        srv_res = await core_telegram.call(server_factory, core_telegram.Paced(0.0), label="x")
    finally:
        asyncio.sleep = _orig_sleep
    checks.append(("сбой сервера Telegram (5xx) по-прежнему повторяется", srv_res == "ok" and srv_calls["n"] == 2, str(srv_calls)))

    # FloodWait дольше бюджета — не спим, а пропускаем чат
    async def flood_factory():
        from telethon.errors import FloodWaitError
        raise FloodWaitError(request=None, capture=600)

    paced_fast = core_telegram.Paced(0.0)
    paced_fast.max_wait = lambda: 30.0
    try:
        await core_telegram.call(flood_factory, paced_fast, retries=1, label="get_entity(@a)")
        waited = "дождался"
    except core_telegram.FloodWaitTooLong as exc:
        waited = str(exc)
    checks.append(("FloodWait дольше бюджета: не спим, а пропускаем чат",
                   "пропущен" in waited and "725" in waited, waited[:90]))

    paced_slow = core_telegram.Paced(0.0)
    paced_slow.max_wait = lambda: 1e9
    try:
        async def tiny_factory():
            from telethon.errors import FloodWaitError
            raise FloodWaitError(request=None, capture=1)
        await core_telegram.call(tiny_factory, paced_slow, retries=1, label="tiny")
        tiny_note = "дошло"
    except core_telegram.FloodWaitTooLong:
        tiny_note = "пропустили по бюджету — зря"
    except Exception:                                   # noqa: BLE001 - исчерпал попытки
        tiny_note = "ждал, как и раньше"
    checks.append(("короткий FloodWait в бюджете ждём, как и раньше (обычный режим не сломан)",
                   tiny_note == "ждал, как и раньше", tiny_note))
    checks.append(("сколько проспали по FloodWait и на каком вызове — запоминается (видно в /accounts)",
                   5.9 < paced_slow.slept < 8 and paced_slow.flood_label == "tiny"
                   and core_telegram.Paced(0.0).slept == 0.0, f"{paced_slow.slept:.1f} {paced_slow.flood_label}"))
    checks.append(("«на связи, но не читает»: 1 сообщение при обычных 262 — тоже тревога; нормальное чтение и новый аккаунт без истории — нет",
                   core_telegram.reading_stalled(1, 262, 12) and core_telegram.reading_stalled(0, 262, 12)
                   and not core_telegram.reading_stalled(30, 262, 12) and not core_telegram.reading_stalled(0, 5, 12)
                   and not core_telegram.reading_stalled(1, 262, 5), ""))
    from bot_panel import BotPanel as _BPt
    line_t = _BPt._read_line(object.__new__(_BPt), {"read_today": 1, "read_avg": 262, "stalled": True,
                                                    "read_health": {"resolved": 27, "chats": 27, "left": 21, "failed": 6,
                                                                    "kinds": {"ChannelPrivateError": 6},
                                                                    "timing": {"setup_s": 250, "read_s": 40, "slept_s": 180,
                                                                               "flood_label": "join(@x)"}}})
    checks.append(("/accounts: куда ушёл проход — подготовка, чтение и сколько ждали FloodWait",
                   "подготовка чатов 250 с, чтение 40 с" in line_t and "ждать 180 с (join(@x))" in line_t and "почти ничего" in line_t,
                   line_t[:240]))

    line_u = _BPt._read_line(object.__new__(_BPt), {"read_today": 14, "read_avg": 6056, "stalled": True,
                                                    "read_health": {"resolved": 50, "chats": 93,
                                                                    "unresolved_by_status": {"deferred": 40, "error": 3},
                                                                    "timing": {"setup_s": 140, "read_s": 60, "slept_s": 0}}})
    checks.append(("/accounts: почему не все чаты в работе (отложены / ошибка) и тайминг видны и без «не дошли до»",
                   "40 — отложены" in line_u and "3 — не разрешились" in line_u and "подготовка чатов 140 с" in line_u, line_u[:260]))
    txt_u = monitor_module.read_health_text({"chats": 93, "resolved": 50, "unresolved_by_status": {"deferred": 40, "error": 3},
                                             "unresolved_notes": {"error": "не разрешился: ValueError"},
                                             "timing": {"setup_s": 140, "read_s": 60, "slept_s": 0}}, 14, 6056)
    checks.append(("тревога «не читает»: в тексте причина по чатам и куда ушёл проход",
                   "Не в работе: 40 — отложены" in txt_u and "Последний проход: подготовка чатов 140 с" in txt_u, txt_u[-200:]))

    text_left = monitor_module.ServiceNotify.pass_summary(
        now=datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc), seconds=540.0,
        read=100, found=0, forwarded=0, per_account=[("main", 100, 0)], errors=0,
        db_total="0 совпадений", leftover=["@c", "@d"])
    checks.append(("сводка честно говорит, сколько чатов не успел",
                   "не успел прочитать 2 чатов" in text_left and "в следующий раз" in text_left,
                   text_left.splitlines()[-1]))
    text_by = monitor_module.ServiceNotify.pass_summary(
        now=datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc), seconds=287.0,
        read=99, found=6, forwarded=6, per_account=[("main", 14, 2), ("third", 16, 2)], errors=0,
        db_total="0 совпадений", leftover=["@a", "@b", "@c"],
        leftover_by=[("main", 0, 20), ("second", 1, 26), ("third", 2, 52)])
    checks.append(("сводка: сколько не прочитано у каждого аккаунта (из скольких чатов); у кого нуль — не пишется",
                   "не успел прочитать 3 чатов (second 1 из 26, third 2 из 52)" in text_by and "main 0" not in text_by,
                   text_by.splitlines()[-1]))
    checks.append(("сводка без отложенных чатов не пугает",
                   "не успел" not in monitor_module.ServiceNotify.pass_summary(
                       now=datetime(2026, 9, 28, 12, 40, tzinfo=timezone.utc), seconds=10.0,
                       read=0, found=0, forwarded=0, per_account=[], errors=0,
                       db_total="0 совпадений"), ""))
    checks.append(("бюджет берётся из RADAR_TIMEOUT, если флагом не задан",
                   "env_timeout = float(os.getenv(\"RADAR_TIMEOUT\")" in mon_src
                   and "budget = env_timeout * 0.75" in mon_src, ""))
    # Регрессия: бюджет считали ПОСЛЕ создания Monitor'ов, и проход падал через 7 секунд
    # с UnboundLocalError: deadline. Проверяем порядок по дереву кода, а не по тексту.
    tree = ast.parse(mon_src)
    fn = next(n for n in ast.walk(tree)
              if isinstance(n, ast.AsyncFunctionDef) and n.name == "async_main")
    assign = use = None
    for node in ast.walk(fn):
        if isinstance(node, ast.Name) and node.id == "deadline":
            if isinstance(node.ctx, ast.Store):
                assign = node.lineno if assign is None else min(assign, node.lineno)
            else:
                use = node.lineno if use is None else max(use, node.lineno)
    checks.append(("бюджет считается до создания Monitor'ов (иначе UnboundLocalError)",
                   assign is not None and use is not None and assign < use,
                   f"присвоение {assign}, использование {use}"))

    checks.append(("флаги --pass-budget и --flood-wait-limit описаны",
                   '"--pass-budget"' in mon_src and '"--flood-wait-limit"' in mon_src, ""))
    # Проход обязан быть короче интервала cron: иначе контейнер не засыпает, а Cloudflare
    # не обновляет приложение с живым инстансом — деплой падает уже после сборки образа.
    cfg = Path("wrangler.jsonc").read_text(encoding="utf-8", errors="replace")
    timeout_s = float(re.search(r'"RADAR_TIMEOUT":\s*"(\d+)"', cfg).group(1))
    cron = re.search(r'"crons":\s*\[\s*"([^"]+)"', cfg).group(1)
    step_match = re.match(r"\*/(\d+) \* \* \* \*", cron)
    cron_s = float(step_match.group(1)) * 60 if step_match else 0.0
    checks.append(("проход короче интервала cron: контейнер успевает заснуть",
                   cron_s > 0 and timeout_s < cron_s * 0.9,
                   f"RADAR_TIMEOUT {timeout_s:.0f} с, cron каждые {cron_s:.0f} с"))
    checks.append(("RADAR_TIMEOUT не выходит за предел Workers на cron (900 с)",
                   timeout_s <= 900, f"{timeout_s:.0f} с"))


    # ------------------------------------------ второй аккаунт не должен голодать
    section("Очерёдность аккаунтов: бюджет не достаётся всегда первому")

    # Проход читает аккаунты по очереди, и бюджет часто кончается на первом: без ротации
    # второй аккаунт не читался бы никогда (в первом живом прогоне так и вышло — main
    # прочитал 310 сообщений, second — 0).
    rot_store = monitor_module.HitStore(":memory:")
    pair = [(SimpleNamespace(name="main"), None, None),
            (SimpleNamespace(name="second"), None, None)]
    order = []
    for _ in range(4):
        rotated = monitor_module.rotate_runners(list(pair), rot_store)
        order.append(rotated[0][0].name)
    checks.append(("аккаунты чередуются: первый не забирает весь бюджет себе",
                   order == ["main", "second", "main", "second"], str(order)))
    checks.append(("очерёдность помнят в базе, а не в памяти (контейнер живёт один проход)",
                   monitor_module.rotate_runners(list(pair), monitor_module.HitStore(":memory:")
                                                 )[0][0].name == "main", ""))
    checks.append(("один аккаунт — ротация не нужна и ничего не ломает",
                   monitor_module.rotate_runners(pair[:1], rot_store)[0][0].name == "main", ""))
    checks.append(("ротация вызывается перед проходом, а не только в тестах",
                   "runners = rotate_runners(runners, store)" in mon_src, ""))


    # ----------------------------------------- команды из Telegram без отдельной панели
    section("Команды из Telegram: разбор в конце прохода")

    class _FakeTransport:
        def __init__(self, updates):
            self.updates, self.sent = updates, []

        async def get_updates(self, offset, timeout=0):
            return [] if offset == -1 else [u for u in self.updates if u["update_id"] >= offset]

        async def send_message(self, chat_id, text, **kwargs):
            self.sent.append(text)
            return True, ""

        async def send_document(self, chat_id, path, caption=""):
            return True, ""

    os.environ["TG_BOT_TOKEN"] = "1234567890:AAH-test-token-abcdefghij"
    os.environ["TG_NOTIFY_CHAT"] = "999888777"
    try:
        cmd_store = monitor_module.HitStore(":memory:")
        cmd_store.bot_state_set("pass:last_seconds", "370")
        transport = _FakeTransport([
            {"update_id": 10, "message": {"chat": {"id": 999888777}, "text": "/cost"}},
            {"update_id": 11, "message": {"chat": {"id": 999888777}, "text": "/status"}},
        ])
        answered = await monitor_module.answer_pending_commands(cmd_store, [], transport=transport)
        checks.append(("команды из Telegram разбираются в конце прохода (панель отдельно не нужна)",
                       answered == 2 and len(transport.sent) == 2, f"ответов {answered}"))
        checks.append(("на /cost отвечают деньгами, на /status — состоянием радара",
                       any("Стоимость" in text for text in transport.sent)
                       and any("Радар" in text for text in transport.sent),
                       transport.sent[0].splitlines()[0][:50]))
        again = await monitor_module.answer_pending_commands(cmd_store, [], transport=transport)
        checks.append(("одна команда — один ответ: offset помнят между проходами",
                       again == 0, f"повторных ответов {again}"))
        checks.append(("флаг --tg-commands есть, auto/on/off",
                       '"--tg-commands", choices=("auto", "on", "off")' in mon_src, ""))
        checks.append(("длительность прохода пишется в базу — /cost считает от неё",
                       'store.bot_state_set("pass:last_seconds"' in mon_src, ""))
        version_store = monitor_module.HitStore(":memory:")
        version_transport = _FakeTransport([
            {"update_id": 20, "message": {"chat": {"id": 999888777}, "text": "/version"}},
        ])
        version_source = monitor_module.Source(target="@demo", title="Демо", account="main")
        version_account = SimpleNamespace(name="main", session="monitor_session", forward={"max_per_day": 180})
        version_answered = await monitor_module.answer_pending_commands(
            version_store, [version_account], transport=version_transport,
            buckets={"main": [version_source]}, sources=[version_source])
        checks.append(("/version в коротком проходе показывает реальное число чатов из конфига",
                       version_answered == 1 and any("чатов 1" in text for text in version_transport.sent),
                       version_transport.sent[0].splitlines()[2] if version_transport.sent else "нет ответа"))
        checks.append(("сбой бота не роняет проход (команды в отдельном try)",
                       "команды из Telegram не обработаны" in mon_src, ""))
    finally:
        os.environ.pop("TG_BOT_TOKEN", None)
        os.environ.pop("TG_NOTIFY_CHAT", None)

    # ------------------------------------------------- выключатели
    section("Выключатели: 0/1 в Variables воркера, без деплоя")
    for raw, want in (("1", True), ("on", True), ("true", True),
                      ("0", False), ("off", False), ("выкл", False)):
        os.environ["TEST_FLAG"] = raw
        checks.append((f"переменная «{raw}» — это {'вкл' if want else 'выкл'}",
                       monitor_module.env_flag("TEST_FLAG", True) is want, ""))
    os.environ["TEST_FLAG"] = "  "
    checks.append(("пусто или опечатка — значение по умолчанию, а не выключение",
                   monitor_module.env_flag("TEST_FLAG", True) is True
                   and monitor_module.env_flag("TEST_FLAG", False) is False, ""))
    os.environ.pop("TEST_FLAG", None)
    checks.append(("переменной нет вовсе — значение по умолчанию",
                   monitor_module.env_flag("TEST_FLAG", True) is True, ""))

    os.environ["TG_BOT_TOKEN"] = "123456:TEST-TOKEN"
    os.environ["TG_NOTIFY_CHAT"] = "42"
    os.environ["TG_COMMANDS"] = "0"
    checks.append(("TG_COMMANDS=0 выключает команды, даже когда токен и чат заданы",
                   not monitor_module.tg_commands_enabled(SimpleNamespace(tg_commands="auto")),
                   monitor_module.tg_commands_reason(SimpleNamespace(tg_commands="auto"))[:48]))
    os.environ["TG_COMMANDS"] = "1"
    checks.append(("TG_COMMANDS=1 команды включает",
                   monitor_module.tg_commands_enabled(SimpleNamespace(tg_commands="auto")), ""))
    os.environ.pop("TG_COMMANDS", None)
    os.environ.pop("TG_BOT_TOKEN", None)
    os.environ.pop("TG_NOTIFY_CHAT", None)
    checks.append(("RADAR_ON=0 останавливает проход до входа в аккаунты",
                   'env_flag("RADAR_ON", True)' in mon_src and "проход пропущен" in mon_src, ""))
    checks.append(("состояние выключателей видно в логе прохода, а не Only в дашборде",
                   "выключатели: RADAR_ON=1" in mon_src, ""))
    cfg_src = Path("wrangler.jsonc").read_text(encoding="utf-8", errors="replace")
    js_src = Path("src/index.js").read_text(encoding="utf-8", errors="replace")
    import json as _json2, re as _re2, shutil as _sh2, subprocess as _sp2
    checks.append(("выключатели RADAR_ON и TG_COMMANDS ПЕРЕДАЮТСЯ в контейнер (раньше не передавались — 0 не действовал)",
                   "RADAR_ON: String(env.RADAR_ON" in js_src and "TG_COMMANDS: String(env.TG_COMMANDS" in js_src, ""))
    checks.append(("Worker сам проверяет RADAR_ON на каждом cron-тике и в /run, контейнер не будит",
                   "if (!radarOn(env))" in js_src and js_src.count("radarOn(env)") >= 3, ""))
    checks.append(("деплой не стирает выключатели: keep_vars, а в vars RADAR_ON/TG_COMMANDS не заданы",
                   '"keep_vars": true' in cfg_src and '"RADAR_ON": ' not in cfg_src and '"TG_COMMANDS": ' not in cfg_src, ""))
    fn = _re2.search(r"function radarOn\(env\) \{.*?\n\}", js_src, _re2.S)
    if fn and _sh2.which("node"):
        script = fn.group(0) + "\nconsole.log(JSON.stringify(%s.map(v => radarOn(v === null ? {} : {RADAR_ON: v}))));" % _json2.dumps(
            ["0", "off", " 0 ", "OFF", "1", "on", "", "yes", None])
        got = _sp2.run(["node", "-e", script], capture_output=True, text=True, timeout=20).stdout.strip()
        checks.append(("radarOn: 0/off выключают, 1/пусто/нет переменной/«yes» — включено",
                       got == "[false,false,false,false,true,true,true,true,true]", got))

    # ------------------------------------------------- метка сборки
    section("Метка сборки: видно, какой код реально работает в облаке")
    import hashlib
    marker = monitor_module.build_marker()
    expected = hashlib.sha256(Path(monitor_module.__file__).read_bytes()).hexdigest()[:8]
    checks.append(("метка сборки — 8 символов sha256 по исходнику monitor.py",
                   len(marker) == 8 and all(ch in "0123456789abcdef" for ch in marker), marker))
    checks.append(("метка совпадает с sha256 файла и не меняется между вызовами",
                   marker == expected and monitor_module.build_marker() == marker, expected))
    checks.append(("в логе чата «взято» и «новых» — разные числа, а не одно «прочитано»",
                   "взято {len(messages or [])}, новых {fresh}" in mon_src
                   and "scanned_before" in mon_src, ""))
    checks.append(("«старше N ч пропущено» считается за чат, а не накопительно за проход",
                   "too_old_before" in mon_src, ""))
    checks.append(("метка печатается в конце прохода — её видно в /status и /log",
                   "код: monitor.py {build_marker()}" in mon_src, ""))
    checks.append(("меню команд регистрируется в конце прохода: иначе в Telegram их не видно",
                   "panel.register_commands()" in mon_src
                   and "async def set_my_commands" in open(str(Path(monitor_module.__file__).with_name("bot_panel.py")), encoding="utf-8").read(),
                   ""))
    checks.append(("выключенные команды не молчат: причина видна в логе прохода",
                   "команды из Telegram выключены: {tg_commands_reason(args)}" in mon_src
                   and "def tg_commands_reason" in mon_src, ""))

    # команды бота разбираются ДО чтения чатов: оборванный проход не должен глушить бота
    first_call = mon_src.find('handle_tg_commands(args, store, accounts, label="в начале прохода",')
    login_loop = mon_src.find("runners: list[tuple[AccountConfig, object, Monitor]] = []")
    checks.append(("команды бота разбираются до входа в аккаунты: сломанная сессия их не глушит",
                   0 < first_call < login_loop, f"{first_call} < {login_loop}"))

    # один сломанный аккаунт не останавливает проход остальных
    class DeadClient:
        async def start(self):
            raise type("AuthKeyDuplicatedError", (Exception,), {})("dup")
    dead_acc = SimpleNamespace(name="second", session="second_session")
    try:
        await monitor_module.connect_client(DeadClient(), dead_acc, SimpleNamespace())
        dead_exit = False
    except SystemExit:
        dead_exit = True
    checks.append(("вход сломанной сессии: причина запоминается (для сообщения в бота)",
                   dead_exit and monitor_module.CONNECT_FAILURES.get("second", ("",))[0] == "AuthKeyDuplicatedError",
                   str(monitor_module.CONNECT_FAILURES)))
    # сбой серверов Telegram при входе («RPCError -500: No workers running») — не выход из аккаунта
    monitor_module.LOGIN_RETRY_PAUSE = 0.0
    class FlakyClient:
        def __init__(self, fails):
            self.fails, self.starts, self.disconnects = fails, 0, 0
        async def start(self):
            self.starts += 1
            if self.starts <= self.fails:
                raise type("ServerError", (Exception,), {})("RPCError -500: No workers running")
        async def disconnect(self):
            self.disconnects += 1
    flaky = FlakyClient(2)
    await monitor_module.connect_client(flaky, SimpleNamespace(name="fourth", session="fourth_session"), SimpleNamespace())
    checks.append(("сбой Telegram -500 при входе: повторяем (до 3 попыток), на третьей вошли — без ошибок",
                   flaky.starts == 3 and flaky.disconnects == 2, f"попыток {flaky.starts}"))
    flaky_dead = FlakyClient(99)
    monitor_module.CONNECT_FAILURES.pop("fourth", None)
    try:
        await monitor_module.connect_client(flaky_dead, SimpleNamespace(name="fourth", session="fourth_session"), SimpleNamespace())
        flaky_exit = False
    except SystemExit:
        flaky_exit = True
    checks.append(("если Telegram так и не ответил: ровно 3 попытки, причина ServerError запомнена как временная",
                   flaky_exit and flaky_dead.starts == 3
                   and monitor_module.CONNECT_FAILURES["fourth"][0] in monitor_module.TRANSIENT_LOGIN_KINDS,
                   str(monitor_module.CONNECT_FAILURES.get("fourth"))[:90]))
    monitor_module.CONNECT_FAILURES.pop("fourth", None)
    flaky_auth = FlakyClient(0)
    class DeadAuth(FlakyClient):
        async def start(self):
            self.starts += 1
            raise type("AuthKeyUnregisteredError", (Exception,), {})("dead")
    dead_auth = DeadAuth(0)
    try:
        await monitor_module.connect_client(dead_auth, SimpleNamespace(name="fourth", session="fourth_session"), SimpleNamespace())
    except SystemExit:
        pass
    checks.append(("настоящая смерть сессии не повторяется: одна попытка, это не временный сбой",
                   dead_auth.starts == 1 and "AuthKeyUnregisteredError" not in monitor_module.TRANSIENT_LOGIN_KINDS, ""))
    monitor_module.CONNECT_FAILURES.pop("fourth", None)
    mon_text = Path("monitor.py").read_text(encoding="utf-8")
    seg = mon_text[mon_text.index("transient = fail_kind in TRANSIENT_LOGIN_KINDS"):][:1400]
    checks.append(("временный сбой входа не пишет «вышел из аккаунта» и не портит статусы чатов (record_login/no_login только для настоящих)",
                   "if not transient:" in seg and seg.index("if not transient:") < seg.index("record_login(")
                   and seg.index("record_login(") < seg.index("record_account_chats(") and "transient_failed.append" in seg, ""))
    class EofClient:                        # Telethon спрашивает телефон: сессия не авторизована
        def __init__(self, reply=None):
            self.reply, self.connected = reply, True
        def is_connected(self):
            return self.connected
        async def start(self):
            raise EOFError("EOF when reading a line")
        async def __call__(self, request):
            if self.reply:
                raise type(self.reply, (Exception,), {})("401")
            return []
    import sqlite3 as _sq3x
    import tempfile as _tmpx
    sess_dir = Path(_tmpx.mkdtemp())
    empty_base = str(sess_dir / "empty_session")            # файла нет вообще
    keyed_base = str(sess_dir / "keyed_session")            # файл с ключом
    _conn = _sq3x.connect(keyed_base + ".session")
    _conn.execute("CREATE TABLE sessions (dc_id INTEGER, server_address TEXT, port INTEGER, auth_key BLOB, takeout_id INTEGER)")
    _conn.execute("INSERT INTO sessions VALUES (2, '1.2.3.4', 443, ?, NULL)", (b"k" * 256,))
    _conn.commit()
    _conn.close()
    for base, reply, want in ((empty_base, None, "SessionFileEmpty"),
                              (keyed_base, "AuthKeyUnregisteredError", "AuthKeyUnregisteredError"),
                              (keyed_base, "SessionRevokedError", "SessionRevokedError"),
                              (keyed_base, None, "SessionNotAuthorized")):
        try:
            await monitor_module.connect_client(EofClient(reply), SimpleNamespace(name="second", session=base),
                                                SimpleNamespace())
        except SystemExit:
            pass
        got = monitor_module.CONNECT_FAILURES.get("second", ("", ""))
        checks.append((f"EOFError при входе -> точная причина {want}", got[0] == want, f"{got[0]}: {got[1][:60]}"))

    # слежение за сеансами: первый снимок молчит, новый чужой сеанс — тревога с IP, свой (current) — нет
    def _auth(hash_, ip, current=False, device="Pixel", created=datetime(2026, 10, 20, tzinfo=timezone.utc)):
        return SimpleNamespace(hash=hash_, current=current, device_model=device, platform="Android",
                               system_version="14", app_name="Telegram", app_version="10", official_app=True,
                               ip=ip, country="Georgia", region="Tbilisi", date_created=created, date_active=created)
    class SecClient:
        def __init__(self):
            self.auths = [_auth(1, "10.0.0.1", current=True), _auth(2, "10.0.0.2")]
            self.msgs = [SimpleNamespace(id=5, message="Login code: 12345. Do not give this code to anyone.",
                                         date=datetime(2026, 10, 24, tzinfo=timezone.utc))]
        async def __call__(self, request):
            return SimpleNamespace(authorizations=self.auths)
        async def get_messages(self, entity, limit=8):
            return self.msgs
    class SecService:
        def __init__(self):
            self.sent = []
        async def send(self, text, key="", force=False):
            self.sent.append((key, text))
            return True
    sec_store, sec_service, sec_client = HitStore(":memory:"), SecService(), SecClient()
    await monitor_module.watch_account_security(sec_service, sec_client, sec_store, "second", every_minutes=0)
    first_silent = not sec_service.sent
    sec_client.auths.append(_auth(3, "203.0.113.9", device="Chrome", created=datetime(2026, 10, 24, 9, 0, tzinfo=timezone.utc)))
    sec_client.msgs.append(SimpleNamespace(id=6, message="Новый вход. Мы обнаружили вход с устройства Chrome, IP 203.0.113.9. Код 54321",
                                           date=datetime(2026, 10, 24, tzinfo=timezone.utc)))
    await monitor_module.watch_account_security(sec_service, sec_client, sec_store, "second", every_minutes=0)
    texts = " | ".join(t for _k, t in sec_service.sent)
    checks.append(("сеансы: первый снимок молчит, новый чужой сеанс -> 🚨 с IP, страной и устройством",
                   first_silent and "🚨" in texts and "203.0.113.9" in texts and "Georgia" in texts and "Chrome" in texts
                   and "10.0.0.1" not in texts.split("🔔")[0], texts[:120]))
    checks.append(("сообщение Telegram про вход доходит, а код входа спрятан",
                   "🔔" in texts and "54321" not in texts and "•••••" in texts and "12345" not in texts, ""))
    sec_service.sent.clear()
    sec_client.auths = [_auth(1, "10.0.0.1", current=True), _auth(3, "203.0.113.9", device="Chrome")]
    await monitor_module.watch_account_security(sec_service, sec_client, sec_store, "second", every_minutes=0)
    checks.append(("исчезнувший сеанс — сообщение ℹ️, повторных тревог нет",
                   any("исчез сеанс" in t for _k, t in sec_service.sent) and not any("🚨" in t for _k, t in sec_service.sent), ""))
    monitor_module.record_session_key(sec_store, "second", monitor_module.session_file_info(keyed_base + ".session"))
    monitor_module.record_login(sec_store, "second", True)
    monitor_module.record_login(sec_store, "second", False, "AuthKeyUnregisteredError", "x")
    diag = monitor_module.login_diagnosis(sec_store, "second", keyed_base + ".session", "AuthKeyUnregisteredError")
    checks.append(("при смерти сеанса в сообщении: точная причина, ключ, последний вход и сеансы с IP",
                   "AuthKeyUnregisteredError" in diag and "Последний раз радар работал" in diag
                   and "тот же, что работал" in diag and "203.0.113.9" in diag and "Telegram не сообщает" in diag, diag[:100]))
    from bot_panel import AccountView, BotPanel
    sec_panel = BotPanel(sec_store, transport=object(), accounts=[AccountView(name="second", max_per_day=10)])
    sec_answer = sec_panel.dispatch("/security").text
    checks.append(("/security показывает сеансы с IP и состояние входа", "203.0.113.9" in sec_answer and "second" in sec_answer, sec_answer[:80]))
    checks.append(("в 🚨 про новый вход есть сводка «сейчас в аккаунте»", "Сейчас в аккаунте: других сеансов" in texts, texts[:60]))
    checks.append(("/security: строка про других сеансов (сколько и откуда)",
                   "👁 других сеансов 1" in sec_answer and "работали 0" in sec_answer and "Tbilisi" in sec_answer, sec_answer[:200]))
    sec_accounts = BotPanel(sec_store, transport=object(), accounts=[AccountView(name="second", max_per_day=10)]).dispatch("/accounts").text
    checks.append(("/accounts: строка про других сеансов со ссылкой на /security",
                   "👁 других сеансов 1" in sec_accounts and "/security second" in sec_accounts, sec_accounts[:200]))
    from core_telegram import format_sessions_summary as _fss, sessions_summary as _ss
    ref = "2026-10-28T12:00:00+00:00"
    sample = [{"current": True, "active": ref, "created": ref},
              {"current": False, "country": "São Paulo", "region": "Brazil", "created": "2026-10-26T15:21:00+00:00", "active": "2026-10-28T11:45:00+00:00"},
              {"current": False, "country": "Mauá", "region": "Brazil", "created": "2026-10-28T02:28:00+00:00", "active": "2026-10-28T02:34:00+00:00"},
              {"current": False, "country": "Mauá", "region": "Brazil", "created": "2026-10-27T20:37:00+00:00", "active": "bad"}]
    got = _ss(sample, ref)
    checks.append(("сводка сеансов: радар не считается, за час работал 1 из 3, места сгруппированы",
                   got["others"] == 3 and got["recent"] == 1 and got["places"] == {"São Paulo, Brazil": 1, "Mauá, Brazil": 2},
                   str(got)))
    checks.append(("сводка сеансов: текст и случай «только радар»",
                   "других сеансов 3, за последний час работали 1" in _fss(got) and "Mauá, Brazil ×2" in _fss(got)
                   and "только радар" in _fss(_ss([{"current": True}], ref)), _fss(got)[:100]))
    # ---------- чтение аккаунта: пульс «на связи» не значит «читает»
    from core_telegram import reading_stalled as _rs
    checks.append(("чтение: ноль прочитанного к утру при обычных 100/день — тревога; ночью или при тихом аккаунте — нет",
                   _rs(0, 100, 12) and not _rs(0, 100, 5) and not _rs(0, 3, 12) and not _rs(7, 100, 12), ""))
    rd_store = HitStore(":memory:")
    from datetime import date as _date, timedelta as _td
    today_s = datetime.now().astimezone().strftime("%Y-%m-%d")
    for back, amount in ((1, 120), (2, 80), (3, 100)):
        rd_store.bump_stats("granica_x", day=(datetime.now().astimezone() - _td(days=back)).strftime("%Y-%m-%d"),
                            account="second", scanned=amount)
    rd_store.bump_stats("other", day=(datetime.now().astimezone() - _td(days=1)).strftime("%Y-%m-%d"), account="main", scanned=500)
    r_today, r_avg = rd_store.account_reads("second")
    checks.append(("чтение: сегодня 0, среднее за прошлые дни 100 (чужие аккаунты не примешиваются)",
                   r_today == 0 and abs(r_avg - 100) < 0.01, f"{r_today} {r_avg}"))
    class RdService:
        def __init__(self):
            self.sent = []
        async def send(self, text, key="", force=False):
            self.sent.append((key, text))
            return True
    rd_service = RdService()
    rd_monitor = SimpleNamespace(read_failures=[("@a", "FrozenMethodInvalidError"), ("@b", "FrozenMethodInvalidError")],
                                 meta={"@a": 1, "@b": 2}, sources=[1, 2, 3], catchup_left=[])
    health = monitor_module.record_read_health(rd_store, "second", rd_monitor)
    monitor_module._state_put(rd_store, "account:second:chats", {"items": [
        {"target": "@a", "status": "deferred"}, {"target": "@b", "status": "ok"}, {"target": "@c", "status": "ok"}]})
    health = monitor_module.record_read_health(rd_store, "second", rd_monitor)
    checks.append(("чтение: для недоступных чатов записан статус вступления (ждёт очереди / «участник», но закрыт)",
                   health.get("failed_by_status") == {"deferred": 1, "ok": 1} and health.get("failed_examples") == ["@a", "@b"],
                   str(health)))
    health_txt = monitor_module.read_health_text(health, 0, 100)
    checks.append(("тревога «не читает» объясняет закрытые чаты: сколько ждёт вступления и сколько в чате, но закрыто",
                   "ждёт очереди" in health_txt and "бан в чате" in health_txt and "@a" in health_txt, health_txt))
    sent_night = await monitor_module.check_reading_stalled(rd_service, rd_store, "second", hour=5)
    sent_day = await monitor_module.check_reading_stalled(rd_service, rd_store, "second", hour=12)
    sent_repeat = await monitor_module.check_reading_stalled(rd_service, rd_store, "second", hour=12)
    checks.append(("чтение: здоровье прохода записано (доступно 2 из 3, 2 сбоя FrozenMethodInvalidError)",
                   health["resolved"] == 2 and health["unresolved"] == 1 and health["failed"] == 2
                   and health["kinds"] == {"FrozenMethodInvalidError": 2}, str(health)))
    checks.append(("чтение: тревога в бот — днём, с причинами и подсказкой /chats; ночью молчит",
                   not sent_night and sent_day and "не прочитал ни одного" in rd_service.sent[0][1]
                   and "FrozenMethodInvalidError ×2" in rd_service.sent[0][1] and "/chats" in rd_service.sent[0][1],
                   str(rd_service.sent)[:160]))
    checks.append(("чтение: одинаковая тревога не повторяется в тот же день",
                   not sent_repeat and len(rd_service.sent) == 1,
                   f"повтор отправлен: {sent_repeat}, сообщений: {len(rd_service.sent)}"))
    rd_store.log_heartbeat("pulse", account="second", detail="прочитано 1, найдено 0")
    from bot_panel import AccountView as _AV2, BotPanel as _BP2
    rd_panel = _BP2(rd_store, transport=object(), accounts=[_AV2(name="second", max_per_day=180)])
    rd_panel._hour = lambda: 12
    rd_text = rd_panel.dispatch("/accounts").text
    checks.append(("/accounts: «на связи, но не читает», прочитано сегодня 0 при обычных ≈100, сбои чтения видны",
                   "на связи, но не читает ⚠️" in rd_text and "прочитано сегодня 0 (обычно ≈100 в день)" in rd_text
                   and "чатов доступно 2 из 3" in rd_text and "FrozenMethodInvalidError ×2" in rd_text, rd_text[:260]))
    rd_panel._hour = lambda: 4
    checks.append(("/accounts: ночью 0 прочитанного — не тревога",
                   "на связи, но не читает" not in rd_panel.dispatch("/accounts").text, ""))

    from core_telegram import format_join_snapshot as _fjs
    pub_snap = {"facts": ["супергруппа", "публичный @otvezut"], "notes": [],
                "messages": [{"date": None, "text": "#водитель Еду в Минск", "buttons": []}]}
    priv_snap = {"facts": ["приватный чат по приглашению"], "notes": [], "messages": []}
    info_flap = {"kind": "NotMemberAfterJoin", "stage": "flap", "detail": "x"}
    checks.append(("снимок вступления: публичный чат читается без вступления — «ничего делать не нужно», без «пройди проверку»",
                   "ничего делать не нужно" in _fjs("third", "otvezut", info_flap, pub_snap)
                   and "пройди проверку" not in _fjs("third", "otvezut", info_flap, pub_snap)
                   and "пройди проверку" in _fjs("third", "x", info_flap, priv_snap), ""))
    # ---------- имя профиля аккаунта
    from profile_names import FEMALE as _FEM, MALE as _MAL, SURNAMES as _SUR, pick_name as _pick
    pn_a, pn_b = _pick("second|1"), _pick("second|1")
    checks.append(("имя профиля: выбор детерминирован, пол и фамилия согласованы",
                   pn_a == pn_b and ((pn_a[0] in _FEM and pn_a[1] in [f for _m, f in _SUR])
                                     or (pn_a[0] in _MAL and pn_a[1] in [m for m, _f in _SUR])), str(pn_a)))
    seen_names = {" ".join(_pick(f"acc|{i}", set())) for i in range(40)}
    checks.append(("имя профиля: разные аккаунты получают разные имена (≥30 разных из 40)", len(seen_names) >= 30, str(len(seen_names))))
    taken_name = " ".join(_pick("x|1"))
    checks.append(("имя профиля: занятое другим аккаунтом имя не повторяется", " ".join(_pick("x|1", {taken_name})) != taken_name, ""))

    class ProfileClient:
        def __init__(self):
            self.requests = []
            self.fail = None
        async def __call__(self, request):
            if self.fail:
                raise self.fail
            self.requests.append((type(request).__name__, request.first_name, request.last_name))
    class ProfileService:
        def __init__(self):
            self.sent = []
        async def send(self, text, key="", force=False):
            self.sent.append(text)
            return True
    pn_store, pn_service, pn_client = HitStore(":memory:"), ProfileService(), ProfileClient()
    pn_off = SimpleNamespace(name="main", session="m", profile_name=None)
    pn_acc = SimpleNamespace(name="third", session="t", profile_name="auto")
    pn_me = SimpleNamespace(id=4242, first_name="Ji", last_name="")
    done_off = await monitor_module.apply_profile_name(pn_client, pn_store, pn_service, pn_off, pn_me, [pn_off, pn_acc])
    checks.append(("имя профиля: без настройки аккаунт не трогается", not done_off and not pn_client.requests, ""))
    done_on = await monitor_module.apply_profile_name(pn_client, pn_store, pn_service, pn_acc, pn_me, [pn_off, pn_acc])
    checks.append(("имя профиля: auto — один запрос UpdateProfile и одно сообщение в бот",
                   done_on and len(pn_client.requests) == 1 and pn_client.requests[0][0] == "UpdateProfileRequest"
                   and pn_client.requests[0][1] and len(pn_service.sent) == 1 and "Ji →" in pn_service.sent[0],
                   str(pn_client.requests)))
    again = await monitor_module.apply_profile_name(pn_client, pn_store, pn_service, pn_acc,
                                                    SimpleNamespace(id=4242, first_name="Кто-то", last_name=""), [pn_off, pn_acc])
    checks.append(("имя профиля: повторно на тот же аккаунт не ставится (не воюем, если имя сменили)",
                   not again and len(pn_client.requests) == 1, ""))
    new_acc = await monitor_module.apply_profile_name(pn_client, pn_store, pn_service, pn_acc,
                                                      SimpleNamespace(id=777, first_name="Ji", last_name=""), [pn_off, pn_acc])
    checks.append(("имя профиля: аккаунт заменили (новый Telegram-id) — имя ставится заново", new_acc and len(pn_client.requests) == 2, ""))
    pn_acc.profile_name = "Анна Ковалёва"
    explicit = await monitor_module.apply_profile_name(pn_client, pn_store, pn_service, pn_acc,
                                                       SimpleNamespace(id=777, first_name="Ji", last_name=""), [pn_off, pn_acc])
    checks.append(("имя профиля: настройку поменяли на конкретное имя — применяется «Анна Ковалёва»",
                   explicit and pn_client.requests[-1][1:] == ("Анна", "Ковалёва"), str(pn_client.requests[-1])))
    pn_fail_client = ProfileClient()
    pn_fail_client.fail = RuntimeError("flood")
    pn_store2, pn_acc2 = HitStore(":memory:"), SimpleNamespace(name="x", session="x", profile_name="auto")
    failed_try = await monitor_module.apply_profile_name(pn_fail_client, pn_store2, pn_service, pn_acc2, pn_me, [pn_acc2])
    retry_soon = await monitor_module.apply_profile_name(pn_client, pn_store2, pn_service, pn_acc2, pn_me, [pn_acc2])
    checks.append(("имя профиля: сбой не роняет проход, повтор не раньше чем через 6 ч",
                   not failed_try and not retry_soon and len(pn_client.requests) == 3,
                   str(len(pn_client.requests))))
    same_already = await monitor_module.apply_profile_name(
        ProfileClient(), HitStore(":memory:"), pn_service, SimpleNamespace(name="z", session="z", profile_name="Анна Ковалёва"),
        SimpleNamespace(id=9, first_name="Анна", last_name="Ковалёва"), [])
    checks.append(("имя профиля: имя уже такое — запроса нет", not same_already, ""))
    # ---------- запасные аккаунты на Диске
    import hashlib as _hl
    import os as _os
    spare_dir = Path(_tmpx.mkdtemp())
    def _tele_bytes(key):
        path = spare_dir / "mk.session"
        path.unlink(missing_ok=True)
        c = _sq3x.connect(path)
        c.execute("CREATE TABLE sessions (dc_id integer primary key, server_address text, port integer, auth_key blob, takeout_id integer)")
        c.execute("INSERT INTO sessions VALUES (2, '1.2.3.4', 443, ?, NULL)", (key,))
        c.commit()
        c.close()
        return path.read_bytes()
    def _pyro_bytes(key):
        path = spare_dir / "mp.session"
        path.unlink(missing_ok=True)
        c = _sq3x.connect(path)
        c.execute("CREATE TABLE version (number integer primary key)")
        c.execute("INSERT INTO version VALUES (3)")
        c.execute("CREATE TABLE peers (id integer primary key, access_hash integer, type integer, username text, phone_number text, last_update_on integer)")
        c.execute("CREATE TABLE sessions (dc_id integer primary key, test_mode integer, auth_key blob, date integer, user_id integer, is_bot integer)")
        c.execute("INSERT INTO sessions VALUES (2, 0, ?, 1700000000, 555, 0)", (key,))
        c.commit()
        c.close()
        return path.read_bytes()
    ID_A, ID_B, ID_C, ID_D, ID_S, ID_M = ("A" * 20, "B" * 20, "C" * 20, "D" * 20, "S" * 20, "M" * 20)
    drive_files = {ID_A: _tele_bytes(b"a" * 256), ID_B: _pyro_bytes(b"b" * 256), ID_C: _tele_bytes(b"x" * 256),
                   ID_D: _tele_bytes(b"d" * 256)}
    folder_html = "".join(f'<div id="entry-{fid}"><div class="flip-entry-title">{name}</div></div>' for name, fid in (
        ("second_session.session", ID_S), ("monitor_session.session", ID_M), ("notes.txt", "N" * 20),
        ("spareA.session", ID_A), ("spareB_pyrogram.session", ID_B), ("spareC.session", ID_C), ("spareD.session", ID_D)))
    def drive_fetch(url, timeout=25.0):
        if "embeddedfolderview" in url:
            return folder_html.encode()
        for fid, data in drive_files.items():
            if fid in url:
                return data
        raise OSError("404")
    good_keys = {}                            # отпечаток ключа -> Telegram-id (кто «авторизован»)
    class SpareClient:
        def __init__(self, base):
            self.base = base
        async def connect(self):
            self.who = good_keys.get(monitor_module.session_file_info(self.base + ".session")["key_id"])
        async def is_user_authorized(self):
            return self.who is not None
        async def get_me(self):
            return SimpleNamespace(id=self.who, first_name="Запасной", last_name="", username="spare_user")
        async def disconnect(self):
            pass
    class _Svc(SecService):
        pass
    cwd_before = _os.getcwd()
    _os.chdir(spare_dir)
    try:
        dead_file = spare_dir / "second_session.session"
        dead_file.write_bytes(_tele_bytes(b"x" * 256))               # умерший ключ x (спарка C — тот же ключ)
        main_file = spare_dir / "monitor_session.session"
        main_file.write_bytes(_tele_bytes(b"m" * 256))
        accs = [SimpleNamespace(name="main", session="monitor_session", proxy=None),
                SimpleNamespace(name="second", session="second_session", proxy=None)]
        spare_store, spare_svc = HitStore(":memory:"), _Svc()
        spare_store.bot_state_set("account:main:me", json.dumps({"id": 111}))
        for_args = SimpleNamespace(delay=0, proxy=None)
        # A не авторизован, B (Pyrogram) годен, D — тот же Telegram-аккаунт, что main
        probe = spare_dir / "probe.session"
        probe.write_bytes(drive_files[ID_A])
        key_b = monitor_module._drive_session_sync().prepare_session(drive_files[ID_B])[3]
        probe.write_bytes(key_b)
        good_keys[monitor_module.session_file_info(probe)["key_id"]] = 777
        probe.write_bytes(drive_files[ID_D])
        good_keys[monitor_module.session_file_info(probe)["key_id"]] = 111          # = main
        probe.write_bytes(drive_files[ID_C])
        good_keys[monitor_module.session_file_info(probe)["key_id"]] = 999          # ключ умершей: должен отсеяться раньше
        probe.unlink()
        folder = "https://drive.google.com/drive/folders/1AbCdEfGhIjKlMnOpQrStUvWxYz012345"
        adopted = await monitor_module.adopt_spare_session(
            spare_store, spare_svc, accs[1], accs, for_args, 1, "h", fetcher=drive_fetch,
            client_factory=SpareClient, folder=folder)
        now_key = monitor_module.session_file_info(dead_file)["key_id"]
        used_state = json.loads(spare_store.bot_state_get("spare:used"))
        bad_state = json.loads(spare_store.bot_state_get("spare:bad"))
        checks.append(("умер second: подобран первый годный запасной (Pyrogram, сконвертирован) и встал на его место",
                       adopted and now_key != monitor_module.session_file_info(main_file)["key_id"]
                       and len(used_state) == 1 and list(used_state.values())[0]["tg_id"] == 777
                       and any("🔄" in t and "spare_user" in t for _k, t in spare_svc.sent), str(used_state)[:100]))
        checks.append(("негодный запасной (A, не авторизован) отбракован до B с причиной",
                       any("не признаёт" in v["why"] for v in bad_state.values()), str(bad_state)[:100]))
        # занятые аккаунтами файлы и посторонние файлы в кандидаты не попадают
        listing_names = {n for n, _i in monitor_module._drive_session_sync().spare_candidates(
            monitor_module._drive_session_sync().parse_folder_html(folder_html),
            monitor_module._drive_session_sync().claimed_names(
                monitor_module._drive_session_sync().parse_folder_html(folder_html),
                {"main": "monitor_session", "second": "second_session"}, {}))}
        checks.append(("в запасные не попадают файлы аккаунтов и не-.session файлы",
                       listing_names == {"spareA.session", "spareB_pyrogram.session", "spareC.session", "spareD.session"},
                       str(sorted(listing_names))))
        # второй раз: A, C, D в браке, B использован — годных нет, понятная записка
        dead_file.write_bytes(_tele_bytes(b"x" * 256))
        again = await monitor_module.adopt_spare_session(
            spare_store, spare_svc, accs[1], accs, for_args, 1, "h", fetcher=drive_fetch,
            client_factory=SpareClient, folder=folder)
        bad_state = json.loads(spare_store.bot_state_get("spare:bad"))
        whys = " | ".join(v["why"] for v in bad_state.values())
        checks.append(("отбракованы: тот же ключ, что у умершей, и тот же Telegram-аккаунт, что main",
                       "тот же ключ" in whys and "тот же Telegram-аккаунт" in whys, whys[:160]))
        checks.append(("повторно использованный и брак не берутся; в записке — что годных нет",
                       not again and "годных нет" in monitor_module.SPARE_NOTES.get("second", ""),
                       monitor_module.SPARE_NOTES.get("second", "")))
        none_ok = await monitor_module.adopt_spare_session(spare_store, spare_svc, accs[1], accs, for_args, 1, "h",
                                                           fetcher=drive_fetch, client_factory=SpareClient, folder="")
        checks.append(("папка Диска не задана: запасные искать негде, без падения",
                       not none_ok and "SESSION_DRIVE_URL" in monitor_module.SPARE_NOTES.get("second", ""), ""))
        # сетевой сбой при проверке не клеймит файл негодным; неизвестная ошибка — отбраковка с повтором через 6 ч
        class NetFailClient(SpareClient):
            async def connect(self):
                raise TimeoutError("net")
        class OddFailClient(SpareClient):
            async def connect(self):
                raise ValueError("странный ответ")
        retry_store = HitStore(":memory:")
        retry_store.bot_state_set("account:main:me", json.dumps({"id": 111}))
        dead_file.write_bytes(_tele_bytes(b"x" * 256))
        await monitor_module.adopt_spare_session(retry_store, spare_svc, accs[1], accs, for_args, 1, "h",
                                                 fetcher=drive_fetch, client_factory=NetFailClient, folder=folder)
        net_bad = json.loads(retry_store.bot_state_get("spare:bad") or "{}")
        checks.append(("запасные: сетевой сбой при проверке — файл не отбракован навсегда",
                       not any(v["name"] in ("spareA.session", "spareB_pyrogram.session") for v in net_bad.values()), str(net_bad)[:100]))
        await monitor_module.adopt_spare_session(retry_store, spare_svc, accs[1], accs, for_args, 1, "h",
                                                 fetcher=drive_fetch, client_factory=OddFailClient, folder=folder)
        odd_bad = json.loads(retry_store.bot_state_get("spare:bad") or "{}")
        odd_retry = [k for k, v in odd_bad.items() if v.get("retry")]
        checks.append(("запасные: неизвестная ошибка — отбраковка помечена «повторить позже»", len(odd_retry) >= 1, str(odd_bad)[:100]))
        for k in odd_retry:
            odd_bad[k]["at"] = (datetime.now(timezone.utc) - timedelta(hours=7)).isoformat(timespec="seconds")
        retry_store.bot_state_set("spare:bad", json.dumps(odd_bad))
        dead_file.write_bytes(_tele_bytes(b"x" * 256))
        retried = await monitor_module.adopt_spare_session(retry_store, spare_svc, accs[1], accs, for_args, 1, "h",
                                                           fetcher=drive_fetch, client_factory=SpareClient, folder=folder)
        checks.append(("запасные: через 6+ часов отбракованный «по ошибке» файл пробуется снова и подходит", retried, ""))
        await monitor_module.scan_spares(spare_store, accs, fetcher=drive_fetch, folder=folder, every_minutes=0)
        from bot_panel import AccountView as _AV, BotPanel as _BP
        spares_text = _BP(spare_store, transport=object(), accounts=[_AV(name="main", max_per_day=1)]).dispatch("/spares").text
        checks.append(("/spares: видно использованный запасной и отбракованные с причинами",
                       "spareB_pyrogram.session" in spares_text and "Не подошли" in spares_text and "Работают сейчас" in spares_text, spares_text[:100]))
        # --- несколько запасных и два умерших аккаунта: один запасной не достаётся двум аккаунтам ---
        ss_mod = monitor_module._drive_session_sync()
        two_ids = {k: k * 20 for k in "EFGHTS"}
        def _two_run(spares, dead_names=("second", "third")):
            """spares: {имя файла: (байты, Telegram-id или None)}. Возвращает (store, accs, результаты, svc)."""
            files = {}
            rows = [("monitor_session.session", "M" * 20), ("second_session.session", two_ids["S"]),
                    ("third_session.session", two_ids["T"])]
            for i, (fname, (data, _tid)) in enumerate(spares.items()):
                fid = chr(ord("a") + i) * 20
                files[fid] = data
                rows.append((fname, fid))
            html = "".join(f'<div id="entry-{fid}"><div class="flip-entry-title">{n}</div></div>' for n, fid in rows)
            def fetch2(url, timeout=25.0):
                if "embeddedfolderview" in url:
                    return html.encode()
                for fid, data in files.items():
                    if fid in url:
                        return data
                raise OSError("404")
            for data, tid in spares.values():
                probe.write_bytes(ss_mod.prepare_session(data)[3])
                good_keys[monitor_module.session_file_info(probe)["key_id"]] = tid
            probe.unlink()
            for n, k in (("monitor_session", b"m"), ("second_session", b"s"), ("third_session", b"t")):
                (spare_dir / f"{n}.session").write_bytes(_tele_bytes(k * 256))
            accs3 = [SimpleNamespace(name="main", session="monitor_session", proxy=None),
                     SimpleNamespace(name="second", session="second_session", proxy=None),
                     SimpleNamespace(name="third", session="third_session", proxy=None)]
            st, sv = HitStore(":memory:"), _Svc()
            st.bot_state_set("account:main:me", json.dumps({"id": 111}))
            return st, accs3, fetch2, sv
        async def _take_turns(st, accs3, fetch2, sv):
            res = {}
            for acc in accs3[1:]:                      # как в проходе: по очереди, пока вошёл — me записан
                res[acc.name] = await monitor_module.adopt_spare_session(
                    st, sv, acc, accs3, for_args, 1, "h", fetcher=fetch2, client_factory=SpareClient, folder=folder)
                if res[acc.name]:
                    probe2 = monitor_module.session_file_info(spare_dir / f"{acc.session}.session")["key_id"]
                    st.bot_state_set(f"account:{acc.name}:me", json.dumps({"id": good_keys[probe2]}))
            return res
        probe = spare_dir / "probe.session"
        # 1) три запасных: два годных (разные Telegram-аккаунты) и один не авторизован
        st3, accs3, fetch3, sv3 = _two_run({"spE.session": (_tele_bytes(b"e" * 256), 501),
                                            "spF.session": (_tele_bytes(b"f" * 256), 502),
                                            "spG.session": (_tele_bytes(b"g" * 256), None)})
        m_key = monitor_module.session_file_info(spare_dir / "monitor_session.session")["key_id"]
        r3 = await _take_turns(st3, accs3, fetch3, sv3)
        used3 = json.loads(st3.bot_state_get("spare:used"))
        k_sec = monitor_module.session_file_info(spare_dir / "second_session.session")["key_id"]
        k_thr = monitor_module.session_file_info(spare_dir / "third_session.session")["key_id"]
        checks.append(("два умерших аккаунта, три запасных: каждый получил свой запасной, разные ключи и Telegram-аккаунты",
                       r3 == {"second": True, "third": True} and k_sec != k_thr
                       and sorted(v["account"] for v in used3.values()) == ["second", "third"]
                       and len({v["tg_id"] for v in used3.values()}) == 2, str(used3)[:140]))
        checks.append(("живой аккаунт (main) запасной не трогает: его файл прежний",
                       monitor_module.session_file_info(spare_dir / "monitor_session.session")["key_id"] == m_key
                       and k_sec != m_key and k_thr != m_key, ""))
        # 2) годный запасной один: достаётся первому, второй аккаунт остаётся без него (файл не меняется)
        st1, accs1, fetch1, sv1 = _two_run({"spE.session": (_tele_bytes(b"e" * 256), 501)})
        thr_before = monitor_module.session_file_info(spare_dir / "third_session.session")["key_id"]
        r1 = await _take_turns(st1, accs1, fetch1, sv1)
        used1 = json.loads(st1.bot_state_get("spare:used"))
        checks.append(("один годный запасной на два умерших аккаунта: достался только second, у third файл прежний",
                       r1 == {"second": True, "third": False} and len(used1) == 1
                       and list(used1.values())[0]["account"] == "second"
                       and monitor_module.session_file_info(spare_dir / "third_session.session")["key_id"] == thr_before
                       and "годных нет" in monitor_module.SPARE_NOTES.get("third", ""),
                       monitor_module.SPARE_NOTES.get("third", "")))
        # 3) два файла одного Telegram-аккаунта (разные ключи): второй аккаунт его не берёт
        stT, accsT, fetchT, svT = _two_run({"spE.session": (_tele_bytes(b"e" * 256), 501),
                                            "spH.session": (_tele_bytes(b"h" * 256), 501)})
        rT = await _take_turns(stT, accsT, fetchT, svT)
        badT = json.loads(stT.bot_state_get("spare:bad") or "{}")
        checks.append(("два файла одного Telegram-аккаунта: второй умерший его не берёт («тот же Telegram-аккаунт»)",
                       rT == {"second": True, "third": False}
                       and any("тот же Telegram-аккаунт" in v["why"] for v in badT.values()), str(badT)[:120]))
        # 4) второй проход после замены: использованные файлы не берутся снова
        again3 = await _take_turns(st3, accs3, fetch3, sv3)
        checks.append(("запасной, уже поставленный на аккаунт, повторно никому не достаётся",
                       not any(again3.values()) and len(json.loads(st3.bot_state_get("spare:used"))) == 2, str(again3)))
        # --- отработавшие запасные: аккаунт снова вышел -> файл помечен, в бот одно сообщение, /spares показывает ---
        sv3.sent.clear()
        sec_path = str(spare_dir / "second_session.session")
        worn = await monitor_module.mark_spare_dead(st3, sv3, "second", "AuthKeyUnregisteredError", sec_path)
        worn_again = await monitor_module.mark_spare_dead(st3, sv3, "second", "AuthKeyUnregisteredError", sec_path)
        used_w = json.loads(st3.bot_state_get("spare:used"))
        dead_names = sorted(v["name"] for v in used_w.values() if v.get("died_at"))
        alive_names = sorted(v["name"] for v in used_w.values() if not v.get("died_at"))
        msgs = [t for _k, t in sv3.sent if "🪦" in t]
        checks.append(("запасной отработал: аккаунт вышел снова -> файл помечен, ровно одно сообщение с просьбой заменить",
                       worn == ["spE.session"] and worn_again == [] and dead_names == ["spE.session"]
                       and alive_names == ["spF.session"] and len(msgs) == 1 and "spE.session" in msgs[0]
                       and "Удали" in msgs[0], str(msgs)[:140]))
        from bot_panel import AccountView as _AV2, BotPanel as _BP2
        sp_text = _BP2(st3, transport=object(), accounts=[_AV2(name="main", max_per_day=1)]).dispatch("/spares").text
        checks.append(("/spares: «Отработали» с файлом и аккаунтом, «Работают сейчас» отдельно, итог «надо заменить»",
                       "Отработали" in sp_text and "Работают сейчас" in sp_text and "Надо убрать с Диска" in sp_text
                       and sp_text.index("spE.session") < sp_text.index("Работают сейчас") < sp_text.rindex("spF.session"),
                       sp_text[:200]))
        # файл сессии уже заменён пользователем (другой ключ) — запасной не винят; нет файла — тоже не «отработал»
        (spare_dir / "second_session.session").write_bytes(_tele_bytes(b"z" * 256))
        sv1.sent.clear()
        not_blamed = await monitor_module.mark_spare_dead(st1, sv1, "second", "AuthKeyUnregisteredError",
                                                          str(spare_dir / "second_session.session"))
        no_file = await monitor_module.mark_spare_dead(st1, sv1, "second", "SessionFileMissing")
        checks.append(("запасной не виним, если файл аккаунта уже заменён, и если файла просто нет",
                       not_blamed == [] and no_file == [] and not sv1.sent
                       and not any(v.get("died_at") for v in json.loads(st1.bot_state_get("spare:used")).values()), ""))
        # --- три запасных подряд на одном аккаунте (как у third): работает только последний, прежние заменены ---
        from core_telegram import classify_spares as _classify
        t0 = datetime.now(timezone.utc) - timedelta(hours=33)
        def _stamp(h):
            return (t0 + timedelta(hours=h)).isoformat(timespec="seconds")
        chain = {"d1": {"name": "NZ.session", "account": "third", "at": _stamp(0), "tg_id": 1, "tg_name": "A"},
                 "d2": {"name": "NZ2.session", "account": "third", "at": _stamp(21), "tg_id": 2, "tg_name": "B"},
                 "d3": {"name": "NZ10.session", "account": "third", "at": _stamp(22), "tg_id": 3, "tg_name": "C"}}
        login_dead = {"third": {"ok": False, "kind": "AuthKeyUnregisteredError", "since": _stamp(32)}}
        dead_c, alive_c = _classify(chain, login_dead)
        _d_ok, alive_ok = _classify(chain, {"third": {"ok": True, "since": _stamp(22)}})
        checks.append(("классификация: аккаунт не входит -> все три запасных отработали, «работают сейчас» пусто; "
                       "аккаунт входит -> работает только последний",
                       len(dead_c) == 3 and not alive_c and [v["name"] for v in alive_ok] == ["NZ10.session"],
                       str([(v["name"], v.get("died_kind")) for v in dead_c])))
        st_chain, sv_chain = HitStore(":memory:"), _Svc()
        st_chain.bot_state_set("spare:used", json.dumps(chain))
        st_chain.bot_state_set("account:third:login", json.dumps(login_dead["third"]))
        sp_chain = _BP2(st_chain, transport=object(), accounts=[_AV2(name="main", max_per_day=1)]).dispatch("/spares").text
        checks.append(("/spares при умершем аккаунте не пишет «работают сейчас» про его запасных (нет противоречия)",
                       "Работают сейчас" not in sp_chain and "Отработали" in sp_chain
                       and sp_chain.count("NZ") == 3 and "заменён следующим запасным" in sp_chain, sp_chain[:220]))
        worn3 = await monitor_module.mark_spare_dead(st_chain, sv_chain, "third", "AuthKeyUnregisteredError")
        used_c = json.loads(st_chain.bot_state_get("spare:used"))
        msgs_c = [t for _k, t in sv_chain.sent if "🪦" in t]
        checks.append(("три запасных на одном аккаунте: помечены все, одно сообщение; срок прежнего — до замены, а не до сегодняшнего дня",
                       sorted(worn3) == ["NZ.session", "NZ10.session", "NZ2.session"] and len(msgs_c) == 1
                       and used_c["d1"]["died_at"] == chain["d2"]["at"] and "21 ч" in msgs_c[0] and "«NZ10.session» отработал" in msgs_c[0]
                       and "проработал 10 ч" in msgs_c[0], msgs_c[0][:260] if msgs_c else "нет сообщений"))
        # --- файл аккаунта заменён вручную: запасной с него снят, хотя вход успешен (другой Telegram-id) ---
        manual = {"m1": {"name": "NZ.session", "account": "second", "at": _stamp(0), "tg_id": 7793875460, "tg_name": "Olivia"}}
        d_m, a_m = _classify(manual, {"second": {"ok": True, "since": _stamp(1)}}, {"second": {"id": 7182427256}})
        d_m2, a_m2 = _classify(manual, {"second": {"ok": True, "since": _stamp(1)}}, {"second": {"id": 7793875460}})
        checks.append(("в аккаунте другой Telegram-id, чем у запасного -> запасной снят («заменён вручную»); тот же id -> работает",
                       len(d_m) == 1 and not a_m and "заменён вручную" in d_m[0]["died_kind"] and len(a_m2) == 1 and not d_m2,
                       str(d_m)[:120]))
        # метка, поставленная проходом с опозданием (died_at = «когда заметили»), исправляется по настоящему времени
        late = {k: dict(v) for k, v in chain.items()}
        for v in late.values():
            v["died_at"] = _stamp(33)
        d_l, _a_l = _classify(late, login_dead)
        by_name = {v["name"]: v for v in d_l}
        checks.append(("опоздавшая метка исправляется: прежний запасной — до замены, последний — с момента, когда аккаунт перестал входить",
                       by_name["NZ.session"]["died_at"] == chain["d2"]["at"] and by_name["NZ2.session"]["died_at"] == chain["d3"]["at"]
                       and by_name["NZ10.session"]["died_at"] == login_dead["third"]["since"], str({k: v["died_at"] for k, v in by_name.items()})[:200]))
        from bot_panel import local_when as _lw
        old_ts = (datetime.now(timezone.utc) - timedelta(days=2)).isoformat(timespec="seconds")
        new_ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
        checks.append(("время последней ошибки: сегодняшняя — «ЧЧ:ММ», старше — с датой (чтобы вчерашнюю не принять за будущее время)",
                       len(_lw(new_ts)) == 5 and len(_lw(old_ts)) == 11, f"{_lw(new_ts)} | {_lw(old_ts)}"))
        # --- /spares не пишет про файлы, которых уже нет на Диске (удалены или заменены новым под тем же именем) ---
        keep_data, new_data = _tele_bytes(b"k" * 256), _tele_bytes(b"n" * 256)
        gl = {"monitor_session.session": "M" * 20, "second_session.session": "S" * 20, "keep.session": "k" * 20,
              "same.session": "n" * 20, "free.session": "f" * 20, "1115550_pyrogram.session": "p" * 20}
        gfiles = {"k" * 20: keep_data, "n" * 20: new_data, "f" * 20: _tele_bytes(b"f" * 256),
                  "p" * 20: _pyro_bytes(b"p" * 256)}
        pin_downloads = []
        ghtml = "".join(f'<div id="entry-{fid}"><div class="flip-entry-title">{n}</div></div>' for n, fid in gl.items())
        def gfetch(url, timeout=25.0):
            if "embeddedfolderview" in url:
                return ghtml.encode()
            if "p" * 20 in url:
                pin_downloads.append(url)
            for fid, data in gfiles.items():
                if fid in url:
                    return data
            raise OSError("404")
        st_g = HitStore(":memory:")
        keep_digest = ss_mod.session_digest(keep_data)
        st_g.bot_state_set("spare:bad", json.dumps({
            keep_digest: {"name": "keep.session", "why": "не вошёл", "at": _stamp(0)},
            "olddigest": {"name": "same.session", "why": "не вошёл", "at": _stamp(0)},
            "gonedigest": {"name": "deleted.session", "why": "не вошёл", "at": _stamp(0)},
            "pindigest": {"name": "1115550_pyrogram.session", "why": "это тот же Telegram-аккаунт", "at": _stamp(0)}}))
        st_g.bot_state_set("spare:used", json.dumps({
            "u1": {"name": "gone2.session", "account": "second", "at": _stamp(0), "died_at": _stamp(2), "tg_id": 5, "tg_name": "Z"},
            "u2": {"name": "alive_removed.session", "account": "third", "at": _stamp(3), "tg_id": 6, "tg_name": "W"}}))
        st_g.bot_state_set("account:third:me", json.dumps({"id": 6}))
        st_g.bot_state_set("account:third:login", json.dumps({"ok": True, "since": _stamp(3)}))
        st_g.bot_state_set("account:main:me", json.dumps({"id": 1115550}))      # main = 1115550: файл «1115550_pyrogram.session» его
        await monitor_module.scan_spares(st_g, accs, fetcher=gfetch, folder=folder, every_minutes=0)
        g_scan = json.loads(st_g.bot_state_get("spare:scan"))
        g_bad = json.loads(st_g.bot_state_get("spare:bad"))
        g_text = _BP2(st_g, transport=object(), accounts=[_AV2(name="main", max_per_day=1)]).dispatch("/spares").text
        g_bad_part = g_text.split("Не подошли")[1].split("Как добавить")[0] if "Не подошли" in g_text else ""
        checks.append(("/spares: файл на Диске остался — запись есть (id запомнен); заменён новым под тем же именем — запись скрыта",
                       g_bad[keep_digest].get("fid") == "k" * 20 and g_bad["olddigest"].get("gone") is True
                       and "keep.session" in g_bad_part and "same.session" not in g_bad_part, g_text[:300]))
        checks.append(("/spares: удалённых с Диска файлов нет ни в «Отработали», ни в «Не подошли»; сказано, сколько скрыто; "
                       "работающий запасной не скрывается; новый файл с прежним именем виден как свободный",
                       "deleted.session" not in g_text and "gone2.session" not in g_text and "скрыто 3" in g_text
                       and "alive_removed.session" in g_text and "same.session" in g_text.split("\n")[1], g_text[:300]))
        pin_dead = SimpleNamespace(name="second", session="second_session", proxy=None)
        adopt_pin = await monitor_module.adopt_spare_session(
            st_g, spare_svc, pin_dead, accs, for_args, 1, "h", fetcher=gfetch, client_factory=SpareClient, folder=folder)
        g_text2 = _BP2(st_g, transport=object(), accounts=[_AV2(name="main", max_per_day=1)]).dispatch("/spares").text
        pin_part = g_text2.split("🔒")[1].split("(скрыто")[0] if "🔒" in g_text2 else ""
        bad_part2 = g_text2.split("Не подошли")[1].split("🔒")[0] if "Не подошли" in g_text2 else ""
        checks.append(("файл, названный по Telegram-id рабочего аккаунта (1115550_pyrogram.session = main): закреплён, "
                       "не запасной — не скачивается и не пробуется, не в «Не подошли», не в свободных; в /spares отдельная строка «не трогать»",
                       g_scan.get("pinned") == {"1115550_pyrogram.session": "main"} and "1115550_pyrogram.session" not in g_scan["free"]
                       and not pin_downloads and "1115550_pyrogram.session" in pin_part and "→ «main»" in pin_part
                       and "1115550_pyrogram.session" not in bad_part2 and "скрыто 3" in g_text2, g_text2[:300]))
        # --- новый аккаунт без файла сессии (как fourth): ему достаётся свободный запасной ---
        stN, accsN, fetchN, svN = _two_run({"spE.session": (_tele_bytes(b"e" * 256), 501)})
        (spare_dir / "third_session.session").unlink()
        got_new = await monitor_module.adopt_spare_session(
            stN, svN, accsN[2], accsN, for_args, 1, "h", fetcher=fetchN, client_factory=SpareClient, folder=folder)
        msgN = [t for _k, t in svN.sent if "spare_used" in _k or "запас" in t]
        checks.append(("аккаунт без файла сессии (новый): берёт свободный запасной; в боте — «не было файла сессии», а не «вышел»",
                       got_new and (spare_dir / "third_session.session").exists()
                       and any("не было файла сессии" in t for t in msgN) and not any("вышел —" in t for t in msgN), str(msgN)[:160]))
        # --- запасной, снятый с аккаунта вручную, возвращается в свободные; «Сняты с аккаунта» — отдельно от «Отработали» ---
        accs_r = [SimpleNamespace(name="second", session="second_session", proxy=None),
                  SimpleNamespace(name="third", session="third_session", proxy=None),
                  SimpleNamespace(name="main", session="monitor_session", proxy=None)]
        st_r = HitStore(":memory:")
        st_r.bot_state_set("spare:used", json.dumps({
            "r1": {"name": "NZ.session", "account": "second", "at": _stamp(1), "tg_id": 7793875460, "tg_name": "Olivia"},
            "r2": {"name": "NZ30.session", "account": "third", "at": (datetime.now(timezone.utc) - timedelta(minutes=3)).isoformat(timespec="seconds"),
                   "tg_id": 8778820788, "tg_name": "X"},
            "r3": {"name": "alive.session", "account": "main", "at": _stamp(1), "tg_id": 42, "tg_name": "Y"}}))
        st_r.bot_state_set("account:second:me", json.dumps({"id": 7182427256}))      # другой файл
        st_r.bot_state_set("account:third:me", json.dumps({"id": 8881822380}))       # другой, но запасной поставлен 3 мин назад
        st_r.bot_state_set("account:main:me", json.dumps({"id": 42}))                # тот же
        panel_before = _BP2(st_r, transport=object(), accounts=[_AV2(name="main", max_per_day=1)]).dispatch("/spares").text
        freed_r = monitor_module.release_replaced_spares(st_r, accs_r)
        used_r = json.loads(st_r.bot_state_get("spare:used"))
        checks.append(("запасной снят вручную (другой Telegram-id в аккаунте) — снова свободен; свежий и работающий не трогаются",
                       freed_r == ["NZ.session"] and sorted(used_r) == ["r2", "r3"], str(freed_r)))
        sec_taken = panel_before.split("Сняты с аккаунта")[1] if "Сняты с аккаунта" in panel_before else ""
        checks.append(("/spares: снятые вручную — отдельный раздел, не «Отработали», и в «надо заменить» не считаются",
                       "NZ.session" in sec_taken and "Отработали" not in panel_before.split("Сняты с аккаунта")[0]
                       and "Надо убрать" not in panel_before, panel_before[:260]))
    finally:
        _os.chdir(cwd_before)
    # что бот знает про аккаунты: вход, Telegram-id, чаты, сессия с Диска
    snap = HitStore(":memory:")
    first = monitor_module.record_login(snap, "second", False, "AuthKeyDuplicatedError", "ключ использован с другого IP")
    st1 = json.loads(snap.bot_state_get("account:second:login"))
    stamp1 = st1["since"]
    monitor_module.record_login(snap, "second", False, "AuthKeyDuplicatedError", "ещё раз")
    st2 = json.loads(snap.bot_state_get("account:second:login"))
    recovered = monitor_module.record_login(snap, "second", True)
    checks.append(("вход: ошибка запоминается, «с какого времени» не сдвигается, возврат даёт сигнал «восстановился»",
                   first is False and st1["ok"] is False and st1["kind"] == "AuthKeyDuplicatedError"
                   and st2["since"] == stamp1 and recovered is True
                   and monitor_module.record_login(snap, "second", True) is False, ""))
    monitor_module.record_account_me(snap, "main", SimpleNamespace(id=8125160821, first_name="Иван", last_name="",
                                                                   username="ivan", phone=None))
    me_state = json.loads(snap.bot_state_get("account:main:me"))
    checks.append(("Telegram-id аккаунта записывается", me_state["id"] == 8125160821 and me_state["username"] == "ivan",
                   str(me_state)))
    srcs = [Source(target="@one", title="Один"), Source(target="https://t.me/+AbCd", title="Закрытый")]
    monitor_module.record_account_chats(snap, "main", srcs, {"@one": FakeEntity(-1001234567890, "Чат Один", "one")},
                                        {"@one": ("ok", ""), "https://t.me/+AbCd": ("pending", "ждёт админа")})
    chats = json.loads(snap.bot_state_get("account:main:chats"))["items"]
    checks.append(("чаты аккаунта: название, Telegram-id чата и статус по каждому",
                   chats[0]["id"] == -1001234567890 and chats[0]["status"] == "ok" and chats[0]["title"] == "Чат Один"
                   and chats[1]["status"] == "pending", str(chats)))
    monitor_module.record_account_chats(snap, "main", srcs, no_login=True)
    chats2 = json.loads(snap.bot_state_get("account:main:chats"))["items"]
    checks.append(("аккаунт не вошёл: чаты остаются в списке со статусом, id прошлого прохода не теряется",
                   chats2[0]["status"] == "no_login" and chats2[0]["id"] == -1001234567890, str(chats2[0])))
    sync_file = workdir / "session_sync.json"
    sync_file.write_text(json.dumps({"ts": "2026-10-05T10:00:00+00:00", "sessions": {
        "second_session": {"status": "imported", "sha": "abcd1234", "at": "2026-10-05T10:00:00+00:00"},
        "monitor_session": {"status": "skipped"}}}), encoding="utf-8")
    got = monitor_module.import_session_sync(snap, [SimpleNamespace(name="main", session="monitor_session"),
                                                    SimpleNamespace(name="second", session="second_session")],
                                             str(sync_file))
    checks.append(("отчёт подгрузки сессий переносится в базу только для аккаунтов со ссылкой",
                   list(got) == ["second"] and json.loads(snap.bot_state_get("account:second:session"))["sha"] == "abcd1234"
                   and snap.bot_state_get("account:main:session") is None, str(got)))
    checks.append(("при входе пишутся вход, Telegram-id и восстановление; чаты — в обоих режимах",
                   "record_login(store, acc.name, False" in mon_src and "record_account_me(store, acc.name, me)" in mon_src
                   and "record_account_chats(store, acc.name, monitor.sources" in mon_src
                   and "record_account_chats(self.store, self.account" in mon_src
                   and "session_restored:" in mon_src and "session_imported:" in mon_src, ""))
    # окна лимита и чистка очереди
    from forwarder import Forwarder as FwdClass
    win_store = HitStore(":memory:")
    win_acc = SimpleNamespace(name="main", forward={"max_per_day": 3, "reset_hours": [0], "utc_offset": 3})
    for i in range(3):
        win_store.mark_forwarded("c", i, ok=True, mode="forward", account="main")
    checks.append(("авто-окно: лимит выбран, но очереди нет — обнулять нечего",
                   monitor_module.apply_limit_windows(win_store, [win_acc]) == [], ""))
    win_store.queue_forward("c", 50, account="main")
    checks.append(("авто-окно: лимит выбран и очередь ждёт — лимит обнуляется, окно снова 0",
                   monitor_module.apply_limit_windows(win_store, [win_acc]) == ["main"]
                   and win_store.forwarded_window("main") == 0 and win_store.forwarded_today("main") == 3, ""))
    checks.append(("авто-окно срабатывает один раз после наступления часа",
                   monitor_module.apply_limit_windows(win_store, [win_acc]) == [], ""))
    half_store = HitStore(":memory:")
    half_store.mark_forwarded("c", 1, ok=True, mode="forward", account="main")
    half_store.queue_forward("c", 2, account="main")
    checks.append(("авто-окно: лимит не выбран (1 из 3) — не обнуляем, лишних отправок не даём",
                   monitor_module.apply_limit_windows(half_store, [win_acc]) == [], ""))
    late = SimpleNamespace(name="main", forward={"max_per_day": 3, "reset_hours": [23], "utc_offset": 3})
    early_now = datetime.now(timezone.utc).replace(hour=19, minute=0)    # 22:00 по +3: час 23 ещё не наступил
    win_store.queue_forward("c", 60, account="main")
    for i in range(3):
        win_store.mark_forwarded("c", 70 + i, ok=True, mode="forward", account="main")
    checks.append(("авто-окно не срабатывает раньше заданного часа",
                   monitor_module.apply_limit_windows(win_store, [late], now=early_now) == [], ""))
    fw_store = HitStore(":memory:")
    fw_store.queue_forward("c", 1, account="main")
    fw_store.queue_forward("c", 2, account="main")
    fw_store.conn.execute("UPDATE forwarded SET at=? WHERE msg_id=1",
                          ((datetime.now(timezone.utc) - timedelta(hours=30)).isoformat(timespec="seconds"),))
    fw_store.conn.commit()
    fw = FwdClass(None, "@bot", fw_store, None, max_per_day=0, account="main", queue_ttl_hours=24)
    async def never_fetch(*a):
        return None
    fw.sent_today = 0
    fw_res = await fw.flush_deferred(never_fetch)
    checks.append(("добор очереди сначала убирает устаревшее (старше суток)",
                   fw_res["expired"] == 1 and fw_res["gone"] == 1, str(fw_res)))
    checks.append(("в конфиге: queue_ttl_hours, reset_hours и utc_offset (+3, 16:00) заданы",
                   "queue_ttl_hours: 24" in Path("sources.yaml").read_text(encoding="utf-8")
                   and "reset_hours: [16]" in Path("sources.yaml").read_text(encoding="utf-8"), ""))
    checks.append(("авто-окна и чистка очереди вызываются в проходе до входа в аккаунты",
                   0 < mon_src.find("apply_limit_windows(store, accounts)") < login_loop
                   and "store.expire_queue(ttl, acc.name)" in mon_src, ""))
    skip_block = mon_src[login_loop:login_loop + 4500]
    checks.append(("в проходе (--once) сломанный аккаунт пропускается, остальные работают",
                   "except SystemExit" in skip_block and "failed_accounts.append(acc.name)" in skip_block
                   and "session_broken:" in mon_src, ""))

    async def boom_commands(*a, **k):
        raise RuntimeError("bot api недоступен")
    real_apc = monitor_module.answer_pending_commands
    monitor_module.answer_pending_commands = boom_commands
    hc_store = HitStore(":memory:")
    hc_args = SimpleNamespace(once=True, tg_commands="on", stats_file="stats.txt")
    try:
        hc_answered = await monitor_module.handle_tg_commands(hc_args, hc_store, [], label="в начале прохода")
    finally:
        monitor_module.answer_pending_commands = real_apc
    checks.append(("сбой бота при разборе команд не роняет проход, а пишется в ошибки",
                   hc_answered == 0, str(hc_answered)))

    # ---------------------------------------------------------- фильтры и статистика: прозрачность
    section("Фильтры: подстановка «?», причины отсева; статистика: судьба находок")
    from matcher import direction_allowed
    from forwarder import FETCH_FAILED

    checks.append(("?->PL берёт всё, что едет в Польшу (BY->PL, RU->PL, ?->PL)",
                   all(direction_allowed(d, ("?->PL",)) for d in ("BY->PL", "RU->PL", "?->PL")), ""))
    checks.append(("?->PL не берёт другие страны и сообщения без направления",
                   not any(direction_allowed(d, ("?->PL",)) for d in ("BY->LT", "PL->BY", "BY->?", "?")), ""))
    checks.append(("BY->? берёт всё, что выезжает из Беларуси, точное BY->PL — только его",
                   direction_allowed("BY->PL", ("BY->?",)) and direction_allowed("BY->?", ("BY->?",))
                   and not direction_allowed("BY->LT", ("BY->PL",)) and direction_allowed("BY->PL", ("BY->PL",)), ""))
    checks.append(("пустой фильтр направлений пропускает всё", direction_allowed("?", ()), ""))
    checks.append(("несколько направлений через запятую работают как «или»",
                   direction_allowed("PL->BY", ("BY->PL", "PL->BY")), ""))

    why_store = HitStore(":memory:")
    why_monitor = Monitor(client, why_store, [source], silent, Paced(0), only_categories=("parcel",),
                          only_intents=("request",), only_directions=("?->PL",),
                          dedup_scope="chat", dedup_window=0)
    why_monitor.entities = {source.target: entity}
    why_monitor.meta = {source.target: source}
    ride_only = await why_monitor.process_message(fake_message(5001, "Еду Минск-Варшава, есть места, возьму попутчиков"), source)
    offer_msg = await why_monitor.process_message(fake_message(5002, "Везу посылки из Минска в Варшаву 20.09, возьму передачу"), source)
    wrong_way = await why_monitor.process_message(fake_message(5003, "Нужно передать посылку в Вильнюс, кто едет 25.09?"), source)
    kept = await why_monitor.process_message(fake_message(5004, "Нужно передать посылку из Минска в Варшаву 25.09, кто едет?"), source)
    why_monitor.flush_stats()
    row = why_store.conn.execute("SELECT SUM(filtered), SUM(filtered_category), SUM(filtered_intent), "
                                 "SUM(filtered_direction) FROM stats").fetchone()
    checks.append(("фильтр пишет, ЧТО именно срезало: категория / намерение / направление",
                   ride_only is None and offer_msg is None and wrong_way is None and kept is not None
                   and tuple(row) == (3, 1, 1, 1), str(tuple(row))))
    why_report = why_store.stats_report()
    checks.append(("в отчёте есть блок «ЧТО РЕЖЕТ ФИЛЬТР» с разбивкой",
                   "ЧТО РЕЖЕТ ФИЛЬТР" in why_report and "категория" in why_report and "направление" in why_report,
                   ""))

    # лимит больше не смешивается с «нельзя переслать»
    lim_store = HitStore(":memory:")
    lim_client = FwdClient(entity, [])
    lim_fwd = Forwarder(lim_client, "@parcel_transfer_bot", lim_store, Paced(0), max_per_day=1)
    await lim_fwd.prepare()
    lim_monitor = Monitor(lim_client, lim_store, [source], silent, Paced(0), forwarder=lim_fwd,
                          dedup_scope="chat", dedup_window=0)
    lim_monitor.entities = {source.target: entity}
    lim_monitor.meta = {source.target: source}
    await lim_monitor.process_message(fake_message(5101, "Возьму посылку Минск-Варшава 20.09, есть места"), source)
    await lim_monitor.process_message(fake_message(5102, "Нужно передать документы в Варшаву 21.09, кто едет?"), source)
    lim_monitor.flush_stats()
    lim_row = lim_store.conn.execute("SELECT SUM(forwarded), SUM(forward_skipped), SUM(deferred) FROM stats").fetchone()
    checks.append(("лимит: 1 переслано, 1 отложено; «пропущено» (запрет пересылки) остаётся 0",
                   tuple(lim_row) == (1, 0, 1), str(tuple(lim_row))))

    # добор: сбой чтения не списывает находку, удалённое — списывает и видно в отчёте
    dq_store = HitStore(":memory:")
    dq_client = FwdClient(entity, [])
    dq_fwd = Forwarder(dq_client, "@parcel_transfer_bot", dq_store, Paced(0), max_per_day=50)
    await dq_fwd.prepare()

    def dq_hit(mid):
        hit = {"chat_key": "granica_by_lt_pl", "chat_title": "Граница BY-LT-PL", "username": "granica_BY_LT_PL",
               "date": NOW.isoformat(), "sender_id": 1, "sender_name": "x", "chat_id": -1001999, "msg_id": mid,
               "text": "Еду Брест-Варшава, возьму передачу", "link": f"https://t.me/granica_BY_LT_PL/{mid}",
               "score": 9, "category": "parcel", "intent": "offer", "direction": "BY->PL",
               "countries": ["PL"], "hits": ["передачу"],
               "found_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        dq_store.save_hit(hit)
        dq_store.queue_forward("granica_by_lt_pl", mid)
        return SimpleNamespace(id=mid, text=hit["text"], date=NOW, sender_id=1, out=False)

    m_ok, m_gone, m_flaky = dq_hit(6001), dq_hit(6002), dq_hit(6003)

    async def dq_fetch(chat_key, msg_id):
        return {6001: m_ok, 6002: None, 6003: FETCH_FAILED}[msg_id]

    dq_result = await dq_fwd.flush_deferred(dq_fetch)
    checks.append(("добор: удалённое списывается (gone), сбой чтения остаётся в очереди (retry)",
                   dq_result["sent"] == 1 and dq_result["gone"] == 1 and dq_result["retry"] == 1
                   and dq_store.deferred_queue() == [("granica_by_lt_pl", 6003)], str(dq_result)))

    fate = dq_store.forward_fate()
    checks.append(("судьба находок: переслано 1, в очереди 1, удалено 1, итого сходится",
                   fate["total"] == 3 and fate["forwarded"] == 1 and fate["queued"] == 1
                   and fate["dead_gone"] == 1, str(fate)))
    dq_store.bump_stats("granica_by_lt_pl", scanned=3, matched=3, forwarded=1, deferred=2)
    dq_report = dq_store.stats_report()
    checks.append(("в отчёте «что стало с найденными»: удалённые и очередь названы отдельными строками",
                   "ЧТО СТАЛО С НАЙДЕННЫМИ" in dq_report and "сообщение удалено" in dq_report
                   and "ждёт в очереди" in dq_report and "не сходится" not in dq_report, ""))

    # все виды судьбы: запрет пересылки, ошибка, текст со ссылкой — разные строки
    mix_store = HitStore(":memory:")
    for i, (ok, mode, error) in enumerate([(1, "forwarded", ""), (1, "copy:forward", "forwards_restricted"),
                                          (0, "skipped", "forwards_restricted"), (0, "failed", "RPCError: x"),
                                          (0, "queued", "daily_limit"), (None, None, None)]):
        mid = 7000 + i
        mix_store.save_hit({"chat_key": "c", "chat_title": "C", "chat_id": "", "username": "", "msg_id": mid,
                            "date": NOW.isoformat(), "sender_id": "", "sender_name": "", "text": "t", "score": 1,
                            "category": "parcel", "intent": "offer", "direction": "?", "countries": [], "hits": [],
                            "link": "", "found_at": NOW.isoformat()})
        if ok is not None:
            mix_store.mark_forwarded("c", mid, ok=bool(ok), mode=mode, error=error)
    mix_fate = mix_store.forward_fate()
    checks.append(("судьба: запрет пересылки (текст со ссылкой / пропуск), ошибка, очередь, без записи — раздельно",
                   (mix_fate["forwarded"], mix_fate["copied_restricted"], mix_fate["skipped"], mix_fate["failed"],
                    mix_fate["queued"], mix_fate["no_record"]) == (1, 1, 1, 1, 1, 1), str(mix_fate)))

    # подписи про период: «последние 7», а данных за 3 дня
    cap_store = HitStore(":memory:")
    for d in ("2026-09-28", "2026-09-29", "2026-09-30"):
        for n in range(25):                       # 25 чатов в день: раньше LIMIT days*20 обрезал последний день
            cap_store.bump_stats(f"chat{n}", day=d, account="main", scanned=n + 1)
    cap_report = cap_store.stats_report(days=7)
    checks.append(("подпись «по дням»: последние 7 — данных пока за 3 (с 28.09.2026)",
                   "последние 7 дн. — данных пока за 3 (28.09.2026–30.09.2026)" in cap_report, ""))
    checks.append(("«итого» подписано периодом, а не «за всё время»",
                   "ИТОГО ПО ИСТОЧНИКАМ (с 28.09.2026, 3 дн.)" in cap_report, ""))
    checks.append(("по дням: при >20 чатах в отчёте все 3 дня целиком (75 строк)",
                   sum(1 for line in cap_report.splitlines() if line.startswith("2026-09-")) == 75, ""))
    checks.append(("в отчёте есть колонка «дубли» и пояснения «КАК ЧИТАТЬ»",
                   "дубли" in cap_report and "КАК ЧИТАТЬ" in cap_report, ""))
    dup_store = HitStore(":memory:")
    dup_store.bump_stats("c1", account="main", scanned=10, matched=2, text_duplicates=4, cross_chat=3)
    dup_report = dup_store.stats_report()
    checks.append(("дубли видны в отчёте: число и сколько из них пришло из других чатов",
                   "дубли: 4 (из них тот же текст уже пришёл из другого чата: 3)" in dup_report, ""))

    # короткий FloodWait (3–9 с при вступлении) не забивает /errors; долгий — попадает
    fl_store = HitStore(":memory:")
    monitor_module.record_flood(fl_store, "join(@chat)", 7, 13.4)
    short_errs = fl_store.errors_recent(limit=10, since_hours=0)
    monitor_module.record_flood(fl_store, "get_entity(x)", 238, 290)
    long_errs = fl_store.errors_recent(limit=10, since_hours=0)
    checks.append(("короткий FloodWait (7 с) в журнал ошибок не пишется, долгий (238 с) — пишется",
                   not short_errs and len(long_errs) == 1 and "238" in long_errs[0]["text"], str(long_errs)[:100]))

    # ---------------------------------------------------------- итог
    section("Итог")
    for name, ok, detail in checks:
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))
    failed = [name for name, ok, _ in checks if not ok]
    print("\nИТОГ:", "всё ок" if not failed else f"провалено: {failed}")
    shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    asyncio.run(main())
