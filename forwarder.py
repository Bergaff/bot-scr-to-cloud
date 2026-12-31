#!/usr/bin/env python3
"""
Пересылка найденных сообщений (не копия!) в чат с ботом или любым получателем.

Как это работает: пересылку выполняет ТВОЙ аккаунт (Telethon), поэтому получателем может быть
бот, канал-архив или второй аккаунт. Твой бот должен быть запущен (ты нажал у него Start) —
тогда он сможет принимать пересланные сообщения.

Особенности:
  * режим forward — честная пересылка (получатель видит, из какого чата пришло);
  * если в чате-источнике отключено сохранение контента (restrict_saving), Telegram запрещает
    пересылку — тогда по настройке fallback отправляется текст со ссылкой на первоисточник
    (fallback=link) либо сообщение пропускается (fallback=skip);
  * лимит отправок в сутки и пауза между отправками, чтобы аккаунт не выглядел спамером;
  * каждая отправка записывается в базу: повторно одно и то же сообщение не уйдёт.
"""
from __future__ import annotations

import time
import re
import sys
from datetime import datetime, timedelta, timezone

from core_telegram import FloodWaitTooLong, call

MENTION_RE = re.compile(r"(?<![\w/@.])@[A-Za-z][A-Za-z0-9_]{3,31}(?!\w)")
PHONE_RE = re.compile(r"(?<![\w/])(?:\+|00)?\d(?:[\s\-().]?\d){8,14}(?!\w)")


# fetch() в flush_deferred возвращает: сообщение | None (его правда нет: удалено) | FETCH_FAILED
# (достать не вышло — сеть, флуд, чат недоступен). Во втором случае находка остаётся в очереди
# и уйдёт в следующий прогон; раньше любая неудача чтения навсегда списывала её как «удалённую».
FETCH_FAILED = object()


class Forwarder:
    """Пересылает совпадения получателю (по умолчанию — в чат с ботом)."""

    def __init__(self, client, target: str, store, paced, mode: str = "forward",
                 max_per_day: int = 100, fallback: str = "link", dry_run: bool = False,
                 account: str = "", queue_ttl_hours: float = 24.0, link_reply: bool = True):
        self.link_reply = link_reply                # после настоящей пересылки — ответ со ссылкой на оригинал (для сайта)
        self.queue_ttl_hours = queue_ttl_hours      # дольше — позиция устарела и уходит из очереди (0 — не чистить)
        self.client, self.target_name, self.store = client, target, store
        self.account = account          # чей аккаунт отправляет: у каждого свой дневной лимит
        self.paced, self.mode = paced, mode
        self.max_per_day, self.fallback, self.dry_run = max_per_day, fallback, dry_run
        self.target = None
        self.scheduled = False
        self.pause_key = f"forward:send_until:{account}"
        self.cache_key = f"forward:verified:{account}:{str(target).lower()}"
        self.sent_today = 0
        self.stopped_reason: str | None = None

    # ------------------------------------------------------------------ подготовка

    async def _recipient(self):
        # ID и access_hash остаются в собственной .session аккаунта. В БД — только
        # время проверки и ID, чтобы не принять чужую запись с тем же username.
        from telethon.utils import get_peer_id
        session = getattr(self.client, "session", None)
        cacheable = self.account and session is not None and str(self.target_name).startswith("@")
        if cacheable:
            reason = "нет отметки"
            record = self.store.bot_state_get(self.cache_key, "")
            if record:
                try:
                    stamp, peer_id = record.split(":")
                    reason = "пора проверить username"
                    if 0 <= time.time() - float(stamp) < 86400:
                        try:
                            peer = session.get_input_entity(self.target_name)
                        except ValueError:
                            # Username может исчезнуть из локального индекса раньше ID.
                            peer = session.get_input_entity(int(peer_id))
                        if get_peer_id(peer) == int(peer_id) and getattr(peer, "access_hash", None):
                            print(f"[i] [{self.account}] получатель из кеша сессии", file=sys.stderr)
                            return peer
                        reason = "ID изменился или нет access_hash"
                except (TypeError, ValueError, AttributeError):
                    reason = "нет подтверждённого ID в сессии"
            print(f"[i] [{self.account}] проверка получателя: {reason}", file=sys.stderr)
        guard = getattr(self.client, "flood_guard", None)
        if guard:
            guard.checking_recipient = True
        try:
            peer = await call(lambda: self.client.get_entity(self.target_name),
                              self.paced, label=f"get_entity({self.target_name})")
        finally:
            if guard:
                guard.checking_recipient = False
        if cacheable and getattr(peer, "access_hash", None):
            self.store.bot_state_set(self.cache_key, f"{time.time()}:{get_peer_id(peer)}")
        return peer

    async def prepare(self) -> bool:
        """Разрешает получателя и считает, сколько уже отправлено сегодня."""
        self.sent_today = self.store.forwarded_window(self.account or None)
        try:
            self.target = await self._recipient()
        except FloodWaitTooLong:
            raise
        except Exception as exc:  # noqa: BLE001
            print(f"[!] Не удалось найти получателя {self.target_name}: {type(exc).__name__} {exc}",
                  file=sys.stderr)
            print("    Для бота: открой с этого же аккаунта чат с ботом и нажми Start, "
                  "затем проверь username.", file=sys.stderr)
            return False

        title = getattr(self.target, "title", None) or getattr(self.target, "username", self.target_name)
        already = f", сегодня уже отправлено {self.sent_today}" if self.sent_today else ""
        print(f"[i] пересылка включена: {self.target_name} («{title}»), режим {self.mode}, "
              f"лимит {self.max_per_day or '∞'}/сутки{already}", file=sys.stderr)
        if self.mode == "forward":
            print("[i] напоминание: режим forward в чатах с защитой от сохранения невозможно — "
                  "такие сообщения уйдут текстом со ссылкой (fallback=" + self.fallback + ")", file=sys.stderr)
        return True

    # ------------------------------------------------------------------ отправка

    def _pause_sending(self, wait):
        resume = time.time() + wait
        self.store.bot_state_set(self.pause_key, str(resume))
        self.paced.flood_until = max(getattr(self.paced, "flood_until", 0), resume)

    def _queue_flood(self, key, msg_id):
        self.stopped_reason = "flood_wait"
        self.store.queue_forward(key, msg_id, error="flood_wait", account=self.account)
        self.store.bump_stats(key, account=self.account, deferred=1)
        return "limit"

    def _cap_reached(self) -> bool:
        return bool(self.max_per_day) and self.sent_today >= self.max_per_day

    async def send(self, message, hit: dict, mode_override: str | None = None) -> str:
        """Отправляет одно совпадение. Возвращает статус:
        forwarded | copied | skipped | limit | duplicate | failed."""
        key, msg_id = hit["chat_key"], hit["msg_id"]
        if self.store.was_forwarded(key, msg_id):
            return "duplicate"
        if self.scheduled and (self.target is None or float(self.store.bot_state_get(self.pause_key) or 0) > time.time()):
            return self._queue_flood(key, msg_id)
        if self._cap_reached():
            if self.stopped_reason is None:
                self.stopped_reason = "daily_limit"
                print(f"[!] Дневной лимит пересылок ({self.max_per_day}) исчерпан. "
                      "Находки не теряются: они встают в очередь и уйдут в следующий прогон "
                      "(добор идёт первым делом, как только лимит обнулится в местную полночь).",
                      file=sys.stderr)
            self.store.queue_forward(key, msg_id, account=self.account or None)
            self.store.bump_stats(key, account=self.account or None, deferred=1)
            return "limit"
        if self.dry_run:
            self.store.mark_forwarded(key, msg_id, ok=True, mode="dry-run", error="",
                                      account=self.account or None)
            return "forwarded"

        from telethon.errors import ChatForwardsRestrictedError, FloodWaitError, FloodPremiumWaitError, RPCError

        try:
            try:
                if self.mode == "forward" and getattr(message, "noforwards", False) is True:
                    raise ChatForwardsRestrictedError(None)   # Telegram сам пометил: пересылка запрещена — не стучимся зря
                if self.mode == "forward":
                    await self.paced.wait()
                    sent = await self.client.forward_messages(self.target, messages=[message])
                    await self._link_reply(sent, hit, mode_override)
                    status, error = "forwarded", ""
                else:
                    await self.paced.wait()
                    hit = dict(hit, contact=await self._contact(message, hit))
                    await self.client.send_message(self.target, self._text_with_link(hit))
                    status, error = "copied", ""
            except ChatForwardsRestrictedError:
                # в чате отключено сохранение контента: пересылка запрещена
                if self.fallback == "link":
                    contact = await self._contact(message, hit)
                    if not contact and hit.get("intent") == "offer":
                        # предложение («везу», «есть места») без телефона и @username: приёмнику нечего
                        # передать, он подставил бы чужой контакт (аккаунта радара) — лучше молчать
                        status, error = "skipped", "no_contact_offer"
                    else:
                        await self.paced.wait()
                        hit = dict(hit, contact=contact)
                        await self.client.send_message(self.target, self._text_with_link(hit, note=True))
                        status, error = "copied", "forwards_restricted"
                else:
                    status, error = "skipped", "forwards_restricted"
        except FloodWaitTooLong:
            return self._queue_flood(key, msg_id)
        except (FloodWaitError, FloodPremiumWaitError) as exc:
            wait = exc.seconds * 1.2 + 5
            print(f"[flood] [{self.account}] пауза пересылки {wait:.0f} с", file=sys.stderr)
            # панель увидит ограничение: пишем сами (знаем аккаунт и чат), без общего хука —
            # иначе одно событие попало бы в базу дважды
            until = (datetime.now(timezone.utc) + timedelta(seconds=wait)).astimezone().strftime("%H:%M")
            self.store.log_heartbeat("flood", account=self.account or None, chat_key=key,
                                     detail=f"пересылка: до {until}")
            self.store.log_error("FloodWaitError",
                                 f"пересылка: Telegram просит {exc.seconds} с, ждём до {until}",
                                 account=self.account or None)
            if self.scheduled:
                self._pause_sending(wait)
                return self._queue_flood(key, msg_id)
            import asyncio
            await asyncio.sleep(wait)
            try:
                sent = await self.client.forward_messages(self.target, messages=[message])
                await self._link_reply(sent, hit, mode_override)
                status, error = "forwarded", "after_flood"
            except RPCError as retry_exc:
                status, error = "failed", f"{type(retry_exc).__name__}: {retry_exc}"
        except RPCError as exc:
            status, error = "failed", f"{type(exc).__name__}: {exc}"
            if self.scheduled and type(exc).__name__ in ("PeerIdInvalidError", "UserIdInvalidError",
                                                              "ChannelInvalidError"):
                self.store.bot_state_set(self.cache_key, "")
                self.store.queue_forward(key, msg_id, error="invalid_peer", account=self.account)
                return "limit"
            if "PEER_FLOOD" in str(exc).upper():
                self.stopped_reason = "peer_flood"
                print("[!] PEER_FLOOD — Telegram ограничил отправку сообщений с этого аккаунта. "
                      "Пересылку останавливаю; подожди 24–48 ч и снизь лимиты.", file=sys.stderr)

        # mode_override="test" — проверочная отправка: не съедает дневной лимит,
        # но сообщение помечается пересланным, чтобы боту не ушёл дубликат.
        if status in ("forwarded", "copied") and mode_override != "test":
            self.sent_today += 1
        record_mode = mode_override or (status if status != "copied" else f"copy:{self.mode}")
        self.store.mark_forwarded(key, msg_id, ok=status in ("forwarded", "copied"),
                                  mode=record_mode, error=error, account=self.account or None)
        return status

    # ------------------------------------------------------------------ добор очереди

    async def flush_deferred(self, fetch, should_stop=None) -> dict:
        """Отправляет то, что не влезло в лимит в прошлые сутки.

        fetch(chat_key, msg_id) — как достать исходное сообщение (даёт Monitor).
        Сообщения, которых больше нет в чате (автор удалил), снимаются с очереди навсегда
        (mode=dead, они видны в статистике отдельной строкой). Если сообщение просто не удалось
        прочитать (сбой сети, флуд) — оно остаётся в очереди до следующего прогона.
        Порядок: сначала самое старое. Свободен весь дневной лимит, но он общий с новыми находками.
        should_stop() — «пора заканчивать» (кончился отведённый на добор кусок бюджета прохода):
        остаток очереди не теряется, а ждёт следующего прохода. Без этого большая очередь
        (каждая отправка — две паузы по ~2,5 с) съедала весь проход, и его обрывал таймаут.
        """
        result = {"sent": 0, "failed": 0, "gone": 0, "leftover": 0, "retry": 0, "timeboxed": False,
                  "expired": 0}
        if not self.dry_run:
            result["expired"] = self.store.expire_queue(self.queue_ttl_hours, self.account or None)
            if result["expired"]:
                print(f"[i] очередь: убрано {result['expired']} устаревших позиций "
                      f"(висели дольше {self.queue_ttl_hours:g} ч)", file=sys.stderr)
        queue = self.store.deferred_queue(self.account or None)
        if not queue:
            return result
        free = "∞" if not self.max_per_day else max(0, self.max_per_day - self.sent_today)
        print(f"[i] добор из очереди: ждёт {len(queue)}, свободно отправок сегодня: {free}", file=sys.stderr)
        if self.dry_run:
            result["leftover"] = len(queue)
            print("[i] добор: dry-run — ничего не отправляю, очередь не трогаю", file=sys.stderr)
            return result
        for chat_key, msg_id in queue:
            if result["timeboxed"] or (should_stop is not None and should_stop()):
                result["timeboxed"] = True
                result["leftover"] += 1
                continue
            if self._cap_reached() or (self.scheduled and (self.target is None or
                    float(self.store.bot_state_get(self.pause_key) or 0) > time.time())):
                result["leftover"] += 1
                continue
            hit = self.store.get_hit(chat_key, msg_id)
            if hit is None:
                self.store.mark_forwarded(chat_key, msg_id, ok=False, mode="dead", error="hit_missing",
                                          account=self.account or None)
                result["gone"] += 1
                continue
            message = await fetch(chat_key, msg_id)
            if message is FETCH_FAILED:
                result["retry"] += 1          # останется в очереди
                result["leftover"] += 1
                continue
            if message is None:
                self.store.mark_forwarded(chat_key, msg_id, ok=False, mode="dead", error="message_gone",
                                          account=self.account or None)
                result["gone"] += 1
                continue
            status = await self.send(message, hit)
            if status in ("forwarded", "copied"):
                result["sent"] += 1
                self.store.bump_stats(chat_key, account=self.account or None, forwarded=1)
            elif status == "limit":
                result["leftover"] += 1
            elif status == "duplicate":
                pass
            else:
                result["failed"] += 1
        print(f"[i] добор: отправлено {result['sent']}, не нашлось {result['gone']}, "
              f"ошибок {result['failed']}, осталось в очереди ещё {result['leftover']}"
              + (f" (из них {result['retry']} не удалось прочитать — повторим)" if result["retry"] else "")
              + (" — время, отведённое на добор, вышло, остальное в следующем проходе"
                 if result["timeboxed"] else ""),
              file=sys.stderr)
        return result

    @staticmethod
    def phone_in(text: str) -> str:
        """Первый телефон из текста объявления (9–15 цифр) в том виде, как его написал автор."""
        for found in PHONE_RE.finditer(text or ""):
            if 9 <= sum(ch.isdigit() for ch in found.group(0)) <= 15:
                return found.group(0).strip(" .-")
        return ""

    async def _contact(self, message, hit: dict) -> str:
        """Как связаться с автором: телефон из самого сообщения, иначе @username (если он у автора есть).
        Имя из профиля не пишем: по нему человека не найти."""
        phone = self.phone_in(hit.get("text") or "")
        if phone:
            return phone
        # свои же адреса контактом не бывают: сам чат (подпись «пишите в @чат», сообщение от имени чата),
        # получатель (бот) и аккаунт радара — иначе на сайте «топ заявок» возглавил бы сам чат
        excluded = await self._own_usernames(message, hit)
        for mention in MENTION_RE.finditer(hit.get("text") or ""):
            if mention.group(0).lstrip("@").lower() not in excluded:
                return mention.group(0)
        sender = getattr(message, "sender", None)
        try:
            if sender is None and hasattr(message, "get_sender"):
                sender = await message.get_sender()
            sender_id = getattr(message, "sender_id", None)
            if sender is None and sender_id:
                await self.paced.wait()
                sender = await self.client.get_entity(sender_id)
        except Exception:  # noqa: BLE001 - контакт не стоит сорванной отправки
            sender = None
        if not self.is_person(sender):
            return ""                         # написал сам чат/канал, админ «от имени группы» или бот: связаться не с кем
        username = getattr(sender, "username", None)
        if not username:
            for item in (getattr(sender, "usernames", None) or []):
                if getattr(item, "active", True) and getattr(item, "username", None):
                    username = item.username
                    break
        if username and username.lower() in excluded:
            return ""
        return f"@{username}" if username else ""

    @staticmethod
    def is_person(entity) -> bool:
        """Автор — человек, с которым можно связаться: не чат/канал (сообщение «от имени группы») и не бот."""
        if entity is None:
            return True
        if type(entity).__name__ in ("Channel", "Chat", "ChannelForbidden", "ChatForbidden"):
            return False
        return not (getattr(entity, "broadcast", False) is True or getattr(entity, "megagroup", False) is True
                    or getattr(entity, "bot", False) is True)

    async def _own_usernames(self, message, hit: dict) -> set[str]:
        """@username, которые контактом автора быть не могут (строчными, без @): чат, получатель, аккаунт радара."""
        names: set[str] = set()

        def add(value) -> None:
            value = str(value or "").strip().lstrip("@").lower()
            if value and not value.startswith("+"):
                names.add(value)

        add(hit.get("chat_key"))
        chat = getattr(message, "chat", None)
        add(getattr(chat, "username", None))
        for item in (getattr(chat, "usernames", None) or []):
            add(getattr(item, "username", None))
        add(getattr(self.target, "username", None))
        add(self.target_name if isinstance(self.target_name, str) else "")
        if getattr(self, "_me_username", None) is None:
            self._me_username = ""
            try:
                me = await self.client.get_me()
                self._me_username = str(getattr(me, "username", "") or "")
            except Exception:  # noqa: BLE001 - без своего ника обойдёмся
                pass
        add(self._me_username)
        return names

    async def _link_reply(self, sent, hit: dict, mode_override: str | None = None) -> None:
        """Пересылка не несёт ни темы форума, ни ссылки (в приватных чатах — вообще никакого источника), а сайту
        нужно открыть исходное сообщение. Поэтому сразу после пересылки идёт ответ на неё: только ссылка
        (чат/тема/номер). Не вышло — пересылка всё равно засчитана."""
        link = str(hit.get("link") or "").strip()
        if not self.link_reply or not link or mode_override == "test":
            return
        first = sent[0] if isinstance(sent, (list, tuple)) and sent else sent
        reply_id = getattr(first, "id", None)
        try:
            await self.paced.wait()
            await self.client.send_message(self.target, link, reply_to=reply_id, link_preview=False)
        except Exception as exc:  # noqa: BLE001 - ссылка вторична, пересылка уже ушла
            from telethon.errors import FloodWaitError
            if self.scheduled and isinstance(exc, FloodWaitError):
                self._pause_sending(exc.seconds * 1.2 + 5)
            print(f"[!] ссылка на сообщение не отправлена ({type(exc).__name__}): {exc}", file=sys.stderr)

    @staticmethod
    def _text_with_link(hit: dict, note: bool = False) -> str:
        """Текст находки для случая, когда настоящая пересылка невозможна (чат с запретом).
        note=True — без заголовка вовсе: получателю нужны только текст, контакт и ссылка."""
        head = None if note else "📨 Найдено:"
        text = (hit.get("text") or "").strip()
        contact = str(hit.get("contact") or "").strip()
        # без контакта — только текст и ссылка на сообщение (название чата приёмник мог принять за контакт)
        title = f"({hit.get('chat_title') or hit.get('chat_key')})" if (contact or not note) else None
        parts = [head, "" if head else None, text, "", contact or None, hit.get("link", ""), title]
        return "\n".join(part for part in parts if part is not None)[:4000]
