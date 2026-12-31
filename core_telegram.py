#!/usr/bin/env python3
"""
Общие кирпичи для Telegram-инструментов: тормоз с джиттером, вызовы с уважением
к FloodWait, разрешение target -> entity, форматирование совпадений, уведомления.

Telethon импортируется ЛЕНИВО (внутри функций), поэтому модуль можно
использовать в офлайн-тестах без библиотеки и без аккаунта.
"""
from __future__ import annotations

import asyncio
import os
import random
import re
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

def load_dotenv(path: str = ".env", override: bool = False) -> int:
    """Простой загрузчик .env (без зависимостей): KEY=VALUE, строки с # игнорируются.
    Уже заданные переменные окружения имеют приоритет, если override=False."""
    env_file = Path(path)
    if not env_file.exists():
        return 0
    loaded = 0
    for line in env_file.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key, value = key.strip(), value.strip().strip('"').strip("'")
        if key and (override or key not in os.environ):
            os.environ[key] = value
            loaded += 1
    return loaded


HEADERS = {
    "parcel": "📦 Посылка/передача",
    "ride": "🚗 Попутчик/пассажир",
    "mixed": "📦🚗 Посылки + попутчики",
    "any": "❓ Сигнал",
}
INTENTS = {"offer": "предлагаю", "request": "ищу", "any": "объявление"}


def display_name(entity, fallback: str = "аккаунт") -> str:
    """Имя для вывода: у части аккаунтов нет first_name (только username или ничего)."""
    if entity is None:
        return fallback
    parts = [getattr(entity, "first_name", None), getattr(entity, "last_name", None)]
    name = " ".join(part for part in parts if part).strip()
    if name:
        return name
    if getattr(entity, "username", None):
        return f"@{entity.username}"
    title = getattr(entity, "title", None)
    return title or f"id={getattr(entity, 'id', '?')}"


class FloodWaitTooLong(RuntimeError):
    """Telegram просит подождать дольше, чем осталось у прохода (схема B, один проход)."""


class Paced:
    """Гарантирует паузу между вызовами API + джиттер (ровный робот-ритм тоже палится)."""

    def __init__(self, base_delay: float = 2.0, jitter: float = 0.7, parent: "Paced | None" = None):
        self.base, self.jitter, self._last = base_delay, jitter, 0.0
        self.calls = 0          # сколько раз сходили в Telegram: метрика расхода (ТЗ §15.1)
        self._parent = parent   # у «дочернего» тормоза вызовы считаются и в общем счётчике
        self.slept = 0.0        # сколько секунд проспали по FloodWait в этом проходе (видно в /accounts)
        self.flood_label = ""   # на каком вызове Telegram просил ждать в последний раз

    def clone(self) -> "Paced":
        """Свой тормоз для аккаунта: пауза нужна между вызовами ОДНОГО аккаунта (лимиты Telegram
        считаются на аккаунт), а не между вызовами разных. Общий счётчик calls остаётся общим."""
        return Paced(self.base, self.jitter, parent=self)

    async def wait(self) -> None:
        gap = self.base + random.uniform(0, self.jitter)
        loop = asyncio.get_running_loop()
        elapsed = loop.time() - self._last
        if elapsed < gap:
            await asyncio.sleep(gap - elapsed)
        self._last = loop.time()
        self.calls += 1         # каждый вызов API проходит через тормоз, поэтому счёт здесь точен
        if self._parent is not None:
            self._parent.calls += 1


# Наблюдатели FloodWait: радар подключает сюда запись в базу, чтобы бот-панель показывала
# «ограничение до 22:10» (ТЗ §14.1). Хук не обязан быть: без него всё работает как раньше.
FLOOD_HOOKS: list = []


def add_flood_hook(hook) -> None:
    """Подключает наблюдателя FloodWait: hook(label, seconds, wait_seconds)."""
    if callable(hook) and hook not in FLOOD_HOOKS:
        FLOOD_HOOKS.append(hook)


def notify_flood(label: str, seconds: float, wait: float) -> None:
    """Оповещает наблюдателей о FloodWait. Сбой наблюдателя не должен ронять вызов API."""
    for hook in list(FLOOD_HOOKS):
        try:
            hook(label, seconds, wait)
        except Exception:                   # noqa: BLE001
            pass


def PERMANENT_RPC_ERRORS() -> tuple:
    """Классы ошибок Telegram, которые повторять бессмысленно (ленивый импорт telethon)."""
    from telethon.errors import AuthKeyError, BadRequestError, ForbiddenError, NotFoundError, UnauthorizedError
    return (BadRequestError, ForbiddenError, NotFoundError, UnauthorizedError, AuthKeyError)


async def call(factory, paced: Paced, retries: int = 4, label: str = ""):
    """Вызов API: при FloodWait спим ровно столько, сколько просит Telegram, плюс буфер.

    Сколько можно ждать, подсказывает paced.max_wait — число или функция без аргументов
    (Monitor подкладывает туда остаток бюджета прохода). В облаке проход живёт ровно
    отведённые секунды: уснуть на 400 с из 780 — значит убить весь проход, поэтому
    слишком долгое ожидание превращается в ошибку, чат пропускается и дойдёт в следующий
    раз. Локально (max_wait нет) поведение прежнее.
    """
    from telethon.errors import FloodWaitError, FloodPremiumWaitError, RPCError  # ленивый импорт

    for attempt in range(retries):
        await paced.wait()
        try:
            return await factory()
        except (FloodWaitError, FloodPremiumWaitError) as exc:
            wait = exc.seconds * 1.2 + 5
            paced.flood_until = max(getattr(paced, "flood_until", 0), time.time() + wait)
            limit = getattr(paced, "max_wait", None)
            limit = limit() if callable(limit) else limit
            if limit is not None and wait > limit:
                error = FloodWaitTooLong(
                    f"{label}: Telegram просит ждать {wait:.0f} с, а в бюджете прохода "
                    f"осталось {limit:.0f} с — чат пропущен, дойдёт в следующий проход")
                error.method = getattr(exc, "method", "")
                error.retry_after = wait
                raise error from exc
            print(f"[flood] {label}: ждём {wait:.0f} с (Telegram просит {exc.seconds} с)", file=sys.stderr)
            notify_flood(label, exc.seconds, wait)     # бот-панель увидит ограничение (ТЗ §7.3)
            paced.slept = getattr(paced, "slept", 0.0) + wait
            paced.flood_label = label
            await asyncio.sleep(wait)
            paced.base = min(paced.base * 1.5, 30)
        except RPCError as exc:
            # Ответ «нет» (400/401/403/404: чат закрыт, аккаунт забанен в нём, ник не существует) от повтора
            # не изменится. Раньше такие ответы повторялись 4 раза с паузами 5+10+15 с: каждый ChannelPrivateError
            # съедал ~40 с прохода, и 7 закрытых чатов у аккаунта занимали всё время чтения.
            if attempt == retries - 1 or isinstance(exc, PERMANENT_RPC_ERRORS()):
                raise
            print(f"[err] {label}: {type(exc).__name__} {exc}", file=sys.stderr)
            await asyncio.sleep(5 * (attempt + 1))
    raise RuntimeError(f"{label}: не удалось после {retries} попыток")


class FloodGuard:
    """Сроки по типу RPC, без параметров запроса и содержимого сообщений."""
    def __init__(self, store, account, session):
        self.store = store
        self.key = f"rpc:wait:{account}:{session}"
        self.account = account
        self.waits = json.loads(store.bot_state_get(self.key) or "{}")

    @staticmethod
    def method(request):
        cls = type(request)
        return cls.__module__.split(".")[-1] + "." + cls.__name__.removesuffix("Request")

    def record(self, method, event, seconds=0):
        if method == "contacts.ResolveUsername" and getattr(self, "checking_recipient", False):
            method += " (получатель)"
        self.store.record_rpc(self.account, method, event, seconds)

    def check(self, request):
        method = self.method(request)
        left = self.waits.get(method, 0) - time.time()
        if left > 0:
            exc = FloodWaitTooLong(f"{method}: действует пауза Telegram, осталось {left:.0f} с")
            exc.retry_after = left
            exc.method = method
            raise exc

    def remember(self, request, seconds):
        method = self.method(request)
        until = time.time() + seconds * 1.2 + 5
        self.waits[method] = max(until, self.waits.get(method, 0))
        self.record(method, "flood", seconds)
        self.store.bot_state_set(self.key, json.dumps(self.waits))
        print(f"[flood] [{self.account}] {method}: Telegram просит {seconds} с", file=sys.stderr)


class GuardedRequests:
    """Перехватываем также вложенные запросы Telethon, например ResolveUsername."""
    flood_guard = None

    async def __call__(self, request, *args, **kwargs):
        from telethon.errors import FloodWaitError, FloodPremiumWaitError
        guard = self.flood_guard
        if guard is None:
            return await super().__call__(request, *args, **kwargs)
        batch = request if isinstance(request, (list, tuple)) else [request]
        try:
            for item in batch:
                guard.check(item)
        except FloodWaitTooLong:
            for item in batch:
                guard.record(guard.method(item), "skip")
            raise
        for item in batch:
            guard.record(guard.method(item), "call")
        try:
            return await super().__call__(request, *args, **kwargs)
        except (FloodWaitError, FloodPremiumWaitError) as exc:
            if not getattr(exc, "radar_saved", False):
                actual = getattr(exc, "request", None) or batch[0]
                guard.remember(actual, exc.seconds)
                exc.radar_saved = True
                exc.method = guard.method(actual)
            raise


def make_client(session: str, api_id: int, api_hash: str, delay: float = 2.0, proxy: str | None = None):
    """Создаёт Telethon-клиент. flood_sleep_threshold=0 — FloodWait обрабатываем сами,
    чтобы видеть в логах, где именно Telegram притормозил."""
    from telethon import TelegramClient

    kwargs: dict = {"flood_sleep_threshold": 0}
    if proxy:
        import socks

        match = re.match(r"(socks5|socks4|http)://(?:([^:]+):([^@]+)@)?([^:]+):(\d+)", proxy)
        if not match:
            raise SystemExit("Формат прокси: socks5://user:pass@host:port (нужен pip install pysocks)")
        scheme, user, password, host, port = match.groups()
        kwargs["proxy"] = {
            "proxy_type": {"socks5": socks.SOCKS5, "socks4": socks.SOCKS4, "http": socks.HTTP}[scheme],
            "addr": host, "port": int(port), "username": user, "password": password, "rdns": True,
        }
    class RadarClient(GuardedRequests, TelegramClient):
        pass

    return RadarClient(session, api_id, api_hash, **kwargs)


def invite_hash(target: str) -> str | None:
    """Достаёт hash из ссылки-приглашения: t.me/+ABCD → 'ABCD'. None для обычных ссылок."""
    raw = target.strip()
    if "t.me/+" in raw or "joinchat/" in raw or raw.startswith("+"):
        return raw.rstrip("/").split("/")[-1].lstrip("+")
    return None


# Сколько вступлений по приглашениям за один проход. Пачка вступлений подряд — частая причина
# FloodWait и ограничений у молодого аккаунта; остальные вступят в следующие проходы (раз в 10 минут).
MAX_JOINS_PER_PASS = 3


# Как долго не повторять вступление после исхода (часы): заявка ждёт админа — повторная подача
# только занимает слот из MAX_JOINS_PER_PASS; ошибку тоже не надо долбить каждые 10 минут.
JOIN_RETRY_HOURS = {"retry": 0.0, "pending": 24.0, "error": 6.0, "deferred": 1.0, "joined": 24.0, "ejected": 24.0, "missing": 6.0}

# Предел неудачных попыток для пары аккаунт/источник. Сброс вручную через /retrychat.
JOIN_REQUEST_LIMIT = 5

# «joined» — мы только что вступили. Если Telegram через проход снова говорит «ты не участник»
# (антибот/капча выкинули новичка или данные устарели), заново вступать каждые 10 минут нельзя:
# это и спам в боте, и путь к FloodWait и бану. Повтор — не раньше чем через сутки.
REJOIN_TEXT = ("вступил недавно, но Telegram снова показывает «не участник» (чат, вероятно, выкидывает "
               "новичков: капча/антибот). Повторное вступление не раньше чем через сутки; "
               "пройди проверку чата вручную с этого аккаунта")


def _memo_key(account: str, target: str) -> str:
    return f"join:{account or '-'}:{target}"


def _memo_recent(memory, account: str, target: str) -> tuple[str, str] | None:
    """Недавний исход вступления (код, пояснение), если повторять ещё рано; иначе None."""
    if memory is None:
        return None
    try:
        raw = memory.bot_state_get(_memo_key(account, target))
        data = json.loads(raw) if raw else None
        if not data:
            return None
        stamp = datetime.fromisoformat(data["ts"])
        age_h = (datetime.now(timezone.utc) - stamp).total_seconds() / 3600.0
        if age_h < JOIN_RETRY_HOURS.get(data.get("code"), 6.0):
            return data.get("code", "error"), data.get("text", "")
    except Exception:  # noqa: BLE001 - память вступлений не должна ронять проход
        return None
    return None


def _memo_requests(memory, account: str, target: str) -> int:
    """Общий счётчик отказов, исключений и неподтверждённых заявок."""
    if memory is None:
        return 0
    try:
        raw = memory.bot_state_get(_memo_key(account, target))
        return int((json.loads(raw) if raw else {}).get("n", 0) or 0)
    except Exception:  # noqa: BLE001
        return 0


def _memo_put(memory, account: str, target: str, code: str = "", text: str = "",
              requests: int | None = None) -> None:
    """Запомнить исход вступления; пустой code — стереть (вступили или заявку одобрили).

    requests — новое число поданных заявок; не задано — прежнее число сохраняется до подтверждения членства."""
    if memory is None:
        return
    try:
        if code and requests is None:
            requests = _memo_requests(memory, account, target)
        memory.bot_state_set(_memo_key(account, target), json.dumps(
            {"code": code, "text": text, "n": requests or 0,
             "ts": datetime.now(timezone.utc).isoformat(timespec="seconds")},
            ensure_ascii=False) if code else "")
    except Exception:  # noqa: BLE001
        pass


# Чаты, от которых аккаунт отказался только что (после JOIN_REQUEST_LIMIT заявок): (аккаунт, цель) -> текст.
# Монитор сообщает о них в бот один раз, при отказе.
GAVE_UP_NOW: dict[tuple[str, str], str] = {}


def _manual_link(target: str) -> str:
    return target if target.startswith("http") else f"https://t.me/{target.lstrip('@')}"


def _join_state(memory, account, target):
    if memory is None:
        return {}
    try:
        return json.loads(memory.bot_state_get(_memo_key(account, target)) or "{}")
    except (ValueError, TypeError):
        return {}


def stopped_chat(memory, account, target):
    state = _join_state(memory, account, target)
    return state.get("code") == "gave_up" or int(state.get("n") or 0) >= JOIN_REQUEST_LIMIT


def reset_chat(memory, account, target):
    if not stopped_chat(memory, account, target):
        return False
    memory.bot_state_set(_memo_key(account, target), "")
    GAVE_UP_NOW.pop((account, target), None)
    return True


def access_denied(kind, detail=""):
    """Только явные отказы. Сеть, лимиты аккаунта и неизвестные ответы не считаем."""
    if kind in {"InviteHashExpiredError", "InviteHashInvalidError", "InviteHashEmptyError",
                "UsernameNotOccupiedError", "UsernameInvalidError", "ChannelPrivateError",
                "ChannelInvalidError", "UserBannedInChannelError", "ChannelBannedError",
                "UserNotParticipantError", "ChatForbiddenError", "CaptchaRequiredError"}:
        return True
    lower = detail.lower()
    return (kind == "ValueError" and any(s in lower for s in (
        "no user has", "cannot find any entity corresponding", "nobody is using",
        "username not occupied", "username is invalid", "no such username",
        "chat not found", "captcha required", "капча"))) or (
        kind in ("RPCError", "BadRequestError", "ForbiddenError") and "captcha" in lower)


def _strike(memory, account, target, reason, code="error"):
    n = _memo_requests(memory, account, target) + 1
    if n >= JOIN_REQUEST_LIMIT:
        return _give_up(memory, account, target, reason)
    text = f"{reason} · попытка {n}/{JOIN_REQUEST_LIMIT}"
    _memo_put(memory, account, target, code, text, requests=n)
    return "error", text


def record_access_read(memory, account, target, error=None):
    """Отказ на чтении возможен даже при успешном поиске по сохранённому ID."""
    state = _join_state(memory, account, target)
    if state.get("code") not in (None, "read_denied"):
        return None
    if error is None:
        if state:
            _memo_put(memory, account, target)
    elif access_denied(type(error).__name__, str(error)):
        return _strike(memory, account, target, f"нет доступа к истории ({type(error).__name__})", "read_denied")
    return None


def _lost_membership(memory, account, target):
    # Один успешный ответ Join и последующее исключение — одна неудача.
    # Даже если контейнер спал дольше суток, сначала учитываем прежнее вступление.
    if _join_state(memory, account, target).get("code") != "joined":
        return None
    recent = _memo_recent(memory, account, target)
    status = _strike(memory, account, target, REJOIN_TEXT, "ejected" if recent else "retry")
    if status[0] == "gave_up" or recent:
        return status
    return None


def _give_up(memory, account, target, reason="заявки не одобрены"):
    """Не обращаемся к чату до явного сброса владельцем."""
    try:
        raw = memory.bot_state_get(_memo_key(account, target)) if memory is not None else ""
        was_given_up = bool(raw) and json.loads(raw).get("code") == "gave_up"
    except Exception:  # noqa: BLE001
        was_given_up = False
    if reason == REJOIN_TEXT:
        reason = "После вступления аккаунт исключают, возможна капча"
    text = (f"Доступ не подтверждён {JOIN_REQUEST_LIMIT} раз. Попытки остановлены. "
            f"{reason.split(' · ')[0][:110]} · {_manual_link(target)}")
    _memo_put(memory, account, target, "gave_up", text, requests=JOIN_REQUEST_LIMIT)
    if not was_given_up:
        GAVE_UP_NOW[(account, target)] = text
    return "gave_up", text


def take_gave_up(account: str) -> dict[str, str]:
    """Забрать (и стереть) отказы этого аккаунта: {цель: текст}."""
    taken = {t: text for (acc, t), text in GAVE_UP_NOW.items() if acc == account}
    for target in taken:
        GAVE_UP_NOW.pop((account, target), None)
    return taken


def _request_note(memory, account: str, target: str, text: str) -> tuple[int, str]:
    """Заявка подана: учесть её в счётчике и дописать номер к тексту."""
    n = _memo_requests(memory, account, target) + 1
    return n, f"{text} (заявка {n} из {JOIN_REQUEST_LIMIT})"


PREP_BUDGET_SECONDS = 130.0   # сколько секунд максимум на разбор чатов: остальное отложим, чтобы чтение началось
PREFETCH_BATCH = 40     # сколько чатов за один запрос по id (Telegram отдаёт до 100)


def _known_chat_ids(memory, account: str) -> dict[str, int]:
    """{цель: id чата} из прошлого отчёта: ok/deferred и error с сохранённым id.

    Ошибка разрешения username не всегда означает, что сам чат недоступен: username мог
    измениться, а Telegram-id и access_hash ещё есть в кэше сессии. Такие error-цели можно
    попробовать по сохранённому id; без записи в кэше сессии они пойдут обычным путём.
    """
    if memory is None or not account:
        return {}
    out: dict[str, int] = {}
    try:
        data = json.loads(memory.bot_state_get(f"account:{account}:chats") or "{}")
        for item in data.get("items", []):
            if isinstance(item, dict) and item.get("status") in ("ok", "deferred", "error") and item.get("id") is not None \
                    and item.get("target"):
                out[str(item["target"])] = int(item["id"])
    except Exception:  # noqa: BLE001
        return {}
    return out


def _needs_join(entity) -> bool:
    """Аккаунт не состоит в этом канале/группе (Telegram отдаёт флаг left у чужих чатов)."""
    return type(entity).__name__ == "Channel" and getattr(entity, "left", False) is True


# Неудачные попытки вступить за этот проход: (аккаунт, цель) -> подробности. Из них монитор шлёт
# в бот «снимок»: что ответил Telegram, что известно о чате и что в нём написано.
JOIN_FAILURES: dict[tuple[str, str], dict] = {}


def _error_detail(exc) -> str:
    return f"{type(exc).__name__}: {exc}"[:300]


def _note_failure(account: str, target: str, stage: str, kind: str, detail: str = "",
                  entity=None, hash_: str | None = None) -> None:
    JOIN_FAILURES[(account, target)] = {"stage": stage, "kind": kind, "detail": detail,
                                        "entity": entity, "hash": hash_ or ""}


def take_join_failures(account: str) -> dict[str, dict]:
    """Забрать (и стереть) неудачи этого аккаунта: {цель: подробности}."""
    taken = {t: info for (acc, t), info in JOIN_FAILURES.items() if acc == account}
    for target in taken:
        JOIN_FAILURES.pop((account, target), None)
    return taken


async def is_member(client, entity, paced: Paced):
    """Состоит ли аккаунт в канале/группе на самом деле: запрос GetParticipant о самом себе.

    True — участник (признак left в данных чата устарел или врёт), False — Telegram прямо говорит
    «не участник», None — проверить не вышло (ошибка/флуд): тогда верим признаку left."""
    try:
        from telethon.tl.functions.channels import GetParticipantRequest
        from telethon.tl.types import InputPeerSelf
        await call(lambda: client(GetParticipantRequest(entity, InputPeerSelf())), paced, retries=1,
                   label="get_participant(me)")
        return True
    except Exception as exc:  # noqa: BLE001
        if type(exc).__name__ in ("UserNotParticipantError", "ChannelPrivateError"):
            return False
        return None


JOIN_STAGE_TEXT = {"join": "вступление в публичный чат", "invite": "вступление по ссылке-приглашению",
                   "flap": "проверка после вступления", "resolve": "поиск чата по адресу"}
JOIN_ERROR_HINT = {
    "ChannelsTooMuchError": "У аккаунта предел в 500 чатов: выйди из ненужных.",
    "UserChannelsTooMuchError": "У аккаунта предел в 500 чатов: выйди из ненужных.",
    "UserBannedInChannelError": "Аккаунт забанен в этом чате: нужен другой аккаунт или разбан.",
    "ChannelBannedError": "Чат заблокирован Telegram.",
    "ChannelPrivateError": "Чат закрытый или аккаунт из него удалён: нужна новая ссылка-приглашение.",
    "InviteHashExpiredError": "Ссылка-приглашение устарела: нужна новая.",
    "InviteHashInvalidError": "Ссылка-приглашение неверная: проверь её в конфиге.",
    "InviteHashEmptyError": "Ссылка-приглашение пустая: проверь её в конфиге.",
    "UsernameNotOccupiedError": "Такого адреса нет: проверь username чата в конфиге.",
    "UsernameInvalidError": "Адрес чата записан неверно: проверь конфиг.",
    "FloodWaitError": "Telegram просит подождать: радар повторит позже сам.",
    "NotMemberAfterJoin": "Похоже на антибот или капчу: зайди в чат этим аккаунтом, пройди проверку (кнопки в последних сообщениях чата выше).",
}


async def join_snapshot(client, info: dict, paced: Paced) -> dict:
    """Что известно о чате, куда не вышло войти (best-effort: любая ошибка просто пропускает пункт)."""
    snap: dict = {"facts": [], "messages": [], "notes": []}
    entity = info.get("entity")
    if entity is None and info.get("hash"):
        try:
            from telethon.tl.functions.messages import CheckChatInviteRequest
            invite = await call(lambda: client(CheckChatInviteRequest(info["hash"])), paced, retries=1,
                                label="check_invite")
            chat = getattr(invite, "chat", None)
            if chat is not None:
                entity = chat
            else:
                snap["title"] = getattr(invite, "title", None)
                snap["facts"].append("приватный чат по приглашению")
                count = getattr(invite, "participants_count", None)
                if count:
                    snap["facts"].append(f"участников {count}")
                if getattr(invite, "request_needed", False):
                    snap["facts"].append("вход только по заявке админу")
                if getattr(invite, "channel", False):
                    snap["facts"].append("супергруппа или канал")
        except Exception as exc:  # noqa: BLE001
            snap["notes"].append(f"приглашение не открылось: {type(exc).__name__}")
    if entity is not None:
        snap["title"] = getattr(entity, "title", None) or snap.get("title")
        username = getattr(entity, "username", None)
        if getattr(entity, "broadcast", False):
            snap["facts"].append("канал")
        elif getattr(entity, "megagroup", False):
            snap["facts"].append("супергруппа")
        snap["facts"].append(f"публичный @{username}" if username else "без публичного адреса")
        if getattr(entity, "participants_count", None):
            snap["facts"].append(f"участников {entity.participants_count}")
        if getattr(entity, "join_request", False):
            snap["facts"].append("вход по заявке админу")
        if getattr(entity, "join_to_send", False):
            snap["facts"].append("писать могут только вступившие")
        if getattr(entity, "noforwards", False) is True:
            snap["facts"].append("запрещена пересылка 🔒")
        if getattr(entity, "restricted", False):
            snap["facts"].append("чат ограничен Telegram")
        try:
            messages = await call(lambda: client.get_messages(entity, limit=3), paced, retries=1,
                                  label="snapshot_messages")
            for message in messages or []:
                buttons = []
                for row in (getattr(message, "buttons", None) or []):
                    for button in (row if isinstance(row, (list, tuple)) else [row]):
                        if getattr(button, "text", None):
                            buttons.append(str(button.text))
                snap["messages"].append({"date": getattr(message, "date", None),
                                         "text": (getattr(message, "message", None) or getattr(message, "text", "") or ""),
                                         "buttons": buttons})
        except Exception as exc:  # noqa: BLE001
            snap["notes"].append(f"последние сообщения прочитать нельзя: {type(exc).__name__}")
    return snap


def classify_spares(used: dict, logins: dict, mes: dict | None = None) -> tuple[list[dict], list[dict]]:
    """Запасные, уже поставленные на аккаунты: (отработали, работают сейчас).

    used — состояние spare:used, logins — {аккаунт: account:<имя>:login}, mes — {аккаунт: account:<имя>:me}.
    На аккаунте в каждый момент стоит только последний по времени запасной: прежние заменены новыми, значит,
    отработали, и срок их работы — до замены. Последний тоже не «работает», если:
      • аккаунт после его установки не входит (метку died_at ставит проход, а здесь то же видно сразу);
      • в аккаунте теперь другой Telegram-id: файл аккаунта заменён вручную, запасной с него снят.
    Метка died_at, поставленная проходом позже настоящей смерти, исправляется здесь же."""
    by_account: dict[str, list[dict]] = {}
    for item in (used or {}).values():
        if isinstance(item, dict):
            by_account.setdefault(str(item.get("account")), []).append(item)
    dead, alive = [], []
    for account, items in by_account.items():
        items.sort(key=lambda x: str(x.get("at") or ""))
        login = (logins or {}).get(account) or {}
        me_id = ((mes or {}).get(account) or {}).get("id")
        for index, item in enumerate(items):
            row = dict(item)
            if index < len(items) - 1:                       # его уже заменил следующий запасной
                row["died_at"] = items[index + 1].get("at")
                row["died_kind"] = "заменён следующим запасным"
                dead.append(row)
                continue
            failing_since = str(login.get("since") or "") if login.get("ok") is False else ""
            if failing_since and failing_since > str(item.get("at") or ""):
                recorded = str(item.get("died_at") or "")
                if not recorded or failing_since < recorded:
                    row["died_at"] = failing_since           # настоящее время выхода, а не момент, когда заметили
                row["died_kind"] = item.get("died_kind") or login.get("kind") or "не входит"
                dead.append(row)
            elif item.get("died_at"):
                dead.append(row)
            elif me_id and item.get("tg_id") and int(me_id) != int(item["tg_id"]):
                row["died_at"] = ""
                row["died_kind"] = f"файл аккаунта заменён вручную, сейчас там id {me_id}"
                dead.append(row)
            else:
                alive.append(row)
    dead.sort(key=lambda x: str(x.get("died_at") or ""))
    alive.sort(key=lambda x: str(x.get("at") or ""))
    return dead, alive


def format_join_snapshot(account: str, label: str, info: dict, snap: dict) -> str:
    """Текст «снимка» для бота (HTML: parse_mode у служебных сообщений HTML)."""
    from html import escape
    kind = info.get("kind", "")
    lines = [f"📸 <b>Снимок: аккаунт «{escape(account)}» не смог войти в «{escape(str(snap.get('title') or label))}»</b>",
             f"Этап: {JOIN_STAGE_TEXT.get(info.get('stage'), info.get('stage', ''))}",
             f"Ответ Telegram: {escape(info.get('detail') or kind or '—')}"]
    if snap.get("facts"):
        lines.append("Чат: " + ", ".join(escape(f) for f in snap["facts"]))
    if snap.get("messages"):
        lines.append("Последние сообщения в чате (как их видит аккаунт):")
        for message in snap["messages"]:
            date = message.get("date")
            stamp = date.strftime("%d.%m %H:%M UTC") if hasattr(date, "strftime") else ""
            text = " ".join(str(message.get("text") or "").split())[:200] or "(без текста)"
            btn = f" [кнопки: {', '.join(message['buttons'][:4])}]" if message.get("buttons") else ""
            lines.append(f"• {stamp} «{escape(text)}»{escape(btn)}")
    for note in snap.get("notes", []):
        lines.append(escape(note))
    hint = JOIN_ERROR_HINT.get(kind)
    readable_public = bool(snap.get("messages")) and any(str(f).startswith("публичный @") for f in snap.get("facts", []))
    if kind == "NotMemberAfterJoin" and readable_public:
        hint = ("ничего делать не нужно: чат публичный, и радар читает его без вступления (сообщения выше — "
                "оттуда). Проверку чата (кнопка, бот-капча) нужно проходить, только если хочешь писать в этом "
                "чате с аккаунта; на чтение это не влияет.")
    if hint:
        lines.append("Что делать: " + escape(hint))
    lines.append("Это текстовый снимок: у аккаунта нет экрана, а сообщения и кнопки взяты из самого чата.")
    return "\n".join(lines)[:3900]


def reserve_join(memory, account, limit):
    """Общий лимит попыток по ссылке и по имени за скользящие 24 часа."""
    if not limit or not account or memory is None:
        return True
    key = f"join:attempts:{account}"
    now = time.time()
    attempts = [t for t in json.loads(memory.bot_state_get(key) or "[]") if t > now - 86400]
    if len(attempts) >= limit:
        return False
    memory.bot_state_set(key, json.dumps(attempts + [now]))
    return True


async def resolve_targets(client, targets: list[str], paced: Paced,
                          auto_join: bool = False,
                          max_joins: int = MAX_JOINS_PER_PASS,
                          report: dict | None = None,
                          memory=None, account: str = "",
                          time_budget: float | None = None, daily_joins: int = 0) -> dict[str, object]:
    """'@chat' / 'https://t.me/name' / 'https://t.me/+invite' / '-100…' -> entity.

    С auto_join аккаунт сам вступает в чаты, где его ещё нет: по ссылке-приглашению
    (ImportChatInvite) и в публичные каналы/группы (JoinChannelRequest). Если чат требует
    одобрения админа, подаётся заявка; повторно её не подают сутки (memory — любое хранилище
    с bot_state_get/bot_state_set, обычно база радара). Не больше max_joins вступлений за проход.
    Ошибки по одной цели не роняют остальные.

    report (необязательный словарь) получает по каждой цели итог для бота: report[цель] =
    (код, пояснение), код: ok · deferred · requested (заявка подана сейчас) · pending (заявка
    ждёт админа) · not_member · error. Так бот в /chats показывает, к какому чату аккаунт реально
    привязан, а к какому — нет и почему."""
    resolved: dict[str, object] = {}
    if report is None:
        report = {}
    # Отсечь до get_entity, включая пакетные запросы по известным ID.
    active = []
    for target in dict.fromkeys(t.strip() for t in targets if t.strip()):
        state = _join_state(memory, account, target)
        if state.get("code") == "gave_up":
            report[target] = ("gave_up", state.get("text", "попытки остановлены"))
        elif int(state.get("n") or 0) >= JOIN_REQUEST_LIMIT:
            report[target] = _give_up(memory, account, target)
        elif state.get("code") in ("missing", "ejected", "read_denied") and _memo_recent(memory, account, target):
            report[target] = ("error", state["text"])
        else:
            active.append(target)
    targets = active
    joins_done = 0
    started_at = time.monotonic()
    invite_flood = False          # Telegram посадил проверку приглашений на FloodWait: до конца прохода их не трогаем
    # Чаты, которые аккаунт уже разрешал в прошлых проходах: достаём по id пачками (один запрос на ~40 чатов), а не
    # поиском по имени/ссылке на каждый чат. Поиск идёт с паузой ~2 с на чат: 97 чатов съедали 200+ секунд и чтение
    # не начиналось; а проверка приглашений (CheckChatInvite) ещё и ловит FloodWait на 4 минуты.
    prefetched: dict[str, object] = {}
    known_ids: dict[str, int] = {}
    if memory is not None and account:
        ids_map = _known_chat_ids(memory, account)
        for raw in targets:
            t = raw.strip()
            if not t or t not in ids_map:
                continue
            recent_pre = _memo_recent(memory, account, t) if invite_hash(t) else None
            if recent_pre and recent_pre[0] != "joined":
                continue                        # по приглашению недавно был отказ/заявка: решает обычный путь
            known_ids[t] = ids_map[t]
        if known_ids:
            items: list = list(known_ids.items())
            # Достаём пачкой только те чаты, чей access_hash лежит в кэше сессии. Один незнакомый id роняет всю пачку
            # (Telethon лезет за ним в сеть и кончает ValueError) — и все чаты снова уходят в поиск по одному.
            # Включённый status=error полезен лишь при cache hit: так username, который сменился, не мешает
            # повторно достать уже известный чат по его Telegram-id.
            sess = getattr(client, "session", None)
            if sess is not None and callable(getattr(sess, "get_input_entity", None)):
                cached = []
                for t_, cid_ in items:
                    try:
                        cached.append((t_, sess.get_input_entity(cid_)))
                    except Exception:  # noqa: BLE001 - в кэше нет: обычный путь
                        continue
                items = cached
            for start in range(0, len(items), PREFETCH_BATCH):
                chunk = items[start:start + PREFETCH_BATCH]
                try:
                    batch = await call(lambda ids=[cid for _t, cid in chunk]: client.get_entity(ids), paced,
                                       label=f"get_entity({len(chunk)} чатов по id)", retries=1)
                except Exception as exc:  # noqa: BLE001 - не вышло пачкой: эти чаты разрешатся по одному
                    print(f"[i] чаты пачкой по id не нашлись ({type(exc).__name__}), ищем по одному", file=sys.stderr)
                    continue
                if isinstance(batch, (list, tuple)) and len(batch) == len(chunk):
                    for (t, _cid), item in zip(chunk, batch):
                        # Forbidden/Empty — чат закрыт или удалён: пусть разберёт обычный путь с понятной причиной
                        if type(item).__name__ in ("Channel", "Chat", "User"):
                            prefetched[t] = item
    # Порядок: сначала быстрые cache-hit по id (включая прежние ошибки с сохранённым id), затем новые и
    # отложенные, потом уже читавшиеся; ошибки без cache-hit — в самый конец, чтобы они не съедали время
    # подготовки каждый проход. Отложенные в следующий раз идут раньше «ok», поэтому очередь вращается.
    previous: dict[str, str] = {}
    if memory is not None and account:
        try:
            old = json.loads(memory.bot_state_get(f"account:{account}:chats") or "{}")
            previous = {str(i.get("target")): str(i.get("status")) for i in old.get("items", []) if isinstance(i, dict)}
        except Exception:  # noqa: BLE001
            previous = {}
    ordered = sorted((t.strip() for t in targets if t.strip()),
                     key=lambda t: 0 if t in prefetched else
                     (3 if previous.get(t) == "error" else (2 if previous.get(t) == "ok" else 1)))
    for target in ordered:
        if time_budget is not None and target not in prefetched and time.monotonic() - started_at > time_budget:
            report[target] = ("deferred", "разбор чата отложен: время подготовки прохода вышло, дойдёт в следующий проход")
            continue
        status: tuple[str, str] = ("ok", "")
        entity = prefetched.get(target)
        hash_pre = invite_hash(target) if auto_join else None
        if hash_pre and entity is None:
            recent_pre = _memo_recent(memory, account, target)
            if recent_pre and recent_pre[0] != "joined":
                report[target] = (recent_pre[0], recent_pre[1])      # исход уже известен: Telegram не дёргаем
                continue
            if invite_flood or (max_joins and joins_done >= max_joins):
                report[target] = ("deferred", "проверка приглашения отложена (ограничения Telegram и лимит "
                                              "вступлений за проход), дойдёт в следующий проход")
                continue
        caught = None
        if entity is None:
            try:
                entity = await call(lambda t=target: client.get_entity(t), paced, label=f"get_entity({target})")
            except Exception as exc:  # noqa: BLE001
                caught = exc
        if caught is not None:
            exc = caught
            hash_ = invite_hash(target)
            if isinstance(exc, FloodWaitTooLong):
                # не поломка чата: Telegram просит подождать. Снимок не шлём, остальные приглашения не дёргаем
                if hash_:
                    invite_flood = True
                report[target] = ("deferred", "Telegram просит подождать — проверим в следующий проход")
                print(f"[i] {target}: {exc}", file=sys.stderr)
                continue
            if hash_ and type(exc).__name__ in ("InviteHashExpiredError", "InviteHashInvalidError"):
                text = "ссылка-приглашение устарела или неверна: нужна новая"
                report[target] = _strike(memory, account, target, text, "missing")
                _note_failure(account, target, "resolve", type(exc).__name__, _error_detail(exc), hash_=hash_)
                print(f"[!] {target}: {type(exc).__name__}", file=sys.stderr)
                continue
            not_member = "not part of" in str(exc) or "Cannot get entity" in str(exc)
            if hash_ and not_member and auto_join:
                lost = _lost_membership(memory, account, target)
                if lost:
                    report[target] = lost
                    if lost[0] != "gave_up":
                        _note_failure(account, target, "flap", "NotMemberAfterJoin", REJOIN_TEXT, hash_=hash_)
                    continue
                recent = _memo_recent(memory, account, target)
                if recent:
                    report[target] = recent
                    continue
                if max_joins and joins_done >= max_joins:
                    print(f"[i] вступление в {target} отложено: за проход не больше {max_joins} "
                          f"вступлений (чтобы не злить Telegram), дойдёт в следующий проход",
                          file=sys.stderr)
                    report[target] = ("deferred", "вступление отложено (не больше "
                                                  f"{max_joins} за проход), дойдёт позже")
                    continue
                if not reserve_join(memory, account, daily_joins):
                    report[target] = ("deferred", "лимит попыток вступления за 24 ч")
                    continue
                joins_done += 1
                outcome: dict = {}
                entity = await _join_by_invite(client, target, hash_, paced, outcome)
                if entity is None:
                    code = outcome.get("code", "error")
                    text = outcome.get("text", "вступить не удалось")
                    if code == "pending":
                        n, text = _request_note(memory, account, target, text)
                        _memo_put(memory, account, target, "pending", text, requests=n)
                    else:
                        _memo_put(memory, account, target, code, text)
                    report[target] = ("requested" if code == "pending" else code, text)
                    if access_denied(outcome.get("kind"), outcome.get("detail", "")):
                        report[target] = _strike(memory, account, target, text)
                    if outcome.get("kind"):
                        _note_failure(account, target, "invite", outcome["kind"], outcome.get("detail", ""), hash_=hash_)
                    continue
                _memo_put(memory, account, target, "joined")
                status = ("ok", "вступил в этом проходе")
            else:
                print(f"[!] не смог разрешить {target}: {type(exc).__name__} {exc}", file=sys.stderr)
                if not_member and not hash_ and auto_join:
                    report[target] = _strike(memory, account, target, "нет доступа к чату", "missing")
                elif not_member:
                    report[target] = ("not_member", "аккаунт не состоит в чате"
                                      + (" (включи --auto-join или вступи вручную)" if hash_ else ""))
                else:
                    kind = type(exc).__name__
                    detail = " ".join(str(exc).split())[:120] if not hash_ else ""
                    note = f"не разрешился: {kind}" + (f" — {detail}" if detail else "")
                    report[target] = (_strike(memory, account, target, note, "missing")
                                      if access_denied(kind, str(exc)) else ("error", note))
                    _note_failure(account, target, "resolve", kind, _error_detail(exc), hash_=hash_)
                if hash_ and not_member:
                    print("    Это ссылка-приглашение, а аккаунт в чате не состоит. "
                          "Вступи вручную или запусти с --auto-join.", file=sys.stderr)
                else:
                    print("    проверь, что аккаунт подписан на этот чат и username верный", file=sys.stderr)
                continue
        else:
            # Чат разрешился, но аккаунт может в нём не состоять (публичный канал/группа).
            if auto_join and _needs_join(entity):
                recent = _memo_recent(memory, account, target)
                joined_before = _join_state(memory, account, target).get("code") == "joined"
                member = await is_member(client, entity, paced) if joined_before else False
                lost = _lost_membership(memory, account, target) if joined_before and member is False else None
                if lost:
                    status = lost
                    if lost[0] != "gave_up":
                        _note_failure(account, target, "flap", "NotMemberAfterJoin",
                                      "Telegram подтверждает, что аккаунт больше не участник", entity=entity)
                elif member is True:
                    _memo_put(memory, account, target, "joined", requests=0)
                    status = ("ok", "аккаунт участник (признак «вышел» в данных чата устарел)")
                elif joined_before and not recent and member is None:
                    status = ("deferred", "не удалось проверить членство, повторное вступление отложено")
                elif recent:
                    status = ("error", REJOIN_TEXT) if recent[0] == "joined" else (recent[0], recent[1])
                    if recent[0] == "joined":
                        proof = ("Telegram подтверждает: аккаунт не участник (GetParticipant); публичный чат при этом "
                                 "читается без вступления" if member is False
                                 else "Telegram не считает аккаунт участником сразу после вступления "
                                      "(проверить запросом GetParticipant не вышло)")
                        _note_failure(account, target, "flap", "NotMemberAfterJoin", proof, entity=entity)
                elif max_joins and joins_done >= max_joins:
                    status = ("deferred", f"вступление отложено (не больше {max_joins} за проход), дойдёт позже")
                elif not reserve_join(memory, account, daily_joins):
                    status = ("deferred", "лимит попыток вступления за 24 ч")
                else:
                    joins_done += 1
                    outcome = {}
                    joined = await _join_public(client, entity, target, paced, outcome)
                    code = outcome.get("code", "ok")
                    if code == "ok":
                        entity = joined or entity
                        _memo_put(memory, account, target, "joined")
                        status = ("ok", outcome.get("text") or "вступил в этом проходе")
                    elif code == "requested":
                        n, note = _request_note(memory, account, target, outcome.get("text", ""))
                        _memo_put(memory, account, target, "pending", note, requests=n)
                        status = (code, note)
                    else:
                        _memo_put(memory, account, target, code, outcome.get("text", ""))
                        status = (code, outcome.get("text", ""))
                        if access_denied(outcome.get("kind"), outcome.get("detail", "")):
                            status = _strike(memory, account, target, status[1])
                        if outcome.get("kind") and code in ("error", "deferred"):
                            _note_failure(account, target, "join", outcome["kind"], outcome.get("detail", ""), entity=entity)
                        if code == "deferred":
                            joins_done = max(joins_done, max_joins or joins_done)   # флуд: больше не вступаем
            elif auto_join and memory is not None:
                recent = _memo_recent(memory, account, target)  # заявку одобрили или вступили руками
                if not (recent and recent[0] == "joined"):      # «joined» не стираем: защита от цикла вступлений
                    if _join_state(memory, account, target).get("code") != "read_denied":
                        _memo_put(memory, account, target)
        if status[0] != "gave_up":
            resolved[target] = entity
        report[target] = status
        title = getattr(entity, "title", None) or getattr(entity, "username", target)
        print(f"[+] {target} -> «{title}» (id={getattr(entity, 'id', '?')})"
              + (f" — {status[1]}" if status[1] else ""), file=sys.stderr)
    for target in targets:
        if _memo_requests(memory, account, target) >= JOIN_REQUEST_LIMIT:
            if report.get(target, ("",))[0] != "gave_up":
                report[target] = _give_up(memory, account, target)
            resolved.pop(target, None)
            JOIN_FAILURES.pop((account, target), None)
    return resolved


async def _join_public(client, entity, target: str, paced: Paced, outcome: dict):
    """Вступление в публичный канал/группу (JoinChannelRequest). Итог — в outcome[code/text].

    code: ok · requested (подана заявка, нужно одобрение админа) · deferred (флуд, позже) · error."""
    from telethon.tl.functions.channels import JoinChannelRequest

    try:
        updates = await call(lambda: client(JoinChannelRequest(entity)), paced,
                             label=f"join({target})", retries=1)
        chats = getattr(updates, "chats", None) or []
        title = getattr(chats[0], "title", None) if chats else None
        print(f"[+] вступил: {target} -> «{title or getattr(entity, 'title', target)}»", file=sys.stderr)
        outcome.update(code="ok")
        return chats[0] if chats else entity
    except Exception as exc:  # noqa: BLE001
        kind = type(exc).__name__
        if kind == "UserAlreadyParticipantError":
            outcome.update(code="ok", text="аккаунт уже участник (данные Telegram были устаревшими)")
            return entity
        if kind == "InviteRequestSentError":
            outcome.update(code="requested", text="заявка на вступление подана, ждёт одобрения админа")
        elif kind in ("FloodWaitError", "FloodWaitTooLong", "FloodPremiumWaitError"):
            outcome.update(code="deferred", text="Telegram просит подождать перед вступлением, повторим позже")
        elif kind == "ChannelsTooMuchError":
            outcome.update(code="error", text="у аккаунта достигнут предел чатов (500): освободи место")
        elif kind in ("UserBannedInChannelError", "ChannelPrivateError", "ChannelBannedError"):
            outcome.update(code="error", text=f"аккаунту нельзя вступить в этот чат ({kind})")
        else:
            outcome.update(code="error", text=f"вступить не удалось: {kind}")
        outcome.update(kind=kind, detail=_error_detail(exc))
        print(f"[!] не удалось вступить в {target}: {kind} {exc}", file=sys.stderr)
    return None


async def _join_by_invite(client, target: str, hash_: str, paced: Paced,
                          outcome: dict | None = None):
    """Подписка по ссылке-приглашению (используется только при --auto-join).

    outcome (необязательно) получает code/text — чем кончилось, для /chats в боте."""
    if outcome is None:
        outcome = {}
    from telethon.errors import UserAlreadyParticipantError
    from telethon.tl.functions.messages import ImportChatInviteRequest

    try:
        updates = await call(lambda: client(ImportChatInviteRequest(hash_)), paced,
                             label=f"join({target})", retries=1)
        chat = getattr(updates, "chats", [None])[0]
        print(f"[+] подписался по приглашению: {target} -> «{getattr(chat, 'title', target)}»",
              file=sys.stderr)
        return chat
    except UserAlreadyParticipantError:
        outcome.update(code="error", text="аккаунт уже участник, но чат не разрешился — следующий проход")
        print(f"[i] {target}: аккаунт уже участник, но entity не разрешился — "
              "запусти ещё раз, обычно помогает со второго раза.", file=sys.stderr)
    except Exception as exc:  # noqa: BLE001
        kind = type(exc).__name__
        if kind == "InviteRequestSentError":
            outcome.update(code="pending", text="заявка на вступление отправлена, ждёт одобрения админа")
        else:
            outcome.update(code="error", text=f"вступить не удалось: {kind}")
        if kind != "InviteRequestSentError":
            outcome.update(kind=kind, detail=_error_detail(exc))
        print(f"[!] не удалось вступить по {target}: {kind} {exc}", file=sys.stderr)
    return None


def peer_id(entity) -> int | None:
    """id чата в том виде, в каком его присылает Telegram в событиях.

    Важно: у каналов и супергрупп `entity.id` положительный (1665760449), а в апдейтах
    приходит «маркированный» id — с префиксом -100 (-1001665760449). Именно из-за этой
    разницы живой режим раньше не сопоставлял сообщения с источниками из конфига.
    """
    if entity is None:
        return None
    try:
        from telethon import utils
        return utils.get_peer_id(entity)
    except Exception:  # noqa: BLE001
        value = getattr(entity, "id", None)
        return int(value) if value is not None else None


def message_link(chat_username: str | None, chat_id: int | None, msg_id: int,
                 topic_id: int | None = None) -> str:
    """Ссылка на сообщение: для публичных чатов — /username/id, для приватных — /c/id/id.

    Для форума с темами добавляется id темы: /username/тема/id (/c/id/тема/id); у первого сообщения темы
    (id совпадает с темой) ссылка остаётся короткой."""
    thread = f"{topic_id}/" if topic_id and int(topic_id) != int(msg_id) else ""
    if chat_username:
        return f"https://t.me/{chat_username}/{thread}{msg_id}"
    if chat_id:
        internal = str(chat_id)
        if internal.startswith("-100"):
            internal = internal[4:]
        elif internal.startswith("-"):
            internal = internal[1:]
        return f"https://t.me/c/{internal}/{thread}{msg_id}"
    return ""


def topic_of(message) -> int | None:
    """id темы форума у сообщения (None для обычных чатов).

    В Telethon 1.45 у Message нет готового topic_id: берём reply_to.reply_to_top_id,
    а для самого первого сообщения темы — reply_to_msg_id при forum_topic=True.
    """
    header = getattr(message, "reply_to", None)
    top = getattr(header, "reply_to_top_id", None)
    if top:
        return int(top)
    if getattr(header, "forum_topic", False):
        rid = getattr(header, "reply_to_msg_id", None)
        if rid:
            return int(rid)
    top = getattr(message, "reply_to_top_id", None)
    return int(top) if top else None


def topic_title_of(message) -> str | None:
    """Название темы, если это служебное сообщение о её создании (MessageActionTopicCreate)."""
    action = getattr(message, "action", None)
    title = getattr(action, "title", None)
    return str(title) if title else None


async def collect_topics(client, entity, paced, limit: int = 300) -> list[tuple[int, str, int]]:
    """Темы форум-чата: [(id темы, название, сообщений в выборке)].

    В Telethon 1.45 нет GetForumTopics, поэтому идём по последним сообщениям: имена дают
    служебные сообщения о создании темы, остальные темы видны по reply_to_top_id.
    """
    messages = await call(lambda: client.get_messages(entity, limit=limit), paced,
                          label=f"get_messages(topics:{getattr(entity, 'title', entity)})")
    titles: dict[int, str] = {}
    counts: dict[int, int] = {}
    order: list[int] = []
    for message in messages or []:
        topic_id = topic_of(message)
        if topic_id is None:
            continue
        if topic_id not in counts:
            counts[topic_id] = 0
            order.append(topic_id)
        counts[topic_id] += 1
        title = topic_title_of(message)
        if title and topic_id not in titles:
            titles[topic_id] = title
    result = [(topic_id, titles.get(topic_id, f"тема {topic_id}"), counts[topic_id]) for topic_id in order]
    result.sort(key=lambda row: (-row[2], row[0]))
    return result


def hidden_author_reason(message) -> str | None:
    """Почему автора исходного сообщения нельзя открыть в Telegram («hidden by user»).

    Как это выглядит в данных: сообщение переслано от пользователя, который скрыл профиль,
    и Telegram отдаёт только имя (from_name) без идентификатора (from_id). В веб-клиенте у такого
    имени нет peer-id (data-peer-id="0") и стоит класс hidden-profile, а по нажатию видно
    «Hidden by user»: написать человеку нельзя, поэтому для радара такие объявления бесполезны.

    Возвращает текст причины (для лога) либо None, если автор в порядке.
    """
    if hasattr(message, "fwd_from"):
        fwd = message.fwd_from
    else:
        fwd = getattr(message, "forward", None)
        fwd = getattr(fwd, "fwd_from", fwd) if fwd is not None else None
    if fwd is None:
        return None

    from_id = getattr(fwd, "from_id", None)
    from_name = getattr(fwd, "from_name", None)
    if from_id is None and from_name:
        imported = " (импортировано из другого мессенджера)" if getattr(fwd, "imported", None) else ""
        return (f"переслано от скрытого пользователя «{from_name}»{imported}: "
                "профиль закрыт, написать автору нельзя")

    saved_id = getattr(fwd, "saved_from_id", None)
    saved_name = getattr(fwd, "saved_from_name", None)
    if saved_id is None and saved_name:
        return f"переслано из скрытого источника «{saved_name}»: автор недоступен"
    return None


def format_hit(hit: dict, explain: bool = False) -> str:
    """Текст уведомления (plain text, годится и для консоли, и для файла)."""
    when = hit.get("date") or ""
    try:
        when = datetime.fromisoformat(when).astimezone(timezone.utc).strftime("%d.%m %H:%M UTC")
    except Exception:  # noqa: BLE001
        pass
    category = HEADERS.get(hit.get("category", "any"), HEADERS["any"])
    intent = INTENTS.get(hit.get("intent", "any"), "")
    direction = hit.get("direction") or "?"
    chat_title = hit.get("chat_title") or hit.get("chat")
    topic_name = hit.get("topic_name")
    if topic_name:
        chat_title = f"{chat_title} · тема «{topic_name}»"
    text = " ".join((hit.get("text") or "").split())
    if len(text) > 400:
        text = text[:400] + "…"
    who = hit.get("account")
    lines = [
        f"{category} · {intent} · {direction}" + (f" · аккаунт {who}" if who else ""),
        f"{chat_title} · {when} · счёт {hit.get('score')}",
        "",
        text,
        "",
        hit.get("link", ""),
    ]
    if explain and hit.get("hits"):
        lines.append(f"(правила: {', '.join(hit['hits'])})")
    return "\n".join(line for line in lines if line != "")


# ------------------------------------------------------------------ уведомления

async def notify_console(hit: dict, explain: bool = False) -> None:
    print("\n" + "─" * 72)
    print(format_hit(hit, explain))
    sys.stdout.flush()


async def notify_file(hit: dict, path: str) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(f"{datetime.now(timezone.utc).isoformat(timespec='seconds')}\t{format_hit(hit)}\n{'=' * 72}\n")


BOT_TOKEN_HINT = (
    "Проверь TG_BOT_TOKEN: он копируется целиком из @BotFather (Мой бот → API Token), "
    "вид 123456789:AAExample... — без кавычек и пробелов. И TG_NOTIFY_CHAT: свой id (узнать "
    "у @userinfobot) или @канал; в ЛС бот сможет писать только после того, как ты нажал у него Start."
)


def bot_error_text(exc: Exception) -> tuple[str, bool]:
    """Читаемый текст ошибки Bot API. Второе значение — фатальная ли (токен/доступ): повторять нет смысла."""
    import urllib.error

    if isinstance(exc, urllib.error.HTTPError):
        if exc.code in (401, 403):
            return (f"HTTP {exc.code} Unauthorized — Telegram не принял токен бота "
                    f"(скопирован не полностью, не тот или бот удалён)", True)
        return (f"HTTP {exc.code} {getattr(exc, 'reason', '')}".strip(), False)
    return (f"{type(exc).__name__}: {exc}", False)


async def bot_get_me(token: str) -> tuple[bool, str]:
    """Проверка токена бота без отправки сообщения: getMe. Возвращает (ок?, что ответил Telegram)."""
    import json as _json
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen(f"https://api.telegram.org/bot{token}/getMe", timeout=20) as response:
            data = _json.loads(response.read().decode())
    except urllib.error.HTTPError as exc:
        return False, bot_error_text(exc)[0]
    except Exception as exc:  # noqa: BLE001
        return False, f"сеть недоступна или заблокирован api.telegram.org ({type(exc).__name__}: {exc})"
    if data.get("ok"):
        bot = data.get("result", {})
        return True, f"бот @{bot.get('username')} (id={bot.get('id')})"
    return False, str(data.get("description") or data)


async def notify_telegram_bot(hit: dict, token: str, chat: str) -> tuple[str, bool]:
    """Уведомление через бота. Нужны TG_BOT_TOKEN и TG_NOTIFY_CHAT (создай бота у @BotFather).
    В тексте — та же ссылка на сообщение, но гиперссылкой.

    Возвращает ('', False) при успехе либо (текст ошибки, фатальная ли): при 401/403 повторять
    по каждому сообщению бессмысленно — вызывающий код выключает уведомления ботом до конца прогона.
    """
    import json as _json
    import urllib.request

    link = hit.get("link", "")
    text = format_hit(hit).replace(link, "").strip()
    if link:
        text += "\n\n<a href=\"" + link + "\">открыть сообщение ↗</a>"
    payload = _json.dumps({
        "chat_id": chat, "text": text[:4000], "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }).encode()
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage", data=payload,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            response.read()
    except Exception as exc:  # noqa: BLE001
        return bot_error_text(exc)
    return "", False


async def bot_send_text(token: str, chat: str, text: str, *,
                        preview: bool = False) -> tuple[str, bool]:
    """Простое сообщение ботом в произвольный чат: сводки прохода, падения, алерты.

    Отличается от notify_telegram_bot: там уведомление о КОНКРЕТНОЙ находке со ссылкой,
    здесь — служебный текст. Именно сюда должны приходить «как радар поработал» и «проход
    упал», а находки уходят пересылкой самого аккаунта (forward.to в sources.yaml).

    Возвращает ('', False) при успехе либо (текст ошибки, фатальная ли).
    """
    import json as _json
    import urllib.request

    payload = _json.dumps({
        "chat_id": chat, "text": text[:4000], "parse_mode": "HTML",
        "disable_web_page_preview": not preview,
    }).encode()
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage", data=payload,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            response.read()
    except Exception as exc:                                        # noqa: BLE001
        return bot_error_text(exc)
    return "", False


def build_notifier(mode: str, notify_file_path: str = "hits.log", explain: bool = False):
    """mode: console | file | bot | both | none

    Возвращает async-функцию notify(hit) -> bool: True — доставлено (или доставлять некуда),
    False — не доставлено, такое уведомление остаётся неотправленным и его можно догнать
    командой --resend-pending. При 401/403 (неверный токен бота) уведомления ботом
    выключаются на весь прогон — вместо потока одинаковых ошибок одно понятное сообщение.
    """
    token = os.getenv("TG_BOT_TOKEN")
    chat = os.getenv("TG_NOTIFY_CHAT")
    state = {"bot_ok": True, "told_missing": False, "told_fatal": False, "failures": 0}

    async def notify(hit: dict) -> bool:
        delivered = True
        if mode in ("console", "both"):
            await notify_console(hit, explain)
        if mode in ("file", "both"):
            await notify_file(hit, notify_file_path)
        if mode in ("bot", "both") and mode != "none":
            if not (token and chat):
                delivered = False
                if not state["told_missing"]:
                    state["told_missing"] = True
                    print("[!] TG_BOT_TOKEN / TG_NOTIFY_CHAT не заданы — уведомления ботом пропускаю "
                          "(находки всё равно уходят пересылкой). Подсказки: --test-notify", file=sys.stderr)
            elif state["bot_ok"]:
                error, fatal = await notify_telegram_bot(hit, token, chat)
                if error:
                    delivered = False
                    state["failures"] += 1
                    if fatal:
                        state["bot_ok"] = False
                        if not state["told_fatal"]:
                            state["told_fatal"] = True
                            print(f"[!] Уведомления ботом выключены до конца прогона: {error}", file=sys.stderr)
                            print(f"    {BOT_TOKEN_HINT}", file=sys.stderr)
                            print("    Сами находки не теряются: они уходят пересылкой, а уведомления "
                                  "остаются неотправленными — догнать можно так: "
                                  "start.bat --resend-pending 50 --notify bot", file=sys.stderr)
                    else:
                        print(f"[!] уведомление боту не ушло: {error}", file=sys.stderr)
                else:
                    state["failures"] = 0
            else:
                # бот уже отключён (401 и подобное): уведомление считаем НЕдоставленным,
                # чтобы после исправления токена его можно было догнать через --resend-pending
                delivered = False
        return delivered

    notify.bot_state = state          # для диагностики и тестов
    return notify


# ---------------------------------------------------------------------------------------------
# Безопасность аккаунта: кто ещё в нём сидит, почему сеанс умер.
# Telegram НЕ говорит, кто и откуда завершил сеанс. Зато пока аккаунт жив, можно запросить список
# его сеансов (устройство, приложение, IP, страна, даты) и сообщения самого Telegram (777000:
# «Новый вход…»). Радар запоминает их; когда сеанс умирает — в бот уходит последний снимок.
# ---------------------------------------------------------------------------------------------

# Сбои входа, которые сессию НЕ убивают: серверы Telegram не ответили («RPCError -500: No workers running»,
# обрыв связи, таймаут). Повторяем вход, при неудаче — проход идёт без аккаунта и ничего не помечаем как «вышел».
TRANSIENT_LOGIN_KINDS = {"ServerError", "InternalServerError", "RpcCallFailError", "RpcMcgetFailError",
                         "TimeoutError", "TimedOutError", "ConnectionError", "ConnectionResetError",
                         "ConnectionRefusedError", "ConnectionAbortedError", "OSError", "IncompleteReadError"}

SESSION_ERROR_TEXT = {
    "AuthKeyUnregisteredError": "Telegram больше не признаёт ключ этой сессии: сеанс завершён (в Telegram → Настройки → "
                                "Устройства, кнопкой «выйти» или автоматически самим Telegram). Кто именно, Telegram не говорит.",
    "SessionRevokedError": "сеанс завершил сам владелец аккаунта (из другого устройства: «Завершить сеанс» или выход).",
    "SessionExpiredError": "сеанс закрыт Telegram как устаревший (долго не использовался или истёк срок).",
    "AuthKeyDuplicatedError": "один и тот же ключ использовали одновременно с двух разных IP — Telegram сам убил ключ. "
                              "Значит, где-то работала вторая копия этой сессии (компьютер, старый бот, чужой доступ).",
    "UserDeactivatedError": "аккаунт удалён или деактивирован.",
    "UserDeactivatedBanError": "аккаунт заблокирован Telegram (бан).",
    "PhoneNumberBannedError": "номер телефона заблокирован Telegram.",
    "SessionPasswordNeededError": "включён облачный пароль (2FA): сессии нужен пароль.",
    "SessionFileEmpty": "в файле сессии нет ключа входа: файл пустой или сохранён до окончания входа.",
    "SessionNotAuthorized": "ключ в файле есть, но вход в аккаунт не подтверждён (причину Telegram не назвал).",
}


def session_file_info(path) -> dict:
    """Что внутри файла сессии Telethon: есть ли ключ и его отпечаток (key_id, как в «Устройствах» — не секрет)."""
    import hashlib
    import sqlite3
    info = {"exists": False, "has_key": False, "key_id": "", "size": 0}
    file = Path(path)
    if not file.exists():
        return info
    info.update(exists=True, size=file.stat().st_size)
    try:
        conn = sqlite3.connect(f"file:{file}?mode=ro", uri=True)
        try:
            row = conn.execute("SELECT auth_key FROM sessions LIMIT 1").fetchone()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - не sqlite / другой формат
        return info
    key = bytes(row[0]) if row and row[0] else b""
    if key:
        info.update(has_key=True, key_id=hashlib.sha1(key).digest()[12:20][::-1].hex())
    return info


def _iso(value) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat(timespec="seconds")
    return ""


async def fetch_authorizations(client) -> list[dict]:
    """Все сеансы аккаунта (account.getAuthorizations): устройство, приложение, IP, страна, даты."""
    from telethon.tl.functions.account import GetAuthorizationsRequest
    result = await client(GetAuthorizationsRequest())
    items = []
    for auth in getattr(result, "authorizations", []) or []:
        items.append({
            "hash": str(getattr(auth, "hash", "")),
            "current": bool(getattr(auth, "current", False)),
            "device": str(getattr(auth, "device_model", "") or ""),
            "platform": str(getattr(auth, "platform", "") or ""),
            "system": str(getattr(auth, "system_version", "") or ""),
            "app": str(getattr(auth, "app_name", "") or ""),
            "app_version": str(getattr(auth, "app_version", "") or ""),
            "official": bool(getattr(auth, "official_app", False)),
            "ip": str(getattr(auth, "ip", "") or ""),
            "country": str(getattr(auth, "country", "") or ""),
            "region": str(getattr(auth, "region", "") or ""),
            "created": _iso(getattr(auth, "date_created", None)),
            "active": _iso(getattr(auth, "date_active", None)),
        })
    return items


def diff_authorizations(previous: list | None, now: list) -> tuple[list[dict], list[dict]]:
    """(появились, исчезли) по сравнению с прошлым снимком. Первый снимок — основа, тревоги нет."""
    if not previous:
        return [], []
    before = {item.get("hash"): item for item in previous if isinstance(item, dict)}
    after = {item.get("hash"): item for item in now}
    return ([item for key, item in after.items() if key not in before],
            [item for key, item in before.items() if key not in after])


def _local(iso: str) -> str:
    try:
        return datetime.fromisoformat(iso).astimezone().strftime("%d.%m %H:%M")
    except (TypeError, ValueError):
        return "?"


def format_auth(item: dict) -> str:
    """Один сеанс одной строкой: устройство · приложение · IP (страна) · вход · был активен."""
    device = " ".join(part for part in (item.get("device"), item.get("platform") and f"({item['platform']}"
                      + (f" {item['system']}" if item.get("system") else "") + ")") if part) or "устройство неизвестно"
    app = f"{item.get('app') or '?'} {item.get('app_version') or ''}".strip()
    place = ", ".join(part for part in (item.get("country"), item.get("region")) if part) or "место неизвестно"
    return (f"{device} · {app}{'' if item.get('official') else ' (неофициальное приложение)'} · "
            f"IP {item.get('ip') or '?'} ({place}) · вход {_local(item.get('created', ''))}, "
            f"активен {_local(item.get('active', ''))}" + (" · ЭТО РАДАР" if item.get("current") else ""))


def sessions_summary(items: list, reference: str | datetime | None = None, window_minutes: float = 60.0) -> dict:
    """Сводка по снимку сеансов: сколько там НЕ радара, сколько из них работали недавно, где они.

    reference — момент снимка (по умолчанию «сейчас»): активность считается от него, потому что
    снимок снимается раз в 30 минут и к моменту чтения уже слегка устарел."""
    if isinstance(reference, str):
        try:
            reference = datetime.fromisoformat(reference)
        except ValueError:
            reference = None
    if not isinstance(reference, datetime):
        reference = datetime.now(timezone.utc)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=timezone.utc)
    others = [i for i in items or [] if isinstance(i, dict) and not i.get("current")]
    recent, places = [], {}
    for item in others:
        try:
            active = datetime.fromisoformat(item.get("active") or "")
            if active.tzinfo is None:
                active = active.replace(tzinfo=timezone.utc)
            if (reference - active).total_seconds() <= window_minutes * 60:
                recent.append(item)
        except (TypeError, ValueError):
            pass
        place = ", ".join(p for p in (item.get("country"), item.get("region")) if p) or "место неизвестно"
        places[place] = places.get(place, 0) + 1
    newest = max((i.get("created") or "" for i in others), default="")
    return {"others": len(others), "recent": len(recent), "places": places, "newest_login": newest,
            "window": int(window_minutes)}


def format_sessions_summary(summary: dict) -> str:
    """Одна строка: «других сеансов 4, за последний час работали 1 · места: …»."""
    if not summary.get("others"):
        return "других сеансов нет — в аккаунте только радар"
    places = ", ".join(f"{place} ×{count}" if count > 1 else place for place, count in summary["places"].items())
    return (f"других сеансов {summary['others']}, за последний час работали {summary['recent']} · места: {places}"
            + (f" · последний вход {_local(summary['newest_login'])}" if summary.get("newest_login") else ""))


def reading_stalled(today: int, average: float, hour: int, min_average: float = 10.0, from_hour: int = 8) -> bool:
    """Аккаунт вошёл, но сегодня не прочитал ни одного нового сообщения, хотя обычно читает много.

    Пульс говорит только «аккаунт на связи» — он идёт и у аккаунта, который не может прочитать ни одного
    чата (новый аккаунт без членства, заморозка, отозванные права). Поэтому смотрим на прочитанное:
    ноль или несколько штук (до 2% обычного) к утру (после from_hour по местному времени) при среднем от
    min_average в день: аккаунт, у которого читается один чат из тридцати, тоже «на связи, но не читает»."""
    return float(today or 0) <= float(average or 0) * 0.02 and float(average or 0) >= min_average and int(hour) >= from_hour


def mask_login_code(text: str) -> str:
    """Код входа из сообщения Telegram прячем: в бот он попадать не должен."""
    return re.sub(r"(?<!\d)\d{5,6}(?!\d)|(?<=\d)-(?=\d)", lambda m: "•" * len(m.group(0)), text or "")


LOGIN_NOTICE_RE = re.compile(r"новый вход|new login|log ?in|login code|код для входа|код входа|вход в|устройств|device|"
                             r"ip[- ]адрес|ip address|завершен|terminated|сеанс", re.IGNORECASE)


async def fetch_login_notices(client, last_id: int = 0, limit: int = 8) -> tuple[list[dict], int]:
    """Сообщения самого Telegram (777000) про входы, новее last_id. Возвращает (сообщения, максимальный id)."""
    messages = await client.get_messages(777000, limit=limit)
    top = max([int(getattr(m, "id", 0) or 0) for m in messages] + [last_id])
    notices = []
    for message in sorted(messages, key=lambda m: m.id):
        text = getattr(message, "message", "") or ""
        if message.id > last_id and LOGIN_NOTICE_RE.search(text):
            notices.append({"id": int(message.id), "date": _iso(getattr(message, "date", None)),
                            "text": mask_login_code(text)[:600]})
    return notices, top
