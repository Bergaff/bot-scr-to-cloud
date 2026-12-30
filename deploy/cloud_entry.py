#!/usr/bin/env python3
"""
Точка входа радара в Cloudflare Containers (схема B: проход по расписанию).

Зачем этот файл. Контейнер Cloudflare — не обычный сервер: он просыпается по запросу
Worker'а, диск у него эфемерный, а входящих TCP-портов из интернета нет вовсе. Поэтому
радар здесь живёт так:

    cron в Worker'е (каждые 10 минут)
        -> поднять/разбудить контейнер
        -> POST /run
             -> восстановить .session и hits.sqlite3 из R2
             -> monitor.py --once --catchup 0 --notify bot --mode B
             -> вернуть базу, сессии, metrics.csv и лог в R2
        -> контейнер засыпает через sleepAfter

Сам радар при этом не переписан: это обёртка, которая запускает `monitor.py` подпроцессом
и отвечает на несколько HTTP-запросов (их дёргает Worker, наружу они не торчат).

Эндпоинты:
    GET  /healthz, /ping  готовность (без пароля — сюда смотрит pingEndpoint при старте)
    POST /run             один проход радара (восстановить -> пройти -> сохранить)
    GET  /status          итог последнего прохода в JSON
    GET  /usage           расход и вердикт «A или B» текстом (как /usage у бота)
    GET  /metrics.csv     файл срезов расхода
    GET  /log             лог последнего прохода
    GET  /                короткая справка (без пароля, без данных)

Пароль: если задан RADAR_TOKEN, все эндпоинты кроме /healthz, /ping и / требуют заголовок
`x-radar-token` (или `?token=`). Worker передаёт тот же токен, что лежит у него в секретах.
"""
from __future__ import annotations

import hmac
import json
import os
import re
import copy
import shlex
import signal
import shutil
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from r2_state import (KEY_DB, KEY_METRICS, R2Client, R2Error, checkpoint_db,  # noqa: E402
                      download_db, missing_sessions, restore_state, save_state, session_key)
import session_sync  # noqa: E402

# БЕЗ «--catchup 0»: флаг перекрывает catchup у каждого чата, а в разовом проходе
# (--once) другого чтения нет — радар прочитал бы ноль сообщений и промолчал.
DEFAULT_ARGS = "--once --notify bot --mode B"
DEFAULT_PORT = 8080
DEFAULT_TIMEOUT = 540.0          # 9 минут: проход должен успеть до следующего cron (10 минут)
LOG_NAME = "last-run.log"
SUMMARY_MARKERS = ("ИТОГ", "переслано", "найдено", "прочитано", "[+]", "[!]", "FloodWait")


def env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on", "да")


def _decode(chunk) -> str:
    """Кусок вывода подпроцесса в строку: на таймауте приходят bytes, а stdout бывает None.

    Именно из-за этого лог оборванного прохода раньше был пустым: проверка
    `isinstance(exc.stdout, str)` не проходила, и всё, что радар успел напечатать,
    выбрасывалось — вместо него писалось «проход не завершился за N с».
    """
    if not chunk:
        return ""
    if isinstance(chunk, bytes):
        return chunk.decode("utf-8", "replace")
    return str(chunk)


# Что НЕльзя передать в разовом запуске: долгоиграющие и меняющие состояние режимы.
# Облачный контейнер живёт один проход, поэтому панель, демон и вход по QR здесь бессмысленны,
# а --catchup 0 ломает схему B (догон — единственный читатель чатов), см. preflight().
FORBIDDEN_RUN_FLAGS = ("--bot-panel", "--panel-only", "--login", "--login-qr", "--daemon")
FORBIDDEN_RUN_VALUES = (("--catchup", "0"),)


def allowed_run_args(args: str) -> tuple[bool, str]:
    """Можно ли запустить проход с такими аргументами. (да/нет, причина отказа)."""
    try:
        tokens = shlex.split(args or "")
    except ValueError as exc:
        return False, f"не разобрал аргументы: {exc}"
    if len(tokens) > 20:
        return False, "слишком много аргументов"
    for flag in FORBIDDEN_RUN_FLAGS:
        if flag in tokens:
            return False, f"{flag} в облаке запускать нельзя: контейнер живёт один проход"
    for flag, value in FORBIDDEN_RUN_VALUES:
        if flag in tokens:
            rest = tokens[tokens.index(flag) + 1:]
            if rest and rest[0] == value:
                return False, (f"{flag} {value} отключит догон, а в схеме B он единственный "
                               f"читатель чатов: проход будет всегда читать ноль")
    return True, ""


def skip_if_recent(last: dict, min_gap: str, now: datetime | None = None) -> float | None:
    """Сколько минут назад закончился последний проход, если это меньше min_gap (тогда запасной запуск не нужен).
    None — запускать: параметр не задан/кривой, проходов ещё не было или они давно."""
    try:
        gap = float(min_gap)
        finished = datetime.fromisoformat(str((last or {}).get("finished_at")))
    except (TypeError, ValueError):
        return None
    if gap <= 0 or last.get("ok") is False:
        return None
    if finished.tzinfo is None:
        finished = finished.replace(tzinfo=timezone.utc)
    age = ((now or datetime.now(timezone.utc)) - finished).total_seconds() / 60
    return age if 0 <= age < gap else None


class RadarRunner:
    """Один проход радара: состояние из R2 -> monitor.py -> состояние обратно в R2."""

    def __init__(self, workdir: str | Path = ".", client: R2Client | None = None,
                 args: str = DEFAULT_ARGS, python: str | None = None,
                 timeout: float = DEFAULT_TIMEOUT, sessions: tuple[str, ...] = ("monitor_session",),
                 db_name: str = "hits.sqlite3", metrics_name: str = "metrics.csv",
                 session_urls: dict | None = None, fetcher=None,
                 session_folder: str = "", session_files: dict | None = None, api_key: str = "",
                 env: dict | None = None,
                 runner=subprocess.run, log=print):
        self.workdir = Path(workdir).resolve()
        self.client = client
        self.args = str(args or DEFAULT_ARGS)
        self.python = python or sys.executable or "python3"
        self.timeout = float(timeout or DEFAULT_TIMEOUT)
        self.sessions = tuple(sessions or ("monitor_session",))
        self.db_name = db_name
        self.metrics_name = metrics_name
        self.session_urls = dict(session_urls or {})
        self.session_folder = str(session_folder or "").strip()
        self.session_files = dict(session_files or {})
        self.api_key = str(api_key or "").strip()
        self.env = dict(env) if env else None      # чтобы подобрать ссылки для аккаунтов, найденных в конфиге
        self._fetcher = fetcher or session_sync.fetch
        self._runner = runner
        self._log = log
        self.lock = threading.Lock()
        self.log_path = self.workdir / "logs" / LOG_NAME
        self.last: dict = {"ok": None, "finished_at": None, "note": "проходов ещё не было"}
        self.started_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    # --- состояние

    def restore(self) -> dict:
        """Тянет .session, базу, metrics.csv и (если есть) sources.yaml из R2."""
        return restore_state(self.client, self.workdir, sessions=self.sessions,
                             db_name=self.db_name, metrics_name=self.metrics_name,
                             log=self._log)

    def save(self, with_log: bool = True) -> dict:
        """Возвращает в R2 базу (после WAL-чекпоинта), сессии, metrics.csv и лог."""
        return save_state(self.client, self.workdir, sessions=self.sessions,
                          db_name=self.db_name, metrics_name=self.metrics_name,
                          log_file=str(self.log_path) if with_log and self.log_path.exists() else None,
                          log=self._log)

    def discover_sessions(self, restored: dict) -> list[str]:
        """Аккаунты из секции accounts в sources.yaml, которых нет в списке сессий: добавить в работу.

        Чтобы завести ещё один аккаунт, не надо трогать TG_SESSION: достаточно записи в accounts
        (и файла сессии в R2 либо ссылки на Диске). Файл из R2 подтягивается здесь же."""
        try:
            wanted = list(dict.fromkeys(session_sync.account_sessions(self.workdir).values()))
        except Exception:                                # noqa: BLE001
            return []
        extra = [name for name in wanted if name and name not in self.sessions]
        for name in extra:
            self.sessions = self.sessions + (name,)
            if self.client is not None:
                try:
                    status = self.client.download(session_key(name), self.workdir / f"{name}.session")
                except Exception as exc:                 # noqa: BLE001
                    status = f"error:{type(exc).__name__}"
            else:
                status = "missing"
            restored.setdefault("sessions", {})[name] = status
            self._log(f"[i] аккаунт из конфига: сессия {name}: {status}")
        if extra and self.env is not None:
            self.session_urls = session_sync.sources_from_env(self.env, self.sessions)
        return extra

    def sync_sessions(self) -> dict:
        """Новые версии сессий по ссылкам (Google Диск): после R2, до проверки «файл есть».

        Результат кладём рядом файлом session_sync.json: монитор перенесёт его в базу, и бот
        покажет в /accounts, когда и какая версия сессии подгружена. Сбой Диска радар не роняет.
        """
        stale = self.workdir / session_sync.REPORT_NAME
        if not self.session_urls and not self.session_folder:
            if stale.exists():
                stale.unlink()
            return {}
        try:
            report = session_sync.sync_sessions(self.client, self.workdir, self.sessions,
                                                self.session_urls, fetcher=self._fetcher,
                                                log=self._log, folder=self.session_folder,
                                                files=self.session_files, api_key=self.api_key)
        except Exception as exc:                       # noqa: BLE001
            self._log(f"[!] подгрузка сессий по ссылкам не удалась: {type(exc).__name__}: {exc}")
            report = {name: {"status": "error", "detail": f"{type(exc).__name__}"}
                      for name in (self.sessions if self.session_folder else self.session_urls)}
        session_sync.write_report(self.workdir, report)
        return report

    def missing_session_files(self) -> list[str]:
        """Каких файлов сессии нет на диске — с ними запускать радар нельзя."""
        return [name for name in self.sessions
                if not (self.workdir / f"{name}.session").exists()]

    # --- проход

    def command(self) -> list[str]:
        return [self.python, "monitor.py", *shlex.split(self.args)]

    LAST_PASS_KEY = "state/last_pass.json"

    def remember_pass(self, result: dict) -> None:
        """Время последнего прохода — в R2: контейнер засыпает после прохода, память `last` пропадает, а запасной
        cron без этой метки запускал бы второй полный проход на каждом тике."""
        if self.client is None or not result.get("finished_at"):
            return
        try:
            self.client.put_object(self.LAST_PASS_KEY, json.dumps({"finished_at": result["finished_at"], "ok": result.get("ok")}).encode(),
                                   "application/json")
        except Exception as exc:                        # noqa: BLE001 - метка не должна ронять проход
            self._log(f"[!] метку последнего прохода в R2 записать не вышло: {type(exc).__name__}: {exc}")

    def last_pass_info(self) -> dict:
        """Итог последнего прохода: из памяти, а после сна контейнера — по метке из R2."""
        if (self.last or {}).get("finished_at") or self.client is None:
            return self.last
        try:
            raw = self.client.get_object(self.LAST_PASS_KEY)
            data = json.loads(raw.decode("utf-8")) if raw else {}
            if isinstance(data, dict) and data.get("finished_at"):
                return {"finished_at": data["finished_at"], "ok": data.get("ok")}
        except Exception:                               # noqa: BLE001 - нет метки: считаем, что проходов не было
            pass
        return self.last

    def run_pass(self) -> dict:
        """Полный цикл прохода. Повторный вызов во время прохода — отказ (409 снаружи)."""
        if not self.lock.acquire(blocking=False):
            return dict(self.last, ok=False, busy=True,
                        error="проход уже идёт — дождись окончания")
        started = time.time()
        try:
            result = self._run_pass_locked(started)
        except Exception as exc:                       # noqa: BLE001 - контейнер должен жить
            result = {
                "ok": False, "error": f"{type(exc).__name__}: {exc}", "started_at": self.started_at,
                "seconds": round(time.time() - started, 1),
                "hint": "смотри /log и логи контейнера в дашборде Cloudflare",
            }
        finally:
            self._memory("конец прохода")
            self.lock.release()      # без этого второй проход в том же контейнере не запустился бы
        result["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self.last = result
        self.remember_pass(result)
        return result

    def _memory(self, stage):
        try:
            used = int(Path("/sys/fs/cgroup/memory.current").read_text())
            self._log(f"[ram] {stage}: {used / 1048576:.1f} MiB")
        except (OSError, ValueError):
            pass

    def _run_pass_locked(self, started: float) -> dict:
        self._memory("до R2")
        restored = self.restore()
        self._memory("после R2")
        self.discover_sessions(restored)
        synced = self.sync_sessions()
        if synced:
            restored = dict(restored, session_sync={n: v.get("status") for n, v in synced.items()})
        missing = self.missing_session_files()
        # Часть аккаунтов без файла сессии — не повод останавливать остальные: монитор пропустит их
        # сам и пришлёт в бот, чего не хватает. Стоим только когда нет НИ ОДНОЙ сессии.
        if missing and len(missing) < len(self.sessions):
            self._log(f"[!] нет файла сессии: {', '.join(missing)} — эти аккаунты пропущены, остальные работают")
            restored = dict(restored, missing_sessions=list(missing))
            missing = []
        if missing:
            names = ", ".join(missing)
            return {
                "ok": False, "restored": restored, "seconds": round(time.time() - started, 1),
                "error": f"нет файла сессии: {names}",
                "hint": ("Проще всего: положи файл сессии на Google Диск (доступ «у кого есть "
                         f"ссылка») и задай секрет SESSION_URL_{session_sync.norm_name(missing[0])} "
                         "со ссылкой (или SESSION_DRIVE_URL — ссылка на папку) — радар заберёт его сам (DEPLOY.md). Либо войди в Telegram на "
                         "своей машине (start.bat --login) и загрузи файл в R2, например:\n  npx wrangler r2 object put "
                         f"<бакет>/sessions/{missing[0]}.session --file {missing[0]}.session "
                         "--remote\nБез сессии радар начал бы спрашивать телефон и код, а ввода "
                         "в контейнере нет."),
            }
        command = self.command()
        self._log(f"[i] запуск: {' '.join(command)}")
        try:
            completed = self._runner(command, cwd=str(self.workdir), capture_output=True,
                                     text=True, timeout=self.timeout, env=self.environment())
        except subprocess.TimeoutExpired as exc:
            # Важно не потерять то, что радар успел напечатать: при text=True обёртка
            # subprocess на таймауте отдаёт куски как bytes (и stdout может быть None),
            # поэтому строку собираем вручную. Без этого лог после таймаута пустой —
            # и непонятно, на каком чате проход встал.
            text = _decode(exc.stdout) + _decode(exc.stderr)
            tail = text.strip().splitlines()[-40:]
            body = "\n".join(tail) if tail else f"проход не завершился за {self.timeout:g} с"
            self._write_log(body + f"\n[!] оборван по таймауту {self.timeout:g} с — что не "
                                   f"успело, дойдёт в следующий проход (порядок чатов "
                                   f"случайный, поэтому не застаиваются)")
            # Процесс убит, но всё, что он успел сделать, уже лежит в базе (sqlite пишет
            # построчно и переживает kill). Это обязательно вернуть в R2: иначе следующий
            # проход начнёт со старой базы и заново прочтёт те же чаты, заново перешлёт те же
            # находки и заново возьмёт ту же очередь — и так по кругу, пока таймаут повторяется.
            saved = self.save()
            return {"ok": False, "error": f"таймаут прохода ({self.timeout:g} с)",
                    "timeout": True, "saved": saved,
                    "seconds": round(time.time() - started, 1), "restored": restored,
                    "hint": "уменьши число чатов или увеличь RADAR_TIMEOUT; лог сохранён",
                    "log_tail": self.read_log(2000)}
        output = (completed.stdout or "") + (completed.stderr or "")
        self._write_log(output)
        self._memory("перед сохранением")
        saved = self.save()
        return {
            "ok": completed.returncode == 0,
            "exit_code": completed.returncode,
            "seconds": round(time.time() - started, 1),
            "command": " ".join(command),
            "restored": restored, "saved": saved,
            "summary": summarize(output),
            "log_tail": output[-3000:],
        }

    def environment(self) -> dict:
        env = dict(os.environ)
        env["PYTHONUNBUFFERED"] = "1"
        env.setdefault("TZ", "MSK-3")        # Москва (UTC+3, без перевода часов); POSIX-запись не требует tzdata
        return env

    def _write_log(self, text: str) -> None:
        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
            self.log_path.write_text(f"# {stamp}\n{text}", encoding="utf-8")
        except OSError as exc:
            self._log(f"[!] лог прохода не записан: {exc}")

    def read_log(self, tail: int = 20000) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8")[-int(tail):]
        except OSError:
            return ""

    # --- отчёты

    def sources_check(self, timeout: float = 300.0) -> str:
        """Диагностика чатов: monitor.py --check-sources внутри контейнера.

        Именно здесь, а не на своей машине: контейнер — тот самый единственный клиент на
        эти .session. Второй (локальный --check-sources при живом cron) отозвал бы ключ
        Telegram. --force нужен, чтобы проверка не спотыкалась о собственный свежий пульс
        радара в базе: параллельный проход здесь невозможен, их разводит замок run_pass.
        """
        command = [self.python, "monitor.py", "--check-sources", "--force",
                   "--db", self.db_name, "--config", "sources.yaml"]
        self._log(f"[i] диагностика чатов: {' '.join(command)}")
        try:
            completed = self._runner(command, cwd=str(self.workdir), capture_output=True,
                                     text=True, timeout=timeout, env=self.environment())
        except subprocess.TimeoutExpired as exc:
            text = ((exc.stdout or "") + (exc.stderr or "")) if isinstance(exc.stdout, str) else ""
            return (f"диагностика не уложилась в {timeout:g} с\n"
                    + (text or "попробуй ещё раз: контейнер мог прогреваться"))
        return ((completed.stdout or "") + (completed.stderr or "")).strip() or "вывода нет"

    def usage_text(self) -> str:
        """Тот же текст, что бот показывает на /usage (берётся из восстановленной базы)."""
        db_path = self.workdir / self.db_name
        if not db_path.exists():
            return ("Расход: базы hits.sqlite3 пока нет — ни одного прохода не сохранено.\n"
                    "Сделай POST /run, затем зайди сюда снова.")
        try:
            if str(self.workdir) not in sys.path:
                sys.path.insert(0, str(self.workdir))
            from bot_panel import BotPanel                     # noqa: PLC0415 - ленивый импорт
            from monitor import HitStore                       # noqa: PLC0415
            store = HitStore(str(db_path))
            try:
                panel = BotPanel(store, token="", chat_id="", accounts=[], mode="B",
                                 db_path=str(db_path))
                return panel.usage_text()
            finally:
                getattr(store.conn, "close", lambda: None)()   # контейнер живой: соединения не копим
        except Exception as exc:                               # noqa: BLE001
            return f"Не смог собрать /usage из базы: {type(exc).__name__}: {exc}"

    def status(self) -> dict:
        db_path = self.workdir / self.db_name
        size_mb = round(db_path.stat().st_size / 1048576.0, 2) if db_path.exists() else None
        if size_mb is None and self.client is not None:
            meta = self.client.head_object(KEY_DB) or {}
            if "content-length" in meta:
                size_mb = round(int(meta["content-length"]) / 1048576, 2)
        return {
            "service": "telegram-radar (схема B, Cloudflare Containers)",
            "container_started_at": self.started_at,
            "r2": "настроен" if self.client is not None else "НЕ настроен (состояние не сохранится!)",
            "db_mb": size_mb,
            "args": self.args,
            "last_run": self.last,
            "endpoints": ["/check", "/run (POST)", "/status", "/usage", "/metrics.csv", "/log",
                          "/sources-check", "/healthz"],
        }

    # --- проверка готовности без прохода

    def preflight(self, env: dict | None = None) -> dict:
        """Готов ли радар к проходу: секреты, доступ к R2, наличие сессии. БЕЗ запуска радара.

        Первый деплой почти всегда упирается в одно из трёх: не задан секрет, опечатка в ключе
        R2 или не загружена `.session`. Проход длится минуты и стоит денег, а ответ нужен сразу,
        поэтому проверка делается одним HEAD-запросом: GET /check.
        """
        env = os.environ if env is None else env
        problems: list[str] = []

        # Ключи приложения — ОДНА пара на любое число аккаунтов: это ключи приложения из
        # my.telegram.org, а не аккаунта, и monitor.py передаёт их каждому клиенту как есть
        # (int(TG_API_ID) и ровно 32 символа в TG_API_HASH). Список значений через запятую
        # падает в самом начале прохода — то есть после минут работы и денег, поэтому ловим
        # его здесь. Через запятую перечисляются только сессии: TG_SESSION/RADAR_SESSIONS.
        shared_hint = ("ключи приложения общие для всех аккаунтов, значение одно; аккаунты "
                       "перечисляются через запятую в TG_SESSION/RADAR_SESSIONS и в accounts: "
                       "в sources.yaml")
        api_id = (env.get("TG_API_ID") or "").strip()
        if not api_id:
            problems.append("не задан секрет TG_API_ID (без него Telethon не подключится к "
                            "Telegram): npx wrangler secret put TG_API_ID")
        elif any(sep in api_id for sep in ",; \n"):
            problems.append(f"TG_API_ID = {api_id!r} — похоже на несколько значений сразу: "
                            f"{shared_hint}. Нужно одно число (App api_id): "
                            f"npx wrangler secret put TG_API_ID")
        elif not api_id.isdigit():
            problems.append(f"TG_API_ID = {api_id!r} — не число: нужен App api_id из "
                            f"my.telegram.org → npx wrangler secret put TG_API_ID")

        api_hash = (env.get("TG_API_HASH") or "").strip()
        if not api_hash:
            problems.append("не задан секрет TG_API_HASH (без него Telethon не подключится к "
                            "Telegram): npx wrangler secret put TG_API_HASH")
        elif any(sep in api_hash for sep in ",; \n"):
            problems.append(f"TG_API_HASH = {api_hash!r} — похоже на несколько значений сразу: "
                            f"{shared_hint}. Нужен один App api_hash: "
                            f"npx wrangler secret put TG_API_HASH")
        elif len(api_hash) != 32:
            problems.append(f"TG_API_HASH = {len(api_hash)} символов вместо 32: скопируй App "
                            f"api_hash целиком из my.telegram.org → "
                            f"npx wrangler secret put TG_API_HASH")

        tokens = shlex.split(self.args)
        # Уведомления о находках (--notify bot) и служебные сообщения (--service-notify bot)
        # — разные каналы, но оба идут через бота в TG_NOTIFY_CHAT. Находки при этом
        # уходят ещё и пересылкой самого аккаунта получателю из sources.yaml (forward.to):
        # сводка «как радар поработал» и «проход упал» должна приходить хозяину, а не боту.
        def flag_value(name: str) -> str:
            """Значение флага в RADAR_ARGS: `--notify bot` -> 'bot'. Пусто, если флага нет."""
            if name not in tokens:
                return ""
            rest = tokens[tokens.index(name) + 1:]
            return rest[0] if rest and not rest[0].startswith("--") else ""

        notify_mode = flag_value("--notify")
        service_mode = flag_value("--service-notify")
        notify_bot = notify_mode in ("bot", "both")
        service_bot = service_mode == "bot"
        if notify_bot or service_bot:
            why = "«--notify bot»" if notify_bot else ""
            if service_bot:
                why = (why + " и " if why else "") + "«--service-notify bot»"
            for name in ("TG_BOT_TOKEN", "TG_NOTIFY_CHAT"):
                if not (env.get(name) or "").strip():
                    if notify_bot:
                        effect = ("находки не придут в Telegram" if name == "TG_BOT_TOKEN"
                                  else "уведомления о находках не дойдут")
                    else:
                        effect = ("служебные сообщения (сводка прохода, падения) не дойдут"
                                  if name == "TG_BOT_TOKEN"
                                  else "служебные сообщения не дойдут: некуда отправлять")
                    problems.append(f"в RADAR_ARGS есть {why}, но не задан секрет {name}. "
                                    f"Без него {effect}: npx wrangler secret put {name}")
            # TG_NOTIFY_CHAT — ОДИН адрес (твой чат с ботом), а не по аккаунту: находки всех
            # аккаунтов складываются в одну базу и уходят в одно место. Значение нигде не
            # делится по запятым, поэтому список означает «уведомления не дойдут» — причём
            # молча, уже после прохода. Отрицательный id допустим: это группа или канал.
            chat = (env.get("TG_NOTIFY_CHAT") or "").strip()
            if chat and not re.fullmatch(r"-?\d+", chat):
                problems.append(
                    f"TG_NOTIFY_CHAT = {chat!r} — нужен ОДИН числовой id твоего чата с ботом "
                    f"(вид 123456789; для группы/канала — отрицательный, вид -1001234567890, "
                    f"и бот должен быть участником). Через запятую перечисляются сессии в "
                    f"TG_SESSION, а получатель уведомлений один. Узнать id: @userinfobot, либо "
                    f"нажать «Старт» своему боту и посмотреть "
                    f"https://api.telegram.org/bot<TG_BOT_TOKEN>/getUpdates → "
                    f"npx wrangler secret put TG_NOTIFY_CHAT")

        # «--catchup 0» в схеме B означает «не читать ничего вообще»: флаг перекрывает
        # catchup у КАЖДОГО чата, а в разовом проходе (--once) другого чтения нет. Проход
        # при этом зелёный: чаты разрешены, 0 прочитано, 0 найдено. Ловим до прохода.
        if "--once" in tokens and "--catchup" in tokens:
            try:
                value = tokens[tokens.index("--catchup") + 1]
            except IndexError:
                value = ""
            if value.lstrip("-").isdigit() and int(value) == 0:
                problems.append(
                    "в RADAR_ARGS есть «--catchup 0»: в разовом проходе этот флаг перекрывает "
                    "catchup у каждого чата, и радар не прочитает ни одного сообщения (в логе "
                    "будет «чаты разрешены» и 0 прочитанных). Убери «--catchup 0» — тогда "
                    "работает catchup из sources.yaml (50-100 сообщений на чат), либо задай "
                    "число явно: --catchup 50")

        if self.client is None:
            problems.append("R2 не настроен: нужны R2_BUCKET, R2_ACCESS_KEY_ID, "
                            "R2_SECRET_ACCESS_KEY и R2_ACCOUNT_ID. Без R2 состояние пропадает "
                            "после сна контейнера (диск эфемерен), а сессия не скачается вовсе")
            r2: dict = {"ok": False, "bucket": "", "endpoint": "", "objects": {}}
        else:
            r2 = self._check_r2(self.sessions)
            problems.extend(r2.pop("problems"))

        ok = not problems
        return {
            "ok": ok,
            "verdict": ("радар готов к проходу" if ok
                        else "проход не запустится — сначала исправь пункты в «problems»"),
            "problems": problems,
            "r2": r2,
            "sessions": list(self.sessions),
            "sessions_on_disk": {name: ("есть" if (self.workdir / f"{name}.session").exists()
                                        else "нет") for name in self.sessions},
            "workdir": str(self.workdir),
            "args": self.args,
            "timeout_seconds": self.timeout,
            "next": "POST /run" if ok else problems[0],
            "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }

    def _check_r2(self, sessions: tuple[str, ...]) -> dict:
        """HEAD-запросы к R2: доступ к бакету и наличие сессии. Ничего не скачивает."""
        from urllib.error import URLError                        # noqa: PLC0415

        out: dict = {"bucket": self.client.bucket, "endpoint": self.client.endpoint,
                     "objects": {}, "problems": []}
        try:
            meta = self.client.head_object(KEY_DB)
            out["objects"][KEY_DB] = ("есть" if meta else
                                      "нет — нормально до первого прохода")
        except R2Error as exc:
            out["problems"].append(f"R2 отказал на проверке базы: {exc}")
        except (URLError, OSError) as exc:
            out["problems"].append(
                f"R2 недоступен ({type(exc).__name__}: {exc}). Чаще всего дело в R2_ACCOUNT_ID: "
                "по нему строится адрес https://<account_id>.r2.cloudflarestorage.com")

        for name in sessions:
            key = session_key(name)
            try:
                meta = self.client.head_object(key)
            except R2Error as exc:
                out["problems"].append(f"не удалось проверить {key}: {exc}")
                out["objects"][key] = "ошибка проверки"
                continue
            except (URLError, OSError) as exc:
                out["problems"].append(f"не удалось проверить {key}: {type(exc).__name__} {exc}")
                out["objects"][key] = "ошибка проверки"
                continue
            if meta is None:
                out["objects"][key] = "НЕТ"
                out["problems"].append(
                    f"нет файла сессии в R2 ({key}). Войди в Telegram на своей машине "
                    f"(start.bat --login) и загрузи файл: npx wrangler r2 object put "
                    f"{self.client.bucket}/{key} --file {name}.session --remote")
            else:
                size = meta.get("content-length") or "?"
                out["objects"][key] = f"есть ({size} байт)"
        return out


def summarize(text: str, limit: int = 14) -> list[str]:
    """Выжимка из лога прохода: только строки, которые человек реально читает."""
    picked: list[str] = []
    for line in (text or "").splitlines():
        stripped = line.strip()
        if stripped and any(marker in stripped for marker in SUMMARY_MARKERS):
            picked.append(stripped)
    return picked[-limit:]


class Handler(BaseHTTPRequestHandler):
    """HTTP-обвязка контейнера. Отвечает Worker'у, наружу не торчит."""

    runner: RadarRunner = None            # type: ignore[assignment]
    token: str = ""
    server_version = "radar-container/2"
    protocol_version = "HTTP/1.1"
    open_paths = ("/healthz", "/ping", "/")

    def log_message(self, fmt: str, *args) -> None:      # свой лог короче и без мусора
        sys.stderr.write(f"[http] {self.address_string()} {fmt % args}\n")

    # --- служебное

    def _send(self, status: int, body: str | bytes = b"", content_type: str = "text/plain; charset=utf-8") -> None:
        payload = body.encode("utf-8") if isinstance(body, str) else (body or b"")
        self.send_response(status)
        if status != 204:                       # у 204 тела нет, и Content-Length не положен
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if payload and status != 204:
            self.wfile.write(payload)

    def _authorized(self) -> bool:
        if not self.token:
            return True
        given = self.headers.get("x-radar-token") or ""
        if not given:
            from urllib.parse import parse_qs, urlparse
            given = (parse_qs(urlparse(self.path).query).get("token") or [""])[0]
        # compare_digest для строк не умеет не-ASCII, поэтому сравниваем байты:
        # иначе кириллический токен ронял бы любой запрос с TypeError
        return bool(given) and hmac.compare_digest(given.encode("utf-8"),
                                                   self.token.encode("utf-8"))

    def _path(self) -> str:
        from urllib.parse import urlparse
        return urlparse(self.path).path.rstrip("/") or "/"

    def _query(self) -> dict:
        from urllib.parse import parse_qs, urlparse
        return parse_qs(urlparse(self.path).query)

    def _guard(self) -> bool:
        """Проверяет пароль; при отказе сама отвечает 403 и возвращает False."""
        if self._authorized():
            return True
        self._send(403, "нужен токен: заголовок x-radar-token или ?token=...\n"
                        "(секрет RADAR_TOKEN задаётся в дашборде Worker'а)\n")
        return False

    # --- маршруты

    def do_GET(self) -> None:                              # noqa: N802 - имя из stdlib
        path = self._path()
        if path in ("/healthz", "/ping"):
            self._send(204)
            return
        if path == "/":
            self._send(200, INDEX_TEXT)
            return
        if not self._guard():
            return
        if path in ("/usage", "/metrics.csv", "/sources-check", "/status"):
            if not self.runner.lock.acquire(blocking=False):
                self._send(409, "проход уже идёт")
                return
            try:
                runner = self.runner
                if runner.client and not runner.last.get("finished_at"):
                    if path == "/metrics.csv":
                        runner.client.download(KEY_METRICS, runner.workdir / runner.metrics_name)
                    elif path == "/sources-check":
                        runner.restore()
                    elif path == "/usage":
                        download_db(runner.client, runner.workdir / runner.db_name)
                self._diagnostic(path)
            except (R2Error, OSError) as exc:
                self._send(502, f"Ошибка диагностики: {type(exc).__name__}")
            finally:
                self.runner.lock.release()
            return
        self._diagnostic(path)

    def _diagnostic(self, path):
        if path == "/status":
            self._send(200, json.dumps(self.runner.status(), ensure_ascii=False, indent=2),
                       "application/json; charset=utf-8")
        elif path == "/check":
            report = self.runner.preflight()
            # 200 — готов к проходу, 409 — есть что исправить (удобно проверять из скрипта)
            self._send(200 if report.get("ok") else 409,
                       json.dumps(report, ensure_ascii=False, indent=2),
                       "application/json; charset=utf-8")
        elif path == "/usage":
            self._send(200, self.runner.usage_text() + "\n")
        elif path == "/metrics.csv":
            target = self.runner.workdir / self.runner.metrics_name
            if target.exists():
                with target.open("rb") as stream:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/csv; charset=utf-8")
                    self.send_header("Content-Length", str(target.stat().st_size))
                    self.send_header("Cache-Control", "no-store")
                    self.end_headers()
                    shutil.copyfileobj(stream, self.wfile)
            else:
                self._send(404, "metrics.csv ещё нет: нужен хотя бы один проход (/run)\n")
        elif path == "/log":
            text = self.runner.read_log()
            self._send(200 if text else 404, text or "лога ещё нет\n")
        elif path == "/sources-check":
            self._send(200, self.runner.sources_check() + "\n")
        else:
            self._send(404, f"нет такого пути: {path}\n{INDEX_TEXT}")

    def do_POST(self) -> None:                             # noqa: N802 - имя из stdlib
        path = self._path()
        if not self._guard():
            return
        if path != "/run":
            self._send(404, f"POST бывает только на /run (получено {path})\n")
            return
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)                        # тело не используем, но прочитать надо
        if self.runner.lock.locked():
            self._send(409, json.dumps({"ok": False, "error": "проход уже идёт"},
                                       ensure_ascii=False), "application/json; charset=utf-8")
            return

        # Разовый запуск с другими аргументами: проверить доставку (--test-forward),
        # диагностику чатов или один проход втихую — не пересобирая контейнер.
        extra = self._query().get("args", [""])[0].strip()
        runner = self.runner
        # Запасной cron: не запускать проход, если свежий уже был (min_gap — минуты).
        gap = skip_if_recent(self.runner.last_pass_info(), self._query().get("min_gap", [""])[0])
        if gap is not None:
            self._send(200, json.dumps({"ok": True, "skipped": True, "last_finished_at": self.runner.last.get("finished_at"),
                                        "note": f"последний проход был {gap:.0f} мин назад — запасной запуск не нужен"},
                                       ensure_ascii=False), "application/json; charset=utf-8")
            return
        if extra:
            ok, why = allowed_run_args(extra)
            if not ok:
                self._send(400, json.dumps({"ok": False, "error": why}, ensure_ascii=False),
                           "application/json; charset=utf-8")
                return
            runner = copy.copy(self.runner)
            runner.args = extra
        result = runner.run_pass()
        if extra:
            result["args"] = extra
        self._send(200 if result.get("ok") else 500,
                   json.dumps(result, ensure_ascii=False, indent=2),
                   "application/json; charset=utf-8")


INDEX_TEXT = """Telegram-радар в Cloudflare Containers (схема B: проход по расписанию).

Контейнер поднимается по cron Worker'а, делает один проход по чатам и засыпает.
Состояние (.session и hits.sqlite3) живёт в R2: диск контейнера эфемерен.

Проверка и управление (нужен ?token=<RADAR_TOKEN>):
  GET  /check       — готов ли радар: секреты, доступ к R2, наличие .session (проход НЕ запускает)
  POST /run         — проход вне очереди
  GET  /status      — итог последнего прохода
  GET  /usage       — расход и вердикт «A подходит / рекомендую B»
  GET  /metrics.csv — срезы расхода (открывается в Excel)
  GET  /log         — лог последнего прохода
  GET  /sources-check — живая проверка чатов: что читается, куда надо вступить,
                      где прочитано 0 сообщений
Без пароля отвечает только /healthz.
"""


def token_warning(token: str) -> str:
    """Предупреждение про токен: HTTP-заголовки живут в latin-1, кириллица их сломает.

    Сам контейнер токен с кириллицей сравнит (мы сравниваем байты), а вот Worker передаёт
    его заголовком `x-radar-token` — и там не-ASCII не пройдёт. Поэтому предупреждаем заранее.
    """
    if not token:
        return ""
    try:
        str(token).encode("latin-1")
    except UnicodeEncodeError:
        return ("RADAR_TOKEN содержит не-ASCII символы: Worker передаёт токен HTTP-заголовком, "
                "а заголовки живут в latin-1 — запросы до контейнера не дойдут. Поставь токен "
                "из ASCII (буквы, цифры, дефис, подчёркивание).")
    return ""


def build_runner(env: dict | None = None) -> RadarRunner:
    """Сборка раннера из переменных окружения (их передаёт Worker при старте контейнера)."""
    env = os.environ if env is None else env
    client = None
    try:
        client = R2Client(bucket=env.get("R2_BUCKET", ""),
                          access_key_id=env.get("R2_ACCESS_KEY_ID", ""),
                          secret_access_key=env.get("R2_SECRET_ACCESS_KEY", ""),
                          account_id=env.get("R2_ACCOUNT_ID", ""),
                          endpoint=env.get("R2_ENDPOINT", ""))
    except ValueError:
        client = None
    sessions = tuple(part.strip() for part in
                     (env.get("RADAR_SESSIONS") or env.get("TG_SESSION") or "monitor_session"
                      ).split(",") if part.strip())
    return RadarRunner(
        workdir=env.get("RADAR_WORKDIR", "."), client=client,
        args=env.get("RADAR_ARGS", DEFAULT_ARGS), python=env.get("RADAR_PYTHON") or None,
        timeout=float(env.get("RADAR_TIMEOUT") or DEFAULT_TIMEOUT), sessions=sessions,
        db_name=env.get("RADAR_DB", "hits.sqlite3"),
        metrics_name=env.get("RADAR_METRICS_CSV", "metrics.csv"),
        session_urls=session_sync.sources_from_env(env, sessions),
        session_folder=env.get("SESSION_DRIVE_URL", ""),
        session_files=session_sync.file_names_from_env(env),
        api_key=env.get("GOOGLE_API_KEY", ""),
        env={k: v for k, v in env.items() if k.startswith(("SESSION_", "GOOGLE_"))},
    )


def serve(runner: RadarRunner, token: str = "", port: int = DEFAULT_PORT,
          host: str = "0.0.0.0",
          background: bool = True) -> ThreadingHTTPServer:
    """Поднимает HTTP-сервер.

    background=True — сервер крутится в потоке (так удобнее тестам);
    background=False — блокирующий serve_forever в текущем потоке (так работает контейнер).
    """
    Handler.runner = runner
    Handler.token = token or ""
    httpd = ThreadingHTTPServer((host, port), Handler)

    def stop(signum, _frame) -> None:
        runner._log(f"[i] сигнал {signum}: останавливаю контейнер")   # noqa: SLF001
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    for signal_name in ("SIGTERM", "SIGINT"):
        signal_number = getattr(signal, signal_name, None)
        if signal_number is not None:
            try:
                signal.signal(signal_number, stop)
            except (ValueError, OSError):
                pass                                    # не в главном потоке — пропускаем

    if background:
        threading.Thread(target=httpd.serve_forever, daemon=True, name="http").start()
        return httpd
    try:
        httpd.serve_forever(poll_interval=0.5)
    finally:
        httpd.server_close()
    return httpd


def main() -> int:
    runner = build_runner()
    port = int(os.getenv("RADAR_PORT") or DEFAULT_PORT)
    token = os.getenv("RADAR_TOKEN", "")
    print(f"[i] радар-контейнер: порт {port}, аргументы прохода «{runner.args}», "
          f"R2 {'настроен' if runner.client else 'НЕ настроен'}", file=sys.stderr)
    if runner.client is None:
        print("[!] R2 не настроен: после сна контейнера .session и база пропадут. "
              "Задай R2_BUCKET, R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY.",
              file=sys.stderr)
    if not token:
        print("[!] RADAR_TOKEN пустой: эндпоинты контейнера открыты для Worker'а без пароля "
              "(наружу они не торчат, но лучше задать токен)", file=sys.stderr)
    warning = token_warning(token)
    if warning:
        print(f"[!] {warning}", file=sys.stderr)
    try:
        serve(runner, token=token, port=port, background=False)
    except KeyboardInterrupt:
        print("[i] остановлено", file=sys.stderr)
    finally:
        if runner.client is not None:
            checkpoint_db(runner.workdir / runner.db_name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
