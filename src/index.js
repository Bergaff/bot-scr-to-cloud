/**
 * Worker-обёртка над радаром в Cloudflare Containers (схема B: проход по расписанию).
 *
 * Зачем два слоя. Сам радар — Python (Telethon, SQLite), а Workers исполняют только
 * JavaScript/TypeScript/WASM: Python там урезан до стандартной библиотеки, Telethon не
 * ставится. Поэтому Python живёт в контейнере (любой Docker-образ, linux/amd64), а Worker
 * — это входная точка и диспетчер жизни контейнера: budит его по cron, передаёт секреты,
 * проксирует проверки и не пускает посторонних.
 *
 * Как это работает:
 *   cron каждые 10 минут  ->  scheduled()
 *     -> поднять/разбудить контейнер и дождаться порта 8080
 *     -> POST http://localhost/run   (контейнер: R2 -> monitor.py --once -> R2)
 *     -> залогировать итог; wall-clock лимит cron-обработчика 15 минут, проход успевает
 *   HTTP (с токеном)     ->  /status /usage /metrics.csv /log /run
 *
 * Секреты и переменные задаются в дашборде Worker'а (Settings -> Variables & Secrets)
 * или через `npx wrangler secret put <ИМЯ>`; список — в DEPLOY.md.
 */
import { Container, getContainer } from '@cloudflare/containers';
import { guardedPass } from './schedule.js';

/** Один и тот же экземпляр контейнера на весь радар: состояние (сессия, база) одно. */
const CONTAINER_ID = 'radar-main';
const CONTAINER_PORT = 8080;
/** Запасной cron (должен совпадать с wrangler.jsonc) и «возраст» последнего прохода, после которого он запускает свой. */
const BACKUP_CRON = '5-55/10 * * * *';
const BACKUP_GAP_MIN = 8;
/** Сколько ждём готовности порта: холодный старт образа + импорт Telethon. */
const PORT_READY_TIMEOUT_MS = 60_000;

export class RadarContainer extends Container {
	defaultPort = CONTAINER_PORT;
	/**
	 * Контейнер засыпает после простоя. Ставим больше длительности прохода: фоновая работа
	 * внутри контейнера таймер простоя НЕ сбрасывает, только входящие запросы, поэтому
	 * короткий sleepAfter убил бы радар посреди прохода.
	 */
	sleepAfter = '15m';
	/** Без выхода в интернет радар не достучится ни до Telegram, ни до R2. */
	enableInternet = true;
	pingEndpoint = 'localhost/healthz';
	entrypoint = ['python', '-u', 'deploy/cloud_entry.py'];

	onStart() {
		console.log('[radar] контейнер стартовал');
	}

	onStop({ exitCode, reason }) {
		console.log(`[radar] контейнер остановлен: code=${exitCode} reason=${reason}`);
	}

	onError(error) {
		console.error('[radar] ошибка контейнера:', error?.message ?? error);
		throw error;
	}
}

/** Что передаём в контейнер: ключи Telegram, доступ к R2 и аргументы прохода. */
function containerEnv(env) {
	// Ссылки на файлы сессий (Google Диск): SESSION_URL_<ИМЯ_СЕССИИ> и общий SESSION_URLS.
	// В ссылке есть id файла, поэтому это секреты Worker'а; в логи не попадают.
	const sessionUrls = {};
	for (const key of Object.keys(env)) {
		if (key === 'SESSION_URLS' || key === 'SESSION_DRIVE_URL' || key === 'GOOGLE_API_KEY'
			|| key.startsWith('SESSION_URL_') || key.startsWith('SESSION_FILE_')) {
			sessionUrls[key] = String(env[key] ?? '');
		}
	}
	return {
		...sessionUrls,
		TG_API_ID: String(env.TG_API_ID ?? ''),
		TG_API_HASH: String(env.TG_API_HASH ?? ''),
		TG_BOT_TOKEN: String(env.TG_BOT_TOKEN ?? ''),
		TG_NOTIFY_CHAT: String(env.TG_NOTIFY_CHAT ?? ''),
		TG_SESSION: String(env.TG_SESSION ?? 'monitor_session'),
		R2_ACCOUNT_ID: String(env.R2_ACCOUNT_ID ?? ''),
		R2_BUCKET: String(env.R2_BUCKET ?? 'radar-state'),
		R2_ACCESS_KEY_ID: String(env.R2_ACCESS_KEY_ID ?? ''),
		R2_SECRET_ACCESS_KEY: String(env.R2_SECRET_ACCESS_KEY ?? ''),
		RADAR_TOKEN: String(env.RADAR_TOKEN ?? ''),
		// Выключатели: раньше в контейнер не передавались вовсе, и RADAR_ON=0 внутри не действовал.
		RADAR_ON: String(env.RADAR_ON ?? '1'),
		TG_COMMANDS: String(env.TG_COMMANDS ?? '1'),
		RADAR_SESSIONS: String(env.RADAR_SESSIONS ?? ''),
		RADAR_ARGS: String(env.RADAR_ARGS ?? '--once --catchup 0 --notify bot --mode B'),
		RADAR_DB_GZIP: String(env.RADAR_DB_GZIP ?? '1'),
		RADAR_DB_COMPACT: String(env.RADAR_DB_COMPACT ?? '1'),
		RADAR_TIMEOUT: String(env.RADAR_TIMEOUT ?? '540'),
	};
}

function authHeaders(env) {
	return env.RADAR_TOKEN ? { 'x-radar-token': String(env.RADAR_TOKEN) } : {};
}

/** Поднять (если спит) и дождаться порта. Вызов идемпотентен. */
async function ready(env) {
	const container = getContainer(env.RADAR, CONTAINER_ID);
	await container.startAndWaitForPorts({
		ports: [CONTAINER_PORT],
		startOptions: { envVars: containerEnv(env), enableInternet: true },
		cancellationOptions: { portReadyTimeoutMS: PORT_READY_TIMEOUT_MS },
	});
	return container;
}

/** Остановить контейнер сразу после прохода: он платный, пока включён (память и диск считаются за всё время,
 *  а не за работу), и между проходами ему делать нечего — состояние лежит в R2. false — вернуть прежнее
 *  поведение (контейнер спит только по sleepAfter, при cron раз в 10 минут это почти круглосуточно). */
const STOP_AFTER_PASS = true;

/** Нельзя останавливать, если в контейнере идёт другой проход (запасной cron пришёл посреди основного):
 *  ответ 409 / busy. Законченный и пропущенный («свежий проход уже был») проходы — останавливаем. */
function passIsBusy(status, body) {
	if (status === 409) return true;
	try {
		return JSON.parse(body)?.busy === true;
	} catch {
		return false;
	}
}

async function sleepAfterPass(container, status, body) {
	if (!STOP_AFTER_PASS) return;
	if (passIsBusy(status, body)) {
		console.log('[radar] в контейнере идёт другой проход — не останавливаем');
		return;
	}
	try {
		await container.stop();
		console.log('[radar] контейнер остановлен после прохода (платим только за работу)');
	} catch (error) {
		console.error('[radar] остановить контейнер после прохода не вышло:', error?.message ?? error);
	}
}

/** Один проход радара: ответ контейнера отдаём как есть (JSON с итогом). */
async function runPass(env, minGapMin = 0) {
	const started = Date.now();
	const container = await ready(env);
	// min_gap: запасной cron просит контейнер пропустить проход, если свежий проход уже был.
	const query = minGapMin > 0 ? `?min_gap=${minGapMin}` : '';
	const response = await container.containerFetch(`http://localhost/run${query}`, {
		method: 'POST',
		headers: authHeaders(env),
	});
	const text = await response.text();
	const seconds = ((Date.now() - started) / 1000).toFixed(1);
	console.log(`[radar] проход за ${seconds} с, HTTP ${response.status}`);
	console.log(text.slice(0, 3000));
	await sleepAfterPass(container, response.status, text);
	return new Response(text, {
		status: passIsBusy(response.status, text) ? 409 : response.status,
		headers: { 'content-type': 'application/json; charset=utf-8' },
	});
}

/** Прочие эндпоинты контейнера — проксируем с нужным content-type. */
async function proxy(env, path) {
	const container = await ready(env);
	const response = await container.containerFetch(`http://localhost${path}`, {
		method: 'GET',
		headers: authHeaders(env),
	});
	const types = {
		'/check': 'application/json; charset=utf-8',
		'/status': 'application/json; charset=utf-8',
		'/metrics.csv': 'text/csv; charset=utf-8',
	};
	return new Response(response.body, {
		status: response.status,
		headers: { 'content-type': types[path] ?? 'text/plain; charset=utf-8' },
	});
}

function text(body, status = 200) {
	return new Response(body, { status, headers: { 'content-type': 'text/plain; charset=utf-8' } });
}

const HELP = `Telegram-радар (схема B: проход по расписанию).

Контейнер просыпается по cron, делает один проход по чатам и засыпает.
Состояние (.session и hits.sqlite3) хранится в R2 — диск контейнера эфемерен.

С токеном (?token=<RADAR_TOKEN> или заголовок x-radar-token):
  GET  /check       — готов ли радар: секреты, доступ к R2, наличие .session (проход НЕ запускает)
  POST /run         — проход вне очереди
  GET  /status      — итог последнего прохода (JSON)
  GET  /usage       — расход и вердикт «A подходит / рекомендую B»
  GET  /metrics.csv — срезы расхода (открывается в Excel)
  GET  /log         — лог последнего прохода
  GET  /sources-check — живая проверка чатов: что читается, куда надо вступить, где прочитано 0
  GET  /restart     — остановить контейнер (нужно после смены секретов)
Без токена отвечает только /healthz.
`;

const PROTECTED = ['/check', '/run', '/status', '/usage', '/metrics.csv', '/log', '/restart',
	'/sources-check'];

/**
 * Выключатель радара RADAR_ON читаем здесь, в Worker'е, при КАЖДОМ запуске: Worker получает
 * свежие переменные сразу после правки в дашборде. Контейнер же читает переменные только при
 * старте, а при cron раз в 10 минут и sleepAfter 15 минут он не засыпает вовсе — поэтому
 * RADAR_ON=0, проверяемый одним контейнером, молча не действовал до ручного /restart.
 */
function radarOn(env) {
	const raw = String(env.RADAR_ON ?? '').trim().toLowerCase();
	return !['0', 'off', 'false', 'no', 'нет', 'выкл'].includes(raw);
}

const OFF_NOTE = 'радар выключен переменной RADAR_ON=0 (Worker не будит контейнер). '
	+ 'Включить: RADAR_ON=1 в Variables — рестарт не нужен.';

export default {
	/** Cron: wall-clock до 15 минут, поэтому дожидаемся прохода целиком и пишем итог в лог. */
	async scheduled(event, env) {
		if (!radarOn(env)) {
			console.log(`[radar] ${OFF_NOTE}`);
			return;
		}
		// Основной cron — каждые 10 минут. Запасной (сдвиг на 5 минут) нужен на случай, когда Cloudflare
		// не доставил основной тик: он запускает проход, только если последний был больше BACKUP_GAP_MIN назад.
		const backup = event?.cron === BACKUP_CRON;
		try {
			await guardedPass(env, backup ? BACKUP_GAP_MIN : 0, runPass);
		} catch (error) {
			// Aлерт уйдёт и в Telegram (бот-панель следит за пульсом), но лог cron тоже важен.
			console.error('[radar] проход по расписанию не удался:', error?.message ?? error);
		}
	},

	async fetch(request, env) {
		const url = new URL(request.url);
		const path = url.pathname.replace(/\/+$/, '') || '/';

		if (path === '/healthz' || path === '/ping') return new Response(null, { status: 204 });
		if (path === '/') return text(HELP);

		if (!PROTECTED.includes(path)) return text(`нет такого пути: ${path}\n\n${HELP}`, 404);

		if (!env.RADAR_TOKEN) {
			return text('Worker не настроен: задай секрет RADAR_TOKEN\n'
				+ '  npx wrangler secret put RADAR_TOKEN\n', 500);
		}
		const token = url.searchParams.get('token') ?? request.headers.get('x-radar-token') ?? '';
		if (token !== String(env.RADAR_TOKEN)) return text('нужен ?token=<RADAR_TOKEN>\n', 403);

		try {
			if (path === '/run') {
				if (request.method !== 'POST') return text('/run принимает только POST\n', 405);
				if (!radarOn(env)) return text(`${OFF_NOTE}\n`, 200);
				return await guardedPass(env, 0, () => runPass(env), true);
			}
			if (path === '/restart') {
				// Переменные окружения передаются контейнеру при старте: после смены секретов
				// его надо остановить, иначе он продолжит работать со старыми ключами.
				const container = getContainer(env.RADAR, CONTAINER_ID);
				await container.stop();
				return text('контейнер остановлен — следующий cron или /run поднимет его '
					+ 'с новыми переменными\n');
			}
			return await proxy(env, path);
		} catch (error) {
			const message = error?.message ?? String(error);
			console.error(`[radar] ${path}: ${message}`);
			return text(`не получилось: ${message}\n\n`
				+ 'Первый деплой контейнера прогревается несколько минут — попробуй ещё раз.\n'
				+ 'Логи: npx wrangler tail и дашборд Workers & Pages -> контейнер -> Logs.\n', 502);
		}
	},
};
