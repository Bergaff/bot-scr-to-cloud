const KEY = 'state/cron_guard.json';
const MINUTE = 60_000;

async function read(bucket, key) {
	const object = await bucket.get(key);
	return object ? await object.json() : {};
}

async function notify(env, failures, minutes) {
	if (!env.TG_BOT_TOKEN || !env.TG_NOTIFY_CHAT || failures > 3) return;
	try {
		const response = await fetch(`https://api.telegram.org/bot${env.TG_BOT_TOKEN}/sendMessage`, {
			method: 'POST',
			headers: { 'Content-Type': 'application/json' },
			body: JSON.stringify({
				chat_id: env.TG_NOTIFY_CHAT,
				text: `Радар: ошибок подряд — ${failures}. Пауза на ${minutes} мин. Проверьте логи Cloudflare.`,
			}),
			signal: AbortSignal.timeout(8000),
		});
		if (!response.ok) throw new Error();
	} catch {
		console.warn('[radar] не удалось отправить предупреждение');
	}
}

export async function guardedPass(env, gap, run, manual = false) {
	const bucket = env.RADAR_STATE;
	let guard = {};
	try {
		guard = await read(bucket, KEY);
		if (!manual && guard.until > Date.now()) {
			console.log('[radar] пауза до', new Date(guard.until).toISOString());
			return;
		}
		if (gap) {
			const last = await read(bucket, 'state/last_pass.json');
			const age = Date.now() - Date.parse(last.finished_at);
			if (last.ok !== false && age >= 0 && age < gap * MINUTE) {
				console.log('[radar] свежий проход, контейнер не запускаем');
				return;
			}
		}
	} catch {
		// В контейнере остаётся повторная проверка min_gap.
		console.warn('[radar] не удалось проверить расписание в R2');
	}

	let response;
	try {
		response = await run(env, gap);
		return response;
	} finally {
		// Ошибки старта и разрывы соединения тоже считаем. 409 — работа ещё идёт.
		try {
			if (response?.ok) {
				if (guard.failures) await bucket.delete(KEY);
			} else if (response?.status !== 409 && !manual) {
				const failures = (guard.failures || 0) + 1;
				const minutes = failures >= 3 ? 120 : failures === 2 ? 30 : 0;
				await bucket.put(KEY, JSON.stringify({ failures, until: Date.now() + minutes * MINUTE }));
				if (minutes) await notify(env, failures, minutes);
			}
		} catch {
			console.warn('[radar] не удалось обновить счётчик ошибок в R2');
		}
	}
}
