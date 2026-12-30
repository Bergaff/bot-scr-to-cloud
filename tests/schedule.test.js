import test from 'node:test';
import assert from 'node:assert/strict';
import { guardedPass } from '../src/schedule.js';

test('резерв, занятость, паузы и ручной сброс', async () => {
	const data = new Map();
	const env = { RADAR_STATE: {
		get: async key => data.has(key) ? { json: () => JSON.parse(data.get(key)) } : null,
		put: async (key, value) => data.set(key, value),
		delete: async key => data.delete(key),
	} };
	const key = 'state/cron_guard.json';
	const state = () => JSON.parse(data.get(key));
	const last = 'state/last_pass.json';
	data.set(last, JSON.stringify({ finished_at: new Date().toISOString() }));
	let calls = 0;
	const fail = async () => { calls++; return new Response('', { status: 500 }); };
	await guardedPass(env, 8, fail);
	assert.equal(calls, 0);
	await guardedPass(env, 0, fail);
	assert.equal(state().failures, 1);
	await guardedPass(env, 0, async () => new Response('', { status: 409 }));
	assert.equal(state().failures, 1);
	data.delete(last);
	await assert.rejects(guardedPass(env, 8, async () => { throw Error('OOM'); }));
	assert.ok(Math.abs(state().until - Date.now() - 1800000) < 1000);
	await guardedPass(env, 0, fail);
	assert.equal(calls, 1);
	data.set(key, JSON.stringify({ ...state(), until: 0 }));
	await guardedPass(env, 8, fail);
	assert.ok(Math.abs(state().until - Date.now() - 7200000) < 1000);
	await guardedPass(env, 0, async () => new Response('ok'), true);
	assert.equal(data.has(key), false);
});

test('таймаут не блокирует резервный запуск', async () => {
	const env = { RADAR_STATE: { get: async key => key.endsWith('last_pass.json')
		? { json: () => ({ finished_at: new Date().toISOString(), ok: false }) } : null } };
	const response = await guardedPass(env, 8, async () => new Response('ok'));
	assert.equal(response.status, 200);
});
