import assert from 'node:assert/strict';
import test from 'node:test';
import {
  DurableControlPlaneHttpError,
  createDurableControlPlaneClient,
} from '../src/control-plane-client.ts';
import type { DurableWebSocketLike } from '../src/session-client.ts';

test('createDurableControlPlaneClient calls control-plane routes with bounded JSON, auth headers, and WS URL mapping', async () => {
  const calls: Array<{ url: string; method: string; auth: string | undefined; body: unknown }> = [];
  const client = createDurableControlPlaneClient({
    baseUrl: 'https://agent.example.test/',
    headers: () => ({ authorization: 'Bearer super-secret-token' }),
    async fetch(input, init) {
      const url = typeof input === 'string' ? input : input.toString();
      const headers = new Headers(init?.headers);
      calls.push({
        url,
        method: init?.method ?? 'GET',
        auth: headers.get('authorization') ?? undefined,
        body: init?.body ? JSON.parse(String(init.body)) : undefined,
      });
      if (url.endsWith('/sessions/missing/introspect')) {
        return new Response(JSON.stringify({ error: 'session_not_found' }), { status: 404 });
      }
      if (url.endsWith('/sessions/s1/introspect')) {
        return new Response(
          JSON.stringify({
            session: { id: 's1' },
            turn: null,
            queue: [],
            pendingApprovals: [],
            pendingTasks: [],
            subagents: [],
          }),
          { status: 200 },
        );
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    },
  });

  const health = await client.health();
  assert.deepEqual(health, { ok: true });
  await client.createSession({ id: 's1', createdAt: 1000 });
  await client.submitTurn('s1', { requestId: 'r1', prompt: 'hello' });
  await client.cancelTurn('s1', { reason: 'stop' });
  await client.enqueueInput('s1', { requestId: 'q1', prompt: 'next', mode: 'follow_up' });
  await client.signalEvent('s1', { eventKey: 'k1', payload: { ok: true } });
  await client.spawnSubagent('s1', { subagentKey: 'sub-1', prompt: 'do work', autoRun: true });
  await client.compactSession('s1', { summary: 'summary', keepRecent: 1 });
  const intro = await client.introspect('s1');
  assert.equal((intro.session as { id: string }).id, 's1');

  await assert.rejects(
    () => client.introspect('missing'),
    err => {
      assert.ok(err instanceof DurableControlPlaneHttpError);
      assert.equal(err.status, 404);
      assert.equal(err.code, 'session_not_found');
      assert.equal(err.message.includes('super-secret-token'), false);
      return true;
    },
  );

  assert.equal(calls[0]?.auth, 'Bearer super-secret-token');
  assert.equal(calls[2]?.url, 'https://agent.example.test/sessions/s1/turns');

  // Verify connectSession derives wss:// URL with afterSeq and wsToken.
  let capturedWsUrl = '';
  const wsClient = client.connectSession('s1', {
    afterSeq: 3,
    wsToken: 'ws-tok',
    reconnect: false,
    createSocket(url) {
      capturedWsUrl = url;
      const fake: DurableWebSocketLike = {
        send() {},
        close() {},
        addEventListener() {},
        removeEventListener() {},
      };
      return fake;
    },
  });
  assert.equal(capturedWsUrl, 'wss://agent.example.test/sessions/s1/ws?afterSeq=3&token=ws-tok');
  wsClient.close();

  // Verify connectSession updates afterSeq & afterEntitySeq on reconnect handshake URL.
  const reconnectUrls: string[] = [];
  const sockets: Array<{ listeners: Map<string, Set<(ev: unknown) => void>> }> = [];
  const wsReconnect = client.connectSession('s1', {
    afterSeq: 3,
    afterEntitySeq: 4,
    wsToken: 'ws-tok',
    reconnect: true,
    initialReconnectDelayMs: 5,
    maxReconnectDelayMs: 10,
    createSocket(url) {
      reconnectUrls.push(url);
      const listeners = new Map<string, Set<(ev: unknown) => void>>();
      sockets.push({ listeners });
      return {
        send() {},
        close() {},
        addEventListener(type, fn) {
          let set = listeners.get(type);
          if (!set) {
            set = new Set();
            listeners.set(type, set);
          }
          set.add(fn);
        },
        removeEventListener(type, fn) {
          listeners.get(type)?.delete(fn);
        },
      };
    },
  });
  // Emit open, event(seq:3), entity(entitySeq:4), then close -> should reconnect with afterSeq=4&afterEntitySeq=5
  for (const fn of sockets[0]!.listeners.get('open') ?? []) fn({});
  for (const fn of sockets[0]!.listeners.get('message') ?? []) {
    fn({ data: JSON.stringify({ type: 'session/event', sessionId: 's1', event: { seq: 3, type: 'turn/start', time: 1, data: { turn: 1 } } }) });
    fn({ data: JSON.stringify({ type: 'entity/update', entitySeq: 4, sessionId: 's1', entityType: 'plugin:app/t', entityId: '1', op: 'put', rev: 1 }) });
  }
  for (const fn of sockets[0]!.listeners.get('close') ?? []) fn({});
  for (let i = 0; i < 30; i += 1) {
    if (reconnectUrls.length >= 2) break;
    await new Promise(r => setTimeout(r, 10));
  }
  wsReconnect.close();
  assert.equal(reconnectUrls[0], 'wss://agent.example.test/sessions/s1/ws?afterSeq=3&afterEntitySeq=4&token=ws-tok');
  assert.equal(reconnectUrls[1], 'wss://agent.example.test/sessions/s1/ws?afterSeq=4&afterEntitySeq=5&token=ws-tok');

  // Verify createSchedule, cancelSchedule, and listEntities/listGlobalEntities index query serialization
  const sdkRequests: Array<{ url: string; method: string; body?: string }> = [];
  const sdkClient = createDurableControlPlaneClient({
    baseUrl: 'https://agent.example.test',
    fetch: (async (input: RequestInfo | URL, init?: RequestInit) => {
      sdkRequests.push({
        url: String(input),
        method: init?.method ?? 'GET',
        ...(typeof init?.body === 'string' ? { body: init.body } : {}),
      });
      if (String(input).includes('/schedules/sched-1')) {
        return new Response(JSON.stringify({ cancelled: true, taskId: 'sched-1' }), { status: 200 });
      }
      if (String(input).endsWith('/schedules')) {
        return new Response(
          init?.method === 'GET'
            ? JSON.stringify({ schedules: [{ id: 'sched-1', kind: 'cron' }] })
            : JSON.stringify({ task: { id: 'sched-1', kind: 'cron' } }),
          { status: init?.method === 'GET' ? 200 : 201 },
        );
      }
      return new Response(JSON.stringify({ entities: [] }), { status: 200 });
    }) as typeof globalThis.fetch,
  });

  const createdCron = await sdkClient.createSchedule('s1', { kind: 'cron', key: 'daily', cron: '0 9 * * *' });
  assert.equal(createdCron.task['id'], 'sched-1');
  const listedSchedules = await sdkClient.listSchedules('s1');
  assert.equal(listedSchedules.schedules.length, 1);
  const cancelledCron = await sdkClient.cancelSchedule('s1', 'sched-1');
  assert.equal(cancelledCron.cancelled, true);
  await sdkClient.listEntities('s1', 'plugin:app/todo', { index: 'status', value: 'open', limit: 10 });
  await sdkClient.listGlobalEntities('plugin:app/cfg', { index: 'active', value: true });

  assert.equal(sdkRequests[0]!.url, 'https://agent.example.test/sessions/s1/schedules');
  assert.equal(sdkRequests[0]!.method, 'POST');
  assert.equal(sdkRequests[1]!.url, 'https://agent.example.test/sessions/s1/schedules');
  assert.equal(sdkRequests[1]!.method, 'GET');
  assert.equal(sdkRequests[2]!.url, 'https://agent.example.test/sessions/s1/schedules/sched-1');
  assert.equal(sdkRequests[2]!.method, 'DELETE');
  assert.equal(
    sdkRequests[3]!.url,
    'https://agent.example.test/sessions/s1/entities/plugin%3Aapp%2Ftodo?limit=10&index=status&value=open',
  );
  assert.equal(
    sdkRequests[4]!.url,
    'https://agent.example.test/entities/plugin%3Aapp%2Fcfg?index=active&value=true',
  );
});
