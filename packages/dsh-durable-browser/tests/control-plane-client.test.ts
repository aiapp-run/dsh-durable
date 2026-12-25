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
});
