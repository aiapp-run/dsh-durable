import assert from 'node:assert/strict';
import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import test from 'node:test';
import type { DurableObjectStorage, WebSocket as CfWebSocket } from '@cloudflare/workers-types';
import type { DurableSqlHandle, DurableSqlValue } from '@aiapp-dsh/dsh-durable-core';
import { createDshDurableObjectRuntime } from '../src/do-harness.ts';
import { createDshDurableObjectFetchHandler } from '../src/http-handler.ts';

function createTestSql(): DurableSqlHandle & { close(): void } {
  const db = new DatabaseSync(':memory:');
  return {
    sql: {
      exec<T extends Record<string, DurableSqlValue> = Record<string, DurableSqlValue>>(
        query: string,
        ...bindings: unknown[]
      ) {
        const stmt = db.prepare(query);
        const rows = stmt.all(...(bindings as SQLInputValue[])) as T[];
        return { toArray: () => rows };
      },
    },
    transactionSync<T>(closure: () => T): T {
      db.exec('BEGIN IMMEDIATE');
      try {
        const result = closure();
        db.exec('COMMIT');
        return result;
      } catch (error) {
        db.exec('ROLLBACK');
        throw error;
      }
    },
    sync: async () => {},
    close: () => db.close(),
  };
}

test('createDshDurableObjectFetchHandler serves health, sessions, fork, recover, and ws upgrade safely', async () => {
  const sql = createTestSql();
  const kvMap = new Map<string, unknown>();
  const storage = {
    sql: sql.sql,
    transactionSync: sql.transactionSync,
    sync: sql.sync,
    get: async (k: string) => kvMap.get(k),
    put: async (k: string, v: unknown) => {
      kvMap.set(k, v);
    },
    delete: async (k: string) => kvMap.delete(k),
    list: async () => new Map<string, unknown>(),
    setAlarm: async () => {},
    deleteAlarm: async () => {},
  } as unknown as DurableObjectStorage;

  const sockets = new Map<CfWebSocket, string[]>();
  const runtime = await createDshDurableObjectRuntime({
    state: {
      blockConcurrencyWhile: fn => fn(),
      waitUntil: () => {},
      acceptWebSocket(ws, tags = []) {
        sockets.set(ws, [...tags]);
      },
      getWebSockets(tag) {
        if (tag === undefined) return [...sockets.keys()];
        return [...sockets.entries()].filter(([, t]) => t.includes(tag)).map(([ws]) => ws);
      },
    },
    storage,
  });

  const sessHandle = await runtime.sessionPersistence.create({
    version: 4,
    id: 'http-sess-1' as never,
    createdAt: 1000,
    isSeeded: false,
  });
  await sessHandle.append([{ type: 'turn/start', seq: 0 as never, time: 1001, data: { turn: 1 } }]);
  await sessHandle.close();

  const sentFrames: unknown[] = [];
  const upgradedClients: CfWebSocket[] = [];
  const handler = createDshDurableObjectFetchHandler({
    runtime,
    maxBodyBytes: 256,
    createWebSocketPair() {
      let attachment: unknown = null;
      const server = {
        send(data: string) {
          sentFrames.push(JSON.parse(data));
        },
        serializeAttachment(v: unknown) {
          attachment = structuredClone(v);
        },
        deserializeAttachment() {
          return attachment === null ? null : structuredClone(attachment);
        },
      } as unknown as CfWebSocket;
      const client = { id: 'client-ws' } as unknown as CfWebSocket;
      return { client, server };
    },
    createUpgradeResponse(client) {
      upgradedClients.push(client);
      return new Response(JSON.stringify({ upgraded: true }), { status: 200 });
    },
  });

  const call = (path: string, init?: RequestInit) => handler(new Request(`https://do.test${path}`, init));

  const health = await call('/health');
  assert.equal(health.status, 200);
  assert.equal(health.headers.get('cache-control'), 'no-store');
  assert.deepEqual(await health.json(), { ok: true });

  const listRes = await call('/sessions');
  assert.equal(listRes.status, 200);
  const listBody = (await listRes.json()) as { sessions: unknown[] };
  assert.equal(listBody.sessions.length, 1);

  const getRes = await call('/sessions/http-sess-1?afterSeq=0&limit=1&__proto__=polluted&constructor=bad');
  assert.equal(getRes.status, 200);
  const getBody = (await getRes.json()) as { events: unknown[] };
  assert.equal(getBody.events.length, 1);
  assert.equal(({} as Record<string, unknown>)['polluted'], undefined);

  assert.equal((await call('/sessions/http-sess-1/ws')).status, 426);
  assert.equal((await call('/sessions/missing/ws', { headers: { upgrade: 'websocket' } })).status, 404);

  const wsRes = await call('/sessions/http-sess-1/ws?afterSeq=0', { headers: { upgrade: 'websocket' } });
  assert.equal(wsRes.status, 200);
  assert.equal(upgradedClients.length, 1);
  assert.equal(sentFrames.length, 2);

  // Fork session via POST /sessions/:id/fork.
  const forkRes = await call('/sessions/http-sess-1/fork', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ newSessionId: 'http-child-1' }),
  });
  assert.equal(forkRes.status, 201);
  assert.deepEqual(await forkRes.json(), {
    newSessionId: 'http-child-1',
    inheritedEventCount: 1,
    repairedToolCalls: 0,
  });

  // Duplicate fork returns 409; oversized body returns 413; bad method returns 405.
  assert.equal(
    (
      await call('/sessions/http-sess-1/fork', {
        method: 'POST',
        body: JSON.stringify({ newSessionId: 'http-child-1' }),
      })
    ).status,
    409,
  );
  assert.equal(
    (
      await call('/sessions/http-sess-1/fork', {
        method: 'POST',
        body: JSON.stringify({ newSessionId: 'x'.repeat(300) }),
      })
    ).status,
    413,
  );
  assert.equal((await call('/health', { method: 'POST' })).status, 405);

  // Create session via POST /sessions (and verify 409 duplicate + 400 invalid body).
  const createRes = await call('/sessions', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ id: 'http-created-1', createdAt: 1234 }),
  });
  assert.equal(createRes.status, 201);
  assert.deepEqual(await createRes.json(), { id: 'http-created-1', createdAt: 1234 });
  assert.equal(
    (
      await call('/sessions', {
        method: 'POST',
        body: JSON.stringify({ id: 'http-created-1' }),
      })
    ).status,
    409,
  );
  assert.equal((await call('/sessions', { method: 'POST', body: JSON.stringify({ id: '' }) })).status, 400);

  // Recover while write handle is open returns 409 session_already_owned.
  const lockedHandle = await runtime.sessionPersistence.open('http-sess-1' as never, 'write');
  assert.equal((await call('/sessions/http-sess-1/recover', { method: 'POST' })).status, 409);
  await lockedHandle.close();

  // Recover open parent turn via POST /sessions/:id/recover.
  const recoverRes = await call('/sessions/http-sess-1/recover', { method: 'POST' });
  assert.equal(recoverRes.status, 200);
  assert.deepEqual(await recoverRes.json(), {
    sessionId: 'http-sess-1',
    interruptedToolCalls: 0,
    repaired: true,
  });

  // Approvals endpoints: pending list redacts token, wrong token -> 403, valid token -> 200, double-decide -> 409.
  const grant1 = await runtime.approvals.issue({ v: 1, tool: 'deploy_worker' });
  const grant2 = await runtime.approvals.issue({ v: 1, tool: 'delete_kv' });
  const pendingRes = await call('/approvals/pending');
  assert.equal(pendingRes.status, 200);
  const pendingBody = (await pendingRes.json()) as { pending: Array<Record<string, unknown>> };
  assert.equal(pendingBody.pending.length, 2);
  assert.equal('token' in pendingBody.pending[0]!, false);

  assert.equal(
    (
      await call(`/approvals/${grant1.id}/decide`, {
        method: 'POST',
        body: JSON.stringify({ token: 'wrong-token', decision: 'approve' }),
      })
    ).status,
    403,
  );
  assert.equal(
    (
      await call('/approvals/non-existent/decide', {
        method: 'POST',
        body: JSON.stringify({ token: 'tok', decision: 'approve' }),
      })
    ).status,
    404,
  );
  const decideRes = await call(`/approvals/${grant1.id}/decide`, {
    method: 'POST',
    body: JSON.stringify({ token: grant1.token, decision: 'approve' }),
  });
  assert.equal(decideRes.status, 200);
  assert.deepEqual(await decideRes.json(), { id: grant1.id, status: 'approved' });
  assert.equal(
    (
      await call(`/approvals/${grant1.id}/decide`, {
        method: 'POST',
        body: JSON.stringify({ token: grant1.token, decision: 'deny' }),
      })
    ).status,
    409,
  );

  const cancelRes = await call(`/approvals/${grant2.id}/cancel`, {
    method: 'POST',
    body: JSON.stringify({ token: grant2.token }),
  });
  assert.equal(cancelRes.status, 200);
  assert.deepEqual(await cancelRes.json(), { id: grant2.id, status: 'cancelled' });

  // Policy reconcile endpoint: 404 on unknown callId, 200 reconciles crashed billing call.
  runtime.policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
  await runtime.policy.toolReplay.prepareExecution('call-http-bill-1', 'charge_credits');
  runtime.policy.reconcilers.register({
    kind: 'billing',
    async reconcile(operationId) {
      return { ok: true, status: 'completed', receipt: { operationId, settled: true } };
    },
  });
  assert.equal(
    (
      await call('/policy/reconcile', {
        method: 'POST',
        body: JSON.stringify({ callId: 'missing-call', kind: 'billing', operationId: 'op-1' }),
      })
    ).status,
    404,
  );
  const recRes = await call('/policy/reconcile', {
    method: 'POST',
    body: JSON.stringify({ callId: 'call-http-bill-1', kind: 'billing', operationId: 'op-http-1' }),
  });
  assert.equal(recRes.status, 200);
  assert.deepEqual(await recRes.json(), {
    result: { ok: true, status: 'completed', receipt: { operationId: 'op-http-1', settled: true } },
  });

  // Fail-closed authorize hook blocks unauthenticated requests and throwing authorizers.
  const authedHandler = createDshDurableObjectFetchHandler({
    runtime,
    authorize(req) {
      if (req.headers.get('authorization') === 'Bearer secret') return { ok: true };
      if (req.headers.get('x-throw') === '1') throw new Error('auth backend down');
      return { ok: false, status: 401, error: 'missing_bearer' };
    },
  });
  const unauthRes = await authedHandler(new Request('https://do.test/health'));
  assert.equal(unauthRes.status, 401);
  assert.equal(unauthRes.headers.get('x-content-type-options'), 'nosniff');
  assert.deepEqual(await unauthRes.json(), { error: 'missing_bearer' });
  assert.equal((await authedHandler(new Request('https://do.test/health', { headers: { 'x-throw': '1' } }))).status, 403);
  assert.equal(
    (await authedHandler(new Request('https://do.test/health', { headers: { authorization: 'Bearer secret' } }))).status,
    200,
  );

  // Subagents, compaction, and token-redacted introspection over Cloudflare DO HTTP handler.
  const spawnRes = await call('/sessions/http-sess-1/subagents', {
    method: 'POST',
    body: JSON.stringify({ subagentKey: 'cf-sub-1', prompt: 'Analyze DO' }),
  });
  assert.equal(spawnRes.status, 201);
  const spawnBody = (await spawnRes.json()) as { subagent: { id: string; childSessionId: string }; reused: boolean };
  assert.equal(spawnBody.reused, false);

  const reuseRes = await call('/sessions/http-sess-1/subagents', {
    method: 'POST',
    body: JSON.stringify({ subagentKey: 'cf-sub-1', prompt: 'Analyze DO' }),
  });
  assert.equal(reuseRes.status, 200);
  assert.equal(((await reuseRes.json()) as { reused: boolean }).reused, true);

  const completeSubRes = await call(`/subagents/${spawnBody.subagent.id}/complete`, {
    method: 'POST',
    body: JSON.stringify({ result: { ok: true } }),
  });
  assert.equal(completeSubRes.status, 200);

  const compactSess = await runtime.sessionPersistence.open('http-sess-1' as never, 'write');
  await compactSess.append([
    {
      type: 'user/message',
      seq: 2 as never,
      time: 1002,
      surfaceOp: 'append',
      data: { id: 'u-http-1' as never, role: 'user', content: [{ type: 'text', text: 'compact me' }], source: { kind: 'user' } },
    },
  ]);
  await compactSess.flush();
  await compactSess.close();

  const compactRes = await call('/sessions/http-sess-1/compact', {
    method: 'POST',
    body: JSON.stringify({ summary: 'Compacted DO session', keepRecent: 0 }),
  });
  assert.equal(compactRes.status, 200);
  assert.equal(((await compactRes.json()) as { compaction: { shadowedSeqs: number[] } }).compaction.shadowedSeqs.length > 0, true);

  const introspectRes = await call('/sessions/http-sess-1/introspect');
  assert.equal(introspectRes.status, 200);
  const introspectBody = (await introspectRes.json()) as { subagents: Array<{ status: string }> };
  assert.equal(introspectBody.subagents.length, 1);
  assert.equal(introspectBody.subagents[0]?.status, 'completed');

  await runtime.hibernate();
  sql.close();
});
