import assert from 'node:assert/strict';
import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { Storage } from '@deepseek-ai/dsh-storage';
import { SessionId, SessionSeq } from '@deepseek-ai/dsh-session';
import {
  DurableSessionPersistence,
  DurableStorageBackend,
  createDurableHarness,
  createDurableToolApprovalLedger,
  dispatchControlPlaneRequest,
  openDurablePolicyRuntime,
  type DurableSqlHandle,
  type DurableSqlValue,
} from '../src/index.ts';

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

test('dispatchControlPlaneRequest handles full control plane without HTTP/runtime globals', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  ctx.storage.backend.register('durable', backend);
  const sessionPersistence = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const durableHarness = createDurableHarness({ sessionPersistence, policy, approvals });

  const call = (
    method: string,
    pathname: string,
    body?: Record<string, unknown>,
    query: Record<string, string | undefined> = {},
  ) =>
    dispatchControlPlaneRequest(
      { sessionPersistence, durableHarness, approvals, policy, now: () => 5000 },
      {
        method,
        pathname,
        query,
        readJsonBody: async () => ({ ok: true, value: body ?? {} }),
      },
    );

  assert.deepEqual(await call('GET', '/health'), { status: 200, body: { ok: true } });
  assert.equal((await call('POST', '/health')).status, 405);
  assert.equal((await call('GET', '/unknown')).status, 404);

  assert.deepEqual(await call('POST', '/sessions', { id: 'cp-1' }), {
    status: 201,
    body: { id: 'cp-1', createdAt: 5000 },
  });
  assert.equal((await call('POST', '/sessions', { id: 'cp-1' })).status, 409);

  const handle = await sessionPersistence.open(SessionId('cp-1'), 'write');
  await handle.append([
    { type: 'turn/start', seq: SessionSeq(0), time: 5001, data: { turn: 1 } },
    { type: 'step/start', seq: SessionSeq(1), time: 5002, data: { turn: 1, step: 1 } },
  ]);
  await handle.close();

  const limitedRes = await call('GET', '/sessions/cp-1', undefined, { afterSeq: '0', limit: '1' });
  assert.equal(limitedRes.status, 200);
  assert.equal((limitedRes.body as { events: unknown[] }).events.length, 1);
  assert.equal((await call('GET', '/sessions/cp-1', undefined, { afterSeq: '0', limit: '-1' })).status, 400);

  const forkRes = await call('POST', '/sessions/cp-1/fork', { newSessionId: 'cp-child-1' });
  assert.equal(forkRes.status, 201);

  const recRes = await call('POST', '/sessions/cp-1/recover');
  assert.deepEqual(recRes, {
    status: 200,
    body: { sessionId: 'cp-1', interruptedToolCalls: 0, repaired: true },
  });

  assert.equal(
    (await call('POST', '/policy/reconcile', { callId: 'unknown-call', kind: 'billing', operationId: 'op-x' })).status,
    404,
  );

  const grant = await approvals.issue({ v: 1, tool: 'deploy_worker' });
  const pendingRes = await call('GET', '/approvals/pending');
  assert.equal(pendingRes.status, 200);
  const pending = (pendingRes.body as { pending: Array<Record<string, unknown>> }).pending;
  assert.equal(pending.length, 1);
  assert.equal('token' in pending[0]!, false);

  assert.equal((await call('POST', `/approvals/${grant.id}/decide`, { token: 'bad', decision: 'approve' })).status, 403);
  assert.deepEqual(await call('POST', `/approvals/${grant.id}/decide`, { token: grant.token, decision: 'approve' }), {
    status: 200,
    body: { id: grant.id, status: 'approved' },
  });

  policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
  await policy.toolReplay.prepareExecution('cp-bill-1', 'charge_credits');
  policy.reconcilers.register({
    kind: 'billing',
    async reconcile(operationId) {
      return { ok: true, status: 'completed', receipt: { operationId, settled: true } };
    },
  });
  assert.deepEqual(
    await call('POST', '/policy/reconcile', { callId: 'cp-bill-1', kind: 'billing', operationId: 'op-1' }),
    {
      status: 200,
      body: { result: { ok: true, status: 'completed', receipt: { operationId: 'op-1', settled: true } } },
    },
  );

  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});
