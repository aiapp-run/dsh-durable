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
  createDurableTaskScheduler,
  createDurableToolApprovalLedger,
  createDurableTurnRunner,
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
  const scheduler = createDurableTaskScheduler({ backend });
  await scheduler.open();
  const turns = createDurableTurnRunner({
    backend,
    sessionPersistence,
    durableHarness,
    policy,
    approvals,
    scheduler,
    model: {
      async generateStep() {
        return { text: 'control-plane reply' };
      },
    },
    tools: {
      async execute() {
        return { isError: false, value: {}, content: [{ type: 'text', text: '{}' }] };
      },
    },
  });
  await turns.open();

  const call = (
    method: string,
    pathname: string,
    body?: Record<string, unknown>,
    query: Record<string, string | undefined> = {},
  ) =>
    dispatchControlPlaneRequest(
      { sessionPersistence, durableHarness, approvals, policy, turns, scheduler, now: () => 5000 },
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

  // Turn control-plane endpoints: POST /sessions/:id/turns, GET /sessions/:id/turn, POST /sessions/:id/turns/resume.
  assert.deepEqual(await call('POST', '/sessions', { id: 'cp-turn-1' }), {
    status: 201,
    body: { id: 'cp-turn-1', createdAt: 5000 },
  });
  assert.deepEqual(await call('GET', '/sessions/cp-turn-1/turn'), {
    status: 200,
    body: { turn: null },
  });
  const turnRes = await call('POST', '/sessions/cp-turn-1/turns', {
    requestId: 'req-cp-turn-1',
    prompt: 'Hello control plane',
  });
  assert.equal(turnRes.status, 200);
  const turnStatus = await call('GET', '/sessions/cp-turn-1/turn');
  assert.equal(turnStatus.status, 200);
  assert.equal((turnStatus.body as { turn: { status: string } }).turn.status, 'completed');
  assert.equal((await call('POST', '/sessions/cp-turn-1/turns/resume')).status, 404);
  assert.deepEqual(await call('POST', '/sessions/cp-turn-1/turns/cancel', { reason: 'done' }), {
    status: 200,
    body: { cancelled: false },
  });

  const qPost = await call('POST', '/sessions/cp-turn-1/queue', {
    requestId: 'req-q-1',
    prompt: 'queued prompt',
    mode: 'follow_up',
  });
  assert.equal(qPost.status, 201);
  const qGet = await call('GET', '/sessions/cp-turn-1/queue');
  assert.equal(qGet.status, 200);
  assert.equal((qGet.body as { queue: unknown[] }).queue.length, 1);

  await scheduler.waitForEvent(SessionId('cp-turn-1'), 'webhook:done', { timeoutMs: 500 });
  const sigRes = await call('POST', '/sessions/cp-turn-1/events/signal', {
    eventKey: 'webhook:done',
    payload: { ok: true },
  });
  assert.equal(sigRes.status, 200);
  assert.equal((sigRes.body as { resolvedCount: number }).resolvedCount, 1);
  const tasksRes = await call('GET', '/sessions/cp-turn-1/tasks');
  assert.equal(tasksRes.status, 200);
  assert.equal((tasksRes.body as { tasks: unknown[] }).tasks.length, 1);

  // Scoped POST /policy/reconcile enforces tenant/session isolation fail-closed.
  await policy.toolReplay.prepareExecution('tenant-a-call-1', 'charge_credits', 'tenant-a:s1');
  const crossTenantReconcile = await dispatchControlPlaneRequest(
    {
      sessionPersistence,
      durableHarness,
      approvals,
      policy,
      turns,
      scheduler,
      now: () => 5000,
    },
    {
      method: 'POST',
      pathname: '/policy/reconcile',
      query: {},
      auth: { tenantId: 'tenant-b' },
      readJsonBody: async () => ({
        ok: true,
        value: { callId: 'tenant-a-call-1', kind: 'billing', operationId: 'op-cross' },
      }),
    },
  );
  assert.equal(crossTenantReconcile.status, 403);
  const unknownScopedReconcile = await dispatchControlPlaneRequest(
    {
      sessionPersistence,
      durableHarness,
      approvals,
      policy,
      turns,
      scheduler,
      now: () => 5000,
    },
    {
      method: 'POST',
      pathname: '/policy/reconcile',
      query: {},
      auth: { tenantId: 'tenant-b' },
      readJsonBody: async () => ({
        ok: true,
        value: { callId: 'nonexistent-call', kind: 'billing', operationId: 'op-unknown' },
      }),
    },
  );
  assert.equal(unknownScopedReconcile.status, 403);
  const sameTenantReconcile = await dispatchControlPlaneRequest(
    {
      sessionPersistence,
      durableHarness,
      approvals,
      policy,
      turns,
      scheduler,
      now: () => 5000,
    },
    {
      method: 'POST',
      pathname: '/policy/reconcile',
      query: {},
      auth: { tenantId: 'tenant-a' },
      readJsonBody: async () => ({
        ok: true,
        value: { callId: 'tenant-a-call-1', kind: 'billing', operationId: 'op-own' },
      }),
    },
  );
  assert.equal(sameTenantReconcile.status, 200);

  await turns.close();
  await scheduler.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});
