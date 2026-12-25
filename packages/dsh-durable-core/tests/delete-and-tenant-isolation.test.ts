import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SessionId } from '@deepseek-ai/dsh-session';
import { dispatchControlPlaneRequest, type ControlPlaneAuthScope } from '../src/control-plane.ts';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness } from '../src/harness.ts';
import { createDurableTaskScheduler } from '../src/scheduler.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableSubagentCoordinator } from '../src/subagent.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createDurableTurnRunner } from '../src/turn-runner.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('DELETE /sessions/:id cascades turns, queue, scheduler, subagents, approvals, and enforces tenant isolation', async () => {
  const ctx = new Context();
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const sessionPersistence = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const durableHarness = createDurableHarness({ sessionPersistence, policy, approvals });
  const scheduler = createDurableTaskScheduler({ backend });
  await scheduler.open();
  const subagents = createDurableSubagentCoordinator({ backend, durableHarness, sessionPersistence, scheduler });
  await subagents.open();
  const turns = createDurableTurnRunner({
    backend,
    sessionPersistence,
    durableHarness,
    policy,
    approvals,
    scheduler,
    requireApproval: () => ({ v: 1, tool: 'danger' }),
    model: {
      async generateStep() {
        return { text: 'Need approval', toolCalls: [{ callId: 'c-del-1', name: 'danger', arguments: '{}' }] };
      },
    },
    tools: {
      async execute() {
        return { value: 'ok', content: [{ type: 'text', text: 'ok' }], isError: false };
      },
    },
  });
  await turns.open();

  const call = (method: string, pathname: string, body?: unknown, auth?: ControlPlaneAuthScope) =>
    dispatchControlPlaneRequest(
      { sessionPersistence, durableHarness, approvals, policy, scheduler, subagents, turns },
      {
        method,
        pathname,
        query: {},
        ...(auth !== undefined ? { auth } : {}),
        readJsonBody: async () => ({ ok: true, value: (body ?? {}) as Record<string, unknown> }),
      },
    );

  const authA: ControlPlaneAuthScope = { tenantId: 'tenant-a' };
  const authB: ControlPlaneAuthScope = { tenantId: 'tenant-b' };

  assert.equal((await call('POST', '/sessions', { id: 'tenant-a:s1', createdAt: 10 }, authA)).status, 201);
  assert.equal((await call('POST', '/sessions', { id: 'tenant-b:s1', createdAt: 11 }, authB)).status, 201);
  assert.equal((await call('POST', '/sessions', { id: 'tenant-b:s2', createdAt: 12 }, authA)).status, 403);

  // Tenant A sees only tenant-a sessions.
  const listA = await call('GET', '/sessions', undefined, authA);
  assert.equal(listA.status, 200);
  const sessionsA = (listA.body as { sessions: Array<{ header: { id: string } }> }).sessions;
  assert.deepEqual(sessionsA.map(s => s.header.id), ['tenant-a:s1']);

  // Trigger awaiting_approval + queued input + scheduled task + subagent under tenant-a:s1
  assert.equal(
    (await call('POST', '/sessions/tenant-a:s1/turns', { requestId: 'r-1', prompt: 'hi' }, authA)).status,
    202,
  );
  assert.equal(
    (await call('POST', '/sessions/tenant-a:s1/queue', { requestId: 'q-1', prompt: 'next' }, authA)).status,
    201,
  );
  const subRes = await call(
    'POST',
    '/sessions/tenant-a:s1/subagents',
    { subagentKey: 'k1', prompt: 'sub' },
    authA,
  );
  assert.equal(subRes.status, 201);
  const subId = (subRes.body as { subagent: { id: string } }).subagent.id;

  // Cross-tenant isolation on /sessions/:id, /approvals/pending, /subagents/:id/complete, and DELETE
  assert.equal((await call('GET', '/sessions/tenant-a:s1', undefined, authB)).status, 403);
  assert.equal((await call('DELETE', '/sessions/tenant-a:s1', undefined, authB)).status, 403);
  assert.equal((await call('POST', `/subagents/${subId}/complete`, { result: 1 }, authB)).status, 403);
  const pendingB = (await call('GET', '/approvals/pending', undefined, authB)).body as { pending: unknown[] };
  assert.equal(pendingB.pending.length, 0);
  const pendingA = (await call('GET', '/approvals/pending', undefined, authA)).body as { pending: Array<{ id: string }> };
  assert.equal(pendingA.pending.length, 1);

  // Cascade DELETE on tenant-a:s1
  const del1 = await call('DELETE', '/sessions/tenant-a:s1', undefined, authA);
  assert.equal(del1.status, 200);
  assert.deepEqual(del1.body, { deleted: true, sessionId: 'tenant-a:s1' });
  // Second DELETE is idempotent 404.
  assert.equal((await call('DELETE', '/sessions/tenant-a:s1', undefined, authA)).status, 404);
  assert.equal(turns.getTurnState(SessionId('tenant-a:s1')), undefined);
  assert.equal(turns.listQueue(SessionId('tenant-a:s1')).length, 0);
  assert.equal(scheduler.listTasks(SessionId('tenant-a:s1')).length, 0);
  assert.equal(subagents.listByParent(SessionId('tenant-a:s1')).length, 0);
  assert.equal(approvals.listPending('tenant-a:s1').length, 0);

  // Also verify policy.toolReplay records are purged on DELETE /sessions/:id without touching other sessions.
  await policy.toolReplay.prepareExecution('call-a-del', 'write_file', 'tenant-a:s1');
  await policy.toolReplay.prepareExecution('call-b-keep', 'write_file', 'tenant-b:s1');
  assert.equal(policy.toolReplay.hasCall('call-a-del'), true);
  assert.equal(policy.toolReplay.hasCall('call-b-keep'), true);
  assert.equal((await call('POST', '/sessions', { id: 'tenant-a:s1' }, authA)).status, 201);
  const delAgain = await call('DELETE', '/sessions/tenant-a:s1', undefined, authA);
  assert.equal(delAgain.status, 200);
  assert.equal(policy.toolReplay.hasCall('call-a-del'), false);
  assert.equal(policy.toolReplay.hasCall('call-b-keep'), true);

  await turns.close();
  await subagents.close();
  await scheduler.close();
  await approvals.close();
  await policy.close();
  await backend.close();
});
