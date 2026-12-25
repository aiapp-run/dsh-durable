import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { Storage } from '@deepseek-ai/dsh-storage';
import {
  DurablePolicyService,
  TOOL_REPLAY_BLOCKED_CODE,
  UnknownToolCallError,
  applyDurableToolReplayHook,
  defaultReplayPolicyForSideEffect,
  openDurablePolicyRuntime,
} from '../src/durable-policy-plugin.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('RequestIdempotencyStore deduplicates retried requestIds across reopen', async () => {
  const sql = createTestSqliteHandle();
  const backend1 = new DurableStorageBackend(sql);
  const runtime1 = await openDurablePolicyRuntime(backend1);

  assert.deepEqual(await runtime1.requests.begin('req-1', 'hash-a'), { kind: 'admitted' });
  await runtime1.requests.complete('req-1', { sessionId: 's1', turn: 1 });
  await runtime1.close();
  await backend1.close();

  const backend2 = new DurableStorageBackend(sql);
  const runtime2 = await openDurablePolicyRuntime(backend2);

  assert.deepEqual(await runtime2.requests.begin('req-1', 'hash-a'), {
    kind: 'duplicate',
    status: 'completed',
    result: { sessionId: 's1', turn: 1 },
  });
  assert.deepEqual(await runtime2.requests.begin('req-1', 'hash-other'), {
    kind: 'conflict',
    reason: 'fingerprint_mismatch',
  });

  await runtime2.close();
  await backend2.close();
  sql.close();
});

test('ToolReplayPolicyRegistry enforces sideEffect -> replay policy and blocks billing replay until reconciled', async () => {
  assert.equal(defaultReplayPolicyForSideEffect('read'), 'auto');
  assert.equal(defaultReplayPolicyForSideEffect('write'), 'verify');
  assert.equal(defaultReplayPolicyForSideEffect('destructive'), 'never');
  assert.equal(defaultReplayPolicyForSideEffect('billing'), 'never');

  const sql = createTestSqliteHandle();
  const backend1 = new DurableStorageBackend(sql);
  const runtime1 = await openDurablePolicyRuntime(backend1);

  runtime1.toolReplay.registerToolPolicy('fs_read', { sideEffect: 'read' });
  runtime1.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });

  // Simulate crash mid-flight on both a read tool and a billing tool.
  assert.deepEqual(await runtime1.toolReplay.prepareExecution('call-read-1', 'fs_read'), { action: 'execute' });
  assert.deepEqual(await runtime1.toolReplay.prepareExecution('call-bill-1', 'charge_credits'), { action: 'execute' });
  await runtime1.close();
  await backend1.close();

  // After crash recovery:
  const backend2 = new DurableStorageBackend(sql);
  const runtime2 = await openDurablePolicyRuntime(backend2);
  runtime2.toolReplay.registerToolPolicy('fs_read', { sideEffect: 'read' });
  runtime2.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });

  // Read tool is safe to auto-replay.
  assert.deepEqual(await runtime2.toolReplay.prepareExecution('call-read-1', 'fs_read'), { action: 'execute' });

  // Billing tool is blocked until reconciled.
  const blocked = await runtime2.toolReplay.prepareExecution('call-bill-1', 'charge_credits');
  assert.deepEqual(blocked, {
    action: 'block',
    reason: 'requires_reconciliation',
    sideEffect: 'billing',
    replay: 'never',
  });

  // Verify Cordis middleware hook surfaces TOOL_REPLAY_BLOCKED.
  let registeredHandler: ((exec: never, next: () => Promise<never>) => Promise<unknown>) | undefined;
  const dispose = applyDurableToolReplayHook(
    {
      on(_event: unknown, listener: unknown) {
        registeredHandler = listener as never;
        return () => {};
      },
    } as never,
    runtime2.toolReplay,
  );
  assert.ok(registeredHandler);

  let innerCalled = false;
  const hookedResult = (await registeredHandler(
    { callId: 'call-bill-1', name: 'charge_credits' } as never,
    async () => {
      innerCalled = true;
      return {} as never;
    },
  )) as { isError: boolean; error?: { info?: { code?: string } } };

  assert.equal(innerCalled, false);
  assert.equal(hookedResult.isError, true);
  assert.equal(hookedResult.error?.info?.code, TOOL_REPLAY_BLOCKED_CODE);

  // Reconcile and re-evaluate -> returns reconciled receipt without executing body.
  await runtime2.toolReplay.markReconciled('call-bill-1', { ledgerTxId: 'tx-99', settled: true });
  const afterReconcile = (await registeredHandler(
    { callId: 'call-bill-1', name: 'charge_credits' } as never,
    async () => {
      innerCalled = true;
      return {} as never;
    },
  )) as { isError: boolean; value?: unknown };

  assert.equal(innerCalled, false);
  assert.equal(afterReconcile.isError, false);
  assert.deepEqual(afterReconcile.value, { ledgerTxId: 'tx-99', settled: true });

  dispose();
  await runtime2.close();
  await backend2.close();
  sql.close();
});

test('ExternalOperationReconcilerRegistry dispatches registered reconcilers and handles unknown kinds', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const runtime = await openDurablePolicyRuntime(backend);

  const unregister = runtime.reconcilers.register({
    kind: 'comfyui',
    async reconcile(operationId) {
      return { ok: true, status: 'completed', receipt: { operationId, promptId: 'p-1' } };
    },
  });

  assert.deepEqual(await runtime.reconcilers.reconcile('comfyui', 'op-1'), {
    ok: true,
    status: 'completed',
    receipt: { operationId: 'op-1', promptId: 'p-1' },
  });
  unregister();
  const missing = await runtime.reconcilers.reconcile('comfyui', 'op-1');
  assert.equal(missing.ok, false);
  assert.equal(missing.status, 'unknown');

  await runtime.close();
  await backend.close();
  sql.close();
});

test('RequestIdempotencyStore concurrent begin() admits strictly one caller', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const runtime = await openDurablePolicyRuntime(backend);

  const [first, second] = await Promise.all([
    runtime.requests.begin('race-1', 'fp-1'),
    runtime.requests.begin('race-1', 'fp-1'),
  ]);
  assert.deepEqual(first, { kind: 'admitted' });
  assert.deepEqual(second, { kind: 'duplicate', status: 'in-flight' });

  await runtime.close();
  await backend.close();
  sql.close();
});

test('ToolReplayPolicyRegistry blocks failed and throwing billing calls until reconciled, and DurablePolicyService wires Cordis', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const ctx = new Context();
  await ctx.plugin(Storage);
  const unregister = ctx.storage.backend.register('durable', backend);
  await ctx.plugin(DurablePolicyService, {
    backendName: 'durable',
    defaultRetentionMs: 60_000,
    maxRequestIds: 100,
    unitName: 'dsh_durable_policy',
  });

  ctx.durablePolicy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
  assert.deepEqual(await ctx.durablePolicy.toolReplay.prepareExecution('call-err-1', 'charge_credits'), {
    action: 'execute',
  });
  await ctx.durablePolicy.toolReplay.recordResult('call-err-1', {
    isError: true,
    content: [{ type: 'text', text: 'gateway timeout' }],
    error: { message: 'gateway timeout', info: { name: 'GatewayTimeoutError', code: 'GATEWAY_TIMEOUT' } },
  });
  assert.deepEqual(await ctx.durablePolicy.toolReplay.prepareExecution('call-err-1', 'charge_credits'), {
    action: 'block',
    reason: 'requires_reconciliation',
    sideEffect: 'billing',
    replay: 'never',
  });

  // Throwing execution leaves call in-flight and also blocks replay.
  assert.deepEqual(await ctx.durablePolicy.toolReplay.prepareExecution('call-throw-1', 'charge_credits'), {
    action: 'execute',
  });
  assert.deepEqual(await ctx.durablePolicy.toolReplay.prepareExecution('call-throw-1', 'charge_credits'), {
    action: 'block',
    reason: 'requires_reconciliation',
    sideEffect: 'billing',
    replay: 'never',
  });

  // Reconcile via reconcileToolCall helper and verify billing call unblocks with reconciled receipt.
  ctx.durablePolicy.reconcilers.register({
    kind: 'billing-ledger',
    async reconcile(operationId) {
      return { ok: true, status: 'completed', receipt: { operationId, settled: true } };
    },
  });
  const rec = await ctx.durablePolicy.reconcileToolCall('call-err-1', 'billing-ledger', 'op-bill-1');
  assert.equal(rec.ok, true);
  assert.deepEqual(await ctx.durablePolicy.toolReplay.prepareExecution('call-err-1', 'charge_credits'), {
    action: 'return_reconciled',
    receipt: { operationId: 'op-bill-1', settled: true },
  });

  await ctx.fiber.dispose();
  unregister();
  await backend.close();
  sql.close();
});

test('RequestIdempotencyStore evicts completed entries before active in-flight ones, and ToolReplayPolicyRegistry rejects empty callId', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const runtime = await openDurablePolicyRuntime(backend, { maxRequestIds: 2 });

  assert.deepEqual(await runtime.requests.begin('inflight-1', 'fp-1'), { kind: 'admitted' });
  assert.deepEqual(await runtime.requests.begin('done-2', 'fp-2'), { kind: 'admitted' });
  await runtime.requests.complete('done-2', { ok: true });
  assert.deepEqual(await runtime.requests.begin('req-3', 'fp-3'), { kind: 'admitted' });

  assert.deepEqual(await runtime.requests.begin('inflight-1', 'fp-1'), {
    kind: 'duplicate',
    status: 'in-flight',
  });

  await assert.rejects(
    () => runtime.toolReplay.prepareExecution('', 'charge_credits'),
    TypeError,
  );

  // Persisted read-tool error preserves error.info across backend reopen.
  runtime.toolReplay.registerToolPolicy('read_doc', { sideEffect: 'read' });
  await runtime.toolReplay.prepareExecution('call-read-err', 'read_doc');
  await runtime.toolReplay.recordResult('call-read-err', {
    isError: true,
    content: [{ type: 'text', text: 'not found' }],
    error: { message: 'not found', info: { name: 'NotFoundError', code: 'ENOENT' } },
  });
  await runtime.close();

  const reopened = await openDurablePolicyRuntime(backend);
  reopened.toolReplay.registerToolPolicy('read_doc', { sideEffect: 'read' });
  await reopened.toolReplay.prepareExecution('call-read-ok-err', 'read_doc');
  await reopened.toolReplay.recordResult('call-read-ok-err', {
    isError: true,
    content: [{ type: 'text', text: 'not found' }],
    error: { message: 'not found', info: { name: 'NotFoundError', code: 'ENOENT' } },
  });
  const verdict = await reopened.toolReplay.prepareExecution('call-read-err', 'read_doc');
  assert.equal(verdict.action, 'execute');

  await reopened.close();
  await backend.close();
  sql.close();
});

test('ToolReplayPolicyRegistry fails closed on corrupt completed billing rows and reconcileToolCall rejects unknown callId before invoking reconciler', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const unit = await backend.kv.open({
    name: 'dsh_durable_policy',
    version: 1,
    tables: ['requests', 'tool_calls'],
    hasGlobal: false,
  });
  await unit.putRecord('tool_calls', 'corrupt-completed-bill', {
    callId: 'corrupt-completed-bill',
    toolName: 'charge_credits',
    sideEffect: 'billing',
    replay: 'never',
    status: 'completed',
    updatedAt: 1000,
    result: { invalidShape: true },
  });
  await unit.close();

  const runtime = await openDurablePolicyRuntime(backend);
  runtime.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
  assert.deepEqual(await runtime.toolReplay.prepareExecution('corrupt-completed-bill', 'charge_credits'), {
    action: 'block',
    reason: 'requires_reconciliation',
    sideEffect: 'billing',
    replay: 'never',
  });

  let reconcilerCalled = false;
  runtime.reconcilers.register({
    kind: 'billing',
    async reconcile() {
      reconcilerCalled = true;
      return { ok: true, status: 'completed' };
    },
  });
  await assert.rejects(
    () => runtime.reconcileToolCall('never-seen-call', 'billing', 'op-1'),
    UnknownToolCallError,
  );
  assert.equal(reconcilerCalled, false);

  await runtime.close();
  await backend.close();
  sql.close();
});
