import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { Storage } from '@deepseek-ai/dsh-storage';
import SystemPrompt from '@deepseek-ai/dsh-system-prompt';
import Tools, { type ToolDefinition, type ToolRegistry } from '@deepseek-ai/dsh-tools';

function makeRootRegistry(): ToolRegistry {
  const included: Array<Pick<ToolRegistry, 'get' | 'getAll'>> = [];
  return {
    register: () => () => {},
    include(source) {
      included.push(source);
      return () => {
        const idx = included.indexOf(source);
        if (idx >= 0) included.splice(idx, 1);
      };
    },
    get(name, scope) {
      for (const src of included) {
        const found = src.get(name, scope);
        if (found) return found;
      }
      return undefined;
    },
    getAll(scope) {
      const all: ToolDefinition[] = [];
      for (const src of included) {
        all.push(...src.getAll(scope));
      }
      return all;
    },
  };
}
import { DurablePolicyService, TOOL_REPLAY_BLOCKED_CODE } from '../src/durable-policy-plugin.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('real upstream @deepseek-ai/dsh-tools integrates with DurablePolicyService on tools/execute', async () => {
  const sql = createTestSqliteHandle();
  const backend1 = new DurableStorageBackend(sql);
  const ctx1 = new Context();

  await ctx1.plugin(Storage);
  const unreg1 = ctx1.storage.backend.register('durable', backend1);
  ctx1.provide('sessionProjections' as never, { register: async () => ({}) } as never);
  await ctx1.plugin(SystemPrompt);
  await ctx1.plugin(Tools);
  ctx1.tools.setRoot(makeRootRegistry());
  await ctx1.plugin(DurablePolicyService, {
    backendName: 'durable',
    defaultRetentionMs: 60_000,
    maxRequestIds: 100,
    unitName: 'dsh_durable_policy',
  });

  let readCalls = 0;
  let billingCalls = 0;

  ctx1.tools.register({
    name: 'read_item',
    description: 'Read an item',
    parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
    output: {
      schema: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
      render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
    },
    async execute(args) {
      readCalls += 1;
      return args;
    },
  });

  ctx1.tools.register({
    name: 'charge_credits',
    description: 'Charge credits',
    parameters: { type: 'object', properties: { amount: { type: 'number' } }, required: ['amount'] },
    output: {
      schema: { type: 'object', properties: { charged: { type: 'number' } }, required: ['charged'] },
      render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
    },
    async execute(args) {
      billingCalls += 1;
      const amount = (args as { amount: number }).amount;
      return { charged: amount };
    },
  });

  ctx1.durablePolicy.toolReplay.registerToolPolicy('read_item', { sideEffect: 'read' });
  ctx1.durablePolicy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });

  const controller = new AbortController();

  // 1. Normal execution through real ToolsService.execute()
  const readBatch = await ctx1.tools.execute({
    calls: [{ type: 'tool-call', id: 'c-read-1' as never, name: 'read_item', arguments: '{"id":"doc-1"}' }],
    signal: controller.signal,
  });
  assert.equal(readCalls, 1);
  assert.equal(readBatch.results[0]?.result.isError, false);

  // 2. Simulate an interrupted billing call left in-flight before crash/hibernation.
  await ctx1.durablePolicy.toolReplay.prepareExecution('c-bill-crash', 'charge_credits');

  await ctx1.fiber.dispose();
  unreg1();
  await backend1.close();

  // 3. Reopen fresh Context + ToolsService + DurablePolicyService on the same SQLite DB.
  const backend2 = new DurableStorageBackend(sql);
  const ctx2 = new Context();
  await ctx2.plugin(Storage);
  const unreg2 = ctx2.storage.backend.register('durable', backend2);
  ctx2.provide('sessionProjections' as never, { register: async () => ({}) } as never);
  await ctx2.plugin(SystemPrompt);
  await ctx2.plugin(Tools);
  ctx2.tools.setRoot(makeRootRegistry());
  await ctx2.plugin(DurablePolicyService, {
    backendName: 'durable',
    defaultRetentionMs: 60_000,
    maxRequestIds: 100,
    unitName: 'dsh_durable_policy',
  });

  ctx2.tools.register({
    name: 'charge_credits',
    description: 'Charge credits',
    parameters: { type: 'object', properties: { amount: { type: 'number' } }, required: ['amount'] },
    output: {
      schema: { type: 'object', properties: { charged: { type: 'number' } }, required: ['charged'] },
      render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
    },
    async execute(args) {
      billingCalls += 1;
      const amount = (args as { amount: number }).amount;
      return { charged: amount };
    },
  });
  ctx2.durablePolicy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });

  // Replaying c-bill-crash through real ToolsService.execute() is blocked by DurablePolicyService!
  const blockedBatch = await ctx2.tools.execute({
    calls: [{ type: 'tool-call', id: 'c-bill-crash' as never, name: 'charge_credits', arguments: '{"amount":50}' }],
    signal: controller.signal,
  });
  assert.equal(billingCalls, 0);
  assert.equal(blockedBatch.results[0]?.result.isError, true);
  if (blockedBatch.results[0]?.result.isError) {
    assert.equal(blockedBatch.results[0].result.error.info?.code, TOOL_REPLAY_BLOCKED_CODE);
  }

  // Reconcile and replay -> returns reconciled receipt without executing billing body.
  ctx2.durablePolicy.reconcilers.register({
    kind: 'billing',
    async reconcile(operationId) {
      return { ok: true, status: 'completed', receipt: { operationId, charged: 50 } };
    },
  });
  await ctx2.durablePolicy.reconcileToolCall('c-bill-crash', 'billing', 'tx-50');

  const reconciledBatch = await ctx2.tools.execute({
    calls: [{ type: 'tool-call', id: 'c-bill-crash' as never, name: 'charge_credits', arguments: '{"amount":50}' }],
    signal: controller.signal,
  });
  assert.equal(billingCalls, 0);
  assert.equal(reconciledBatch.results[0]?.result.isError, false);
  if (!reconciledBatch.results[0]?.result.isError) {
    assert.deepEqual(reconciledBatch.results[0]?.result.value, { operationId: 'tx-50', charged: 50 });
  }

  await ctx2.fiber.dispose();
  unreg2();
  await backend2.close();
  sql.close();
});
