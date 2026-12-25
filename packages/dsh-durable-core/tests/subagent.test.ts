import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq } from '@deepseek-ai/dsh-session';
import { Storage } from '@deepseek-ai/dsh-storage';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness } from '../src/harness.ts';
import type { DurableTraceEvent } from '../src/observer.ts';
import { createDurableTaskScheduler } from '../src/scheduler.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableSubagentCoordinator } from '../src/subagent.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('DurableSubagentCoordinator idempotently forks subagent across restarts and signals waiting parent on complete/fail', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });

  const parentId = SessionId('parent-session-1');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: parentId, createdAt: 1000, isSeeded: false });
  await h.append([
    { type: 'turn/start', seq: SessionSeq(0), time: 1000, data: { turn: 1 } },
    {
      type: 'user/message',
      seq: SessionSeq(1),
      time: 1000,
      surfaceOp: 'append',
      data: {
        id: 'msg-parent-1' as never,
        role: 'user',
        content: [{ type: 'text', text: 'Delegate subtask' }],
        source: { kind: 'user' },
      },
    },
  ]);
  await h.flush();
  await h.close();

  const trace: DurableTraceEvent[] = [];
  const observer = {
    onEvent(ev: DurableTraceEvent) {
      trace.push(ev);
    },
  };

  const scheduler1 = createDurableTaskScheduler({ backend, observer });
  await scheduler1.open();
  const subagents1 = createDurableSubagentCoordinator({
    backend,
    durableHarness: harness,
    scheduler: scheduler1,
    observer,
  });
  await subagents1.open();

  const first = await subagents1.spawn({
    parentSessionId: parentId,
    subagentKey: 'research-a',
    prompt: 'Analyze module A',
  });
  assert.equal(first.reused, false);
  assert.equal(first.record.status, 'running');
  assert.ok(first.waitTaskId !== undefined);

  // Verify child session was forked with origin: 'subagent' and inherited events closed cleanly.
  const childStat = await sp.stat(first.record.childSessionId);
  assert.ok(childStat !== undefined);
  assert.equal(childStat.header.origin, 'subagent');
  assert.equal(childStat.header.parentSession, parentId);

  // Simulate crash/hibernation & reopen on fresh instances.
  await subagents1.close();
  await scheduler1.close();

  const scheduler2 = createDurableTaskScheduler({ backend, observer });
  await scheduler2.open();
  const subagents2 = createDurableSubagentCoordinator({
    backend,
    durableHarness: harness,
    scheduler: scheduler2,
    observer,
  });
  await subagents2.open();

  // Re-spawning with the same (parentSessionId, subagentKey) reuses existing subagent without duplicating fork!
  const second = await subagents2.spawn({
    parentSessionId: parentId,
    subagentKey: 'research-a',
    prompt: 'Analyze module A',
  });
  assert.equal(second.reused, true);
  assert.equal(second.record.id, first.record.id);
  assert.equal(second.record.childSessionId, first.record.childSessionId);
  assert.equal(subagents2.listByParent(parentId).length, 1);

  // Completing the subagent transitions status and resolves parent wait_for_event task.
  const completed = await subagents2.complete(first.record.id, { summary: 'Module A ok' });
  assert.equal(completed.status, 'completed');
  assert.equal(scheduler2.listPending(parentId).length, 0);
  const waitTask = scheduler2.getTask(first.waitTaskId!);
  assert.equal(waitTask?.status, 'resolved');

  // Cannot complete or fail a terminal subagent twice.
  await assert.rejects(() => subagents2.complete(first.record.id, { summary: 'again' }), RangeError);
  await assert.rejects(() => subagents2.fail(first.record.id, 'late_err'), RangeError);

  // Spawn a second subagent and fail it.
  const third = await subagents2.spawn({
    parentSessionId: parentId,
    subagentKey: 'research-b',
    prompt: 'Analyze module B',
  });
  const failed = await subagents2.fail(third.record.id, 'timeout_b');
  assert.equal(failed.status, 'failed');
  assert.equal(failed.error, 'timeout_b');

  assert.ok(trace.some(e => e.kind === 'subagent_spawn' && e.reused === false));
  assert.ok(trace.some(e => e.kind === 'subagent_spawn' && e.reused === true));
  assert.ok(trace.some(e => e.kind === 'subagent_complete' && e.status === 'completed'));
  assert.ok(trace.some(e => e.kind === 'subagent_complete' && e.status === 'failed'));

  await subagents2.close();
  await scheduler2.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('DurableSubagentCoordinator enforces delegationDepth limit and drives autoRun child to wake waiting parent', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });

  const parentId = SessionId('parent-autorun-1');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: parentId, createdAt: 1000, isSeeded: false });
  await h.close();

  const scheduler = createDurableTaskScheduler({ backend });
  await scheduler.open();
  const keptAlive: Promise<unknown>[] = [];
  const subagents = createDurableSubagentCoordinator({
    backend,
    durableHarness: harness,
    sessionPersistence: sp,
    scheduler,
    keepAlive: work => keptAlive.push(work),
    maxDelegationDepth: 2,
    runChild: async record => {
      if (record.subagentKey === 'd1-fail') {
        throw new Error('child boom');
      }
      return { answer: `Completed child ${record.subagentKey}: ${record.prompt}` };
    },
  });
  await subagents.open();

  const depth1 = await subagents.spawn({
    parentSessionId: parentId,
    subagentKey: 'd1',
    prompt: 'Level 1',
    autoRun: true,
  });
  assert.equal(depth1.autoStarted, true);
  assert.equal(keptAlive.length, 1);
  await keptAlive[0];
  const completed = await subagents.run(depth1.record.id);
  assert.equal(completed.status, 'completed');
  assert.equal(scheduler.getTask(depth1.waitTaskId!)?.status, 'resolved');

  const failChild = await subagents.spawn({
    parentSessionId: parentId,
    subagentKey: 'd1-fail',
    prompt: 'Level 1 fail',
    autoRun: true,
  });
  assert.equal(keptAlive.length, 2);
  // keepAlive promise must resolve cleanly even when runChild throws (no unhandled rejection).
  await keptAlive[1];
  assert.equal(subagents.get(failChild.record.id)?.status, 'failed');

  const depth2 = await subagents.spawn({
    parentSessionId: depth1.record.childSessionId,
    subagentKey: 'd2',
    prompt: 'Level 2',
  });
  await assert.rejects(
    () =>
      subagents.spawn({
        parentSessionId: depth2.record.childSessionId,
        subagentKey: 'd3',
        prompt: 'Level 3 exceeds maxDelegationDepth=2',
      }),
    RangeError,
  );

  await subagents.close();
  await scheduler.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});
