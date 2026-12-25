import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { Storage } from '@deepseek-ai/dsh-storage';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness } from '../src/harness.ts';
import { DurableScheduleClock } from '../src/schedule-clock.ts';
import { createDurableTaskScheduler } from '../src/scheduler.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import {
  NoResumableTurnError,
  TurnAlreadyActiveError,
  TurnStepTimeoutError,
  createDurableTurnRunner,
} from '../src/turn-runner.ts';
import { SessionAlreadyOwnedError } from '@deepseek-ai/dsh-session-persistence';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('DurableTurnRunner executes multi-step turn, deduplicates retries, and persists valid session logs', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sessionPersistence = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const durableHarness = createDurableHarness({ sessionPersistence, policy, approvals });

  const sid = SessionId('turn-e2e-1');
  const h = await sessionPersistence.create({
    version: SESSION_FORMAT_VERSION,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await h.close();

  let modelCalls = 0;
  let toolCalls = 0;
  const streamedEvents: SessionEvent[] = [];
  const unsub = await durableHarness.events.subscribeWithCatchUp(sid, {
    afterSeq: 0,
    onEvent: ev => streamedEvents.push(ev),
  });

  const runner = createDurableTurnRunner({
    backend,
    sessionPersistence,
    durableHarness,
    policy,
    approvals,
    model: {
      async generateStep({ step }) {
        modelCalls += 1;
        if (step === 1) {
          return {
            text: 'Checking document',
            toolCalls: [{ callId: 'call-read-1', name: 'read_doc', arguments: '{"id":"doc-1"}' }],
          };
        }
        return { text: 'Document summary complete.' };
      },
    },
    tools: {
      async execute({ callId, name }) {
        toolCalls += 1;
        assert.equal(callId, 'call-read-1');
        assert.equal(name, 'read_doc');
        return {
          isError: false,
          value: { content: 'hello world' },
          content: [{ type: 'text', text: 'hello world' }],
        };
      },
    },
  });
  await runner.open();
  policy.toolReplay.registerToolPolicy('read_doc', { sideEffect: 'read' });

  const res = await runner.submitTurn({
    sessionId: sid,
    requestId: 'req-turn-1',
    prompt: 'Summarize doc-1',
  });
  assert.equal(res.status, 'completed');
  assert.equal(modelCalls, 2);
  assert.equal(toolCalls, 1);
  assert.equal(res.state.status, 'completed');
  assert.equal(res.state.turn, 1);
  assert.equal(res.state.step, 2);

  // Idempotent retry with same requestId + prompt returns duplicate without running model/tool.
  const dup = await runner.submitTurn({
    sessionId: sid,
    requestId: 'req-turn-1',
    prompt: 'Summarize doc-1',
  });
  assert.equal(dup.status, 'duplicate');
  assert.equal(modelCalls, 2);
  assert.equal(toolCalls, 1);

  // Conflicting fingerprint returns conflict duplicate.
  const conflict = await runner.submitTurn({
    sessionId: sid,
    requestId: 'req-turn-1',
    prompt: 'Different prompt',
  });
  assert.equal(conflict.status, 'duplicate');
  if (conflict.status === 'duplicate') {
    assert.equal(conflict.duplicate.kind, 'conflict');
  }

  // Re-open read handle to verify upstream validateStoredEvents accepts every persisted event.
  const readHandle = await sessionPersistence.open(sid, 'read');
  const stored = (await readHandle.read(0)).events;
  await readHandle.close();
  assert.equal(streamedEvents.length, stored.length);
  assert.deepEqual(
    stored.map(e => e.type),
    [
      'turn/start',
      'user/message',
      'step/start',
      'assistant/message',
      'tool/call',
      'tool/result',
      'step/end',
      'step/start',
      'assistant/message',
      'step/end',
      'turn/end',
    ],
  );

  await assert.rejects(() => runner.resumeTurn(sid), NoResumableTurnError);

  unsub();
  await runner.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('DurableTurnRunner blocks crashed billing tool on resume, avoids re-execution, and completes after reconcile', async () => {
  const sql = createTestSqliteHandle();
  const sid = SessionId('turn-crash-bill');

  // Phase 1: Simulate a crash right after tool/call + prepareExecution(in-flight) were persisted.
  {
    const ctx1 = new Context();
    await ctx1.plugin(Storage);
    const backend1 = new DurableStorageBackend(sql);
    const sp1 = new DurableSessionPersistence(ctx1, sql);
    const policy1 = await openDurablePolicyRuntime(backend1);
    const approvals1 = createDurableToolApprovalLedger(backend1);
    await approvals1.open();
    const harness1 = createDurableHarness({ sessionPersistence: sp1, policy: policy1, approvals: approvals1 });
    // Simulate an abrupt process crash right after persisting tool/call + in-flight toolReplay + running turn record.
    const h = await sp1.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: 1000, isSeeded: false });
    await h.append([
      { type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } },
      {
        type: 'user/message',
        seq: SessionSeq(1),
        time: 1001,
        surfaceOp: 'append',
        data: {
          id: 'u-crash-1' as never,
          role: 'user',
          content: [{ type: 'text', text: 'Charge 10' }],
          source: { kind: 'user' },
        },
      },
      { type: 'step/start', seq: SessionSeq(2), time: 1002, data: { turn: 1, step: 1 } },
      {
        type: 'assistant/message',
        seq: SessionSeq(3),
        time: 1003,
        surfaceOp: 'append',
        data: {
          turn: 1,
          step: 1,
          stream: [],
          message: {
            id: 'a-crash-1' as never,
            role: 'assistant',
            content: [{ type: 'tool-call', id: 'call-bill-crash' as never, name: 'charge_credits', arguments: '{"amount":10}' }],
            source: { kind: 'model', provider: 'mock', model: 'mock' },
          },
        },
      },
      {
        type: 'tool/call',
        seq: SessionSeq(4),
        time: 1003,
        data: {
          turn: 1,
          step: 1,
          callId: 'call-bill-crash' as never,
          name: 'charge_credits',
          arguments: '{"amount":10}',
        },
      },
    ]);
    await h.close();

    await policy1.requests.begin('req-bill-1', 'Charge 10');
    policy1.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
    await policy1.toolReplay.prepareExecution('call-bill-crash', 'charge_credits', sid);

    const unit = await backend1.kv.open({ name: 'dsh_durable_turns', version: 1, tables: ['turns'], hasGlobal: false });
    await unit.putRecord('turns', sid, {
      turnId: 'turn-crash-1',
      requestId: 'req-bill-1',
      sessionId: sid,
      turn: 1,
      step: 1,
      status: 'running',
      prompt: 'Charge 10',
      createdAt: 1001,
      updatedAt: 1003,
    });
    await unit.close();

    await approvals1.close();
    await policy1.close();
    await backend1.close();
    await ctx1.fiber.dispose();
  }

  // Phase 2: Reopen fresh runtime on same SQLite DB -> resumeTurn blocks billing tool, then completes after reconcile.
  const ctx2 = new Context();
  await ctx2.plugin(Storage);
  const backend2 = new DurableStorageBackend(sql);
  const sp2 = new DurableSessionPersistence(ctx2, sql);
  const policy2 = await openDurablePolicyRuntime(backend2);
  const approvals2 = createDurableToolApprovalLedger(backend2);
  await approvals2.open();
  const harness2 = createDurableHarness({ sessionPersistence: sp2, policy: policy2, approvals: approvals2 });

  let resumedExecCount = 0;
  const runner2 = createDurableTurnRunner({
    backend: backend2,
    sessionPersistence: sp2,
    durableHarness: harness2,
    policy: policy2,
    approvals: approvals2,
    model: {
      async generateStep({ step }) {
        assert.equal(step, 2);
        return { text: 'Billing reconciled and confirmed.' };
      },
    },
    tools: {
      async execute() {
        resumedExecCount += 1;
        throw new Error('must never re-execute blocked billing call');
      },
    },
  });
  await runner2.open();
  policy2.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });

  const blocked = await runner2.resumeTurn(sid);
  assert.equal(blocked.status, 'blocked_reconciliation');
  if (blocked.status === 'blocked_reconciliation') {
    assert.equal(blocked.callId, 'call-bill-crash');
  }
  assert.equal(resumedExecCount, 0);

  policy2.reconcilers.register({
    kind: 'billing',
    async reconcile(operationId) {
      return { ok: true, status: 'completed', receipt: { operationId, settled: true } };
    },
  });
  await policy2.reconcileToolCall('call-bill-crash', 'billing', 'tx-reconciled-1');

  const completed = await runner2.resumeTurn(sid);
  assert.equal(completed.status, 'completed');
  assert.equal(resumedExecCount, 0);

  await runner2.close();
  await approvals2.close();
  await policy2.close();
  await backend2.close();
  await ctx2.fiber.dispose();
  sql.close();
});

test('DurableTurnRunner pauses for tool approval, redacts token, and resumes via alarm clock', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });
  const clock = new DurableScheduleClock(
    { async setAlarm() {}, async deleteAlarm() {} },
    work => {
      void work;
    },
  );

  const sid = SessionId('turn-approval-1');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: 1000, isSeeded: false });
  await h.close();

  let executedDestructive = 0;
  const runner = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    clock,
    requireApproval(call, toolPolicy) {
      if (toolPolicy.sideEffect === 'destructive') {
        return { v: 1, tool: call.name };
      }
      return undefined;
    },
    model: {
      async generateStep({ step }) {
        if (step === 1) {
          return {
            text: 'Need approval to delete.',
            toolCalls: [{ callId: 'call-del-1', name: 'delete_bucket', arguments: '{"name":"tmp"}' }],
          };
        }
        return { text: 'Bucket deleted.' };
      },
    },
    tools: {
      async execute() {
        executedDestructive += 1;
        return { isError: false, value: { deleted: true }, content: [{ type: 'text', text: 'deleted' }] };
      },
    },
  });
  await runner.open();
  policy.toolReplay.registerToolPolicy('delete_bucket', { sideEffect: 'destructive' });

  const paused = await runner.submitTurn({
    sessionId: sid,
    requestId: 'req-del-1',
    prompt: 'Delete tmp bucket',
  });
  assert.equal(paused.status, 'awaiting_approval');
  assert.equal(executedDestructive, 0);

  const publicState = runner.getTurnState(sid);
  assert.ok(publicState?.pendingApproval);
  assert.equal('pendingApprovalToken' in (publicState as object), false);

  const pendingGrant = approvals.listPending()[0]!;
  assert.equal(pendingGrant.id, publicState.pendingApproval.approvalId);
  await approvals.decide(pendingGrant.id, pendingGrant.token, 'approve');

  // Schedule alarm wakeup and fire it.
  runner.scheduleResume(sid, 10);
  clock.fire();
  for (let i = 0; i < 40 && runner.getTurnState(sid)?.status !== 'completed'; i += 1) {
    await new Promise(resolve => setTimeout(resolve, 10));
  }

  const finalState = runner.getTurnState(sid);
  assert.equal(finalState?.status, 'completed');
  assert.equal(executedDestructive, 1);

  await runner.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('DurableTurnRunner rejects overlapping submitTurn, reports APPROVAL_EXPIRED on expired TTL, and preserves state on SessionAlreadyOwnedError', async () => {
  let fakeNow = 10_000;
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend, { now: () => fakeNow });
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals, now: () => fakeNow });

  const sid = SessionId('turn-audit-regressions');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: fakeNow, isSeeded: false });
  await h.close();

  const runner = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    now: () => fakeNow,
    requireApproval(call) {
      return { v: 1, tool: call.name, ttlMs: 100 };
    },
    model: {
      async generateStep({ step, events }) {
        if (step === 1) {
          return {
            text: 'Requesting approval with TTL',
            toolCalls: [{ callId: 'call-ttl-1', name: 'write_cfg', arguments: '{}' }],
          };
        }
        const lastToolResult = [...events].reverse().find(e => e.type === 'tool/result');
        assert.equal(lastToolResult?.type, 'tool/result');
        if (lastToolResult?.type === 'tool/result') {
          assert.equal(lastToolResult.data.error?.code, 'APPROVAL_EXPIRED');
        }
        return { text: 'Handled expired approval cleanly.' };
      },
    },
    tools: {
      async execute() {
        throw new Error('should not execute expired approval');
      },
    },
  });
  await runner.open();

  const paused = await runner.submitTurn({ sessionId: sid, requestId: 'req-ttl-1', prompt: 'Update cfg' });
  assert.equal(paused.status, 'awaiting_approval');

  // Submitting another turn while paused throws TurnAlreadyActiveError without wasting req-new-1.
  await assert.rejects(
    () => runner.submitTurn({ sessionId: sid, requestId: 'req-new-1', prompt: 'Interrupt' }),
    TurnAlreadyActiveError,
  );
  assert.equal(runner.getTurnState(sid)?.status, 'awaiting_approval');

  // Holding a write handle during resumeTurn throws SessionAlreadyOwnedError without marking the turn failed.
  const locked = await sp.open(sid, 'write');
  await assert.rejects(() => runner.resumeTurn(sid), SessionAlreadyOwnedError);
  assert.equal(runner.getTurnState(sid)?.status, 'awaiting_approval');
  await locked.close();

  // Advance clock past ttlMs=100 -> resumeTurn must record APPROVAL_EXPIRED (not APPROVAL_PENDING) and complete.
  fakeNow += 500;
  const completed = await runner.resumeTurn(sid);
  assert.equal(completed.status, 'completed');

  await runner.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('DurableTurnRunner streams ephemeral deltas, supports active/paused cancelTurn, and drains steer + follow_up queue', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });

  const sid = SessionId('turn-stream-queue-cancel');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: 1000, isSeeded: false });
  await h.close();

  const deltas: Array<{ channel: string; delta: string }> = [];
  const unsubDelta = harness.events.subscribeDeltas(sid, d => {
    deltas.push({ channel: d.channel, delta: d.delta });
  });

  let releaseCancelModel!: () => void;
  const cancelModelStarted = new Promise<void>(resolve => {
    releaseCancelModel = resolve;
  });

  const seenSteerPrompts: string[] = [];
  const runner = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    model: {
      async generateStep({ step, events, signal, onDelta }) {
        if (events.some(e => e.type === 'user/message' && JSON.stringify(e).includes('cancel me'))) {
          onDelta?.({ channel: 'text', delta: 'partial ' });
          releaseCancelModel();
          await new Promise<void>((_resolve, reject) => {
            signal?.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
          });
        }
        for (const ev of events) {
          if (ev.type === 'user/message') {
            const txt = ev.data.content.map(c => (c.type === 'text' ? c.text : '')).join('');
            if (txt.startsWith('STEER:') && !seenSteerPrompts.includes(txt)) {
              seenSteerPrompts.push(txt);
            }
          }
        }
        if (step === 1 && !events.some(e => e.type === 'user/message' && JSON.stringify(e).includes('FOLLOWUP:'))) {
          onDelta?.({ channel: 'reasoning', delta: 'thinking...' });
          onDelta?.({ channel: 'text', delta: 'running tool' });
          return {
            text: 'Running read tool',
            toolCalls: [{ callId: 'call-q-1', name: 'read_item', arguments: '{}' }],
          };
        }
        return { text: 'Done.' };
      },
    },
    tools: {
      async execute() {
        await runner.enqueueInput({ sessionId: sid, requestId: 'req-steer-1', prompt: 'STEER: check X too', mode: 'steer' });
        await runner.enqueueInput({ sessionId: sid, requestId: 'req-follow-1', prompt: 'FOLLOWUP: next turn', mode: 'follow_up' });
        return { isError: false, value: { ok: true }, content: [{ type: 'text', text: 'ok' }] };
      },
    },
  });
  await runner.open();
  policy.toolReplay.registerToolPolicy('read_item', { sideEffect: 'read' });

  // 1. Run turn 1 -> streams deltas, injects steer before step 2, then auto-drains follow_up as turn 2!
  const outcome = await runner.submitTurn({ sessionId: sid, requestId: 'req-main-1', prompt: 'Start main' });
  assert.equal(outcome.status, 'completed');
  assert.equal(outcome.state.turn, 2);
  assert.deepEqual(seenSteerPrompts, ['STEER: check X too']);
  assert.deepEqual(runner.listQueue(sid), []);
  assert.ok(deltas.some(d => d.channel === 'reasoning' && d.delta === 'thinking...'));

  // 2. Cancel an actively running turn via cancelTurn().
  const activePromise = runner.submitTurn({ sessionId: sid, requestId: 'req-cancel-1', prompt: 'cancel me' });
  await cancelModelStarted;
  const cancelRes = await runner.cancelTurn(sid, 'user_stop');
  assert.equal(cancelRes.cancelled, true);
  const activeOutcome = await activePromise;
  assert.equal(activeOutcome.status, 'cancelled');
  assert.equal(runner.getTurnState(sid)?.status, 'cancelled');

  const readHandle = await sp.open(sid, 'read');
  const allEvents = (await readHandle.read(0)).events;
  await readHandle.close();
  const lastEvent = allEvents[allEvents.length - 1];
  assert.equal(lastEvent?.type, 'turn/end');
  if (lastEvent?.type === 'turn/end') {
    assert.equal(lastEvent.data.reason.kind, 'aborted');
  }

  unsubDelta();
  await runner.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('DurableTurnRunner scheduleResume cancellation cancels scheduler task and concurrent enqueueInput respects capacity', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });
  const scheduler = createDurableTaskScheduler({ backend });
  await scheduler.open();

  const sid = SessionId('turn-schedule-cancel');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: 1000, isSeeded: false });
  await h.close();

  const runner = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    scheduler,
    model: {
      async generateStep() {
        return { text: 'ok' };
      },
    },
    tools: {
      async execute() {
        return { isError: false, value: null, content: [{ type: 'text', text: 'ok' }] };
      },
    },
  });
  await runner.open();

  // Cancel immediately before scheduleResumeTurn finishes resolving.
  const cancelScheduled = runner.scheduleResume(sid, 100);
  cancelScheduled();
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(scheduler.listPending(sid).length, 0);

  // Concurrent enqueueInput bursts stay serialized and respect MAX_QUEUE_PER_SESSION (64).
  const results = await Promise.allSettled(
    Array.from({ length: 70 }, (_, idx) =>
      runner.enqueueInput({
        sessionId: sid,
        requestId: `req-burst-${idx}`,
        prompt: `Prompt ${idx}`,
      }),
    ),
  );
  const fulfilled = results.filter(r => r.status === 'fulfilled');
  const rejected = results.filter(r => r.status === 'rejected');
  assert.equal(fulfilled.length, 64);
  assert.equal(rejected.length, 6);
  assert.equal(runner.listQueue(sid).length, 64);

  await runner.close();
  await scheduler.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('DurableTurnRunner supports sleep and waitForEvent suspension across restart, plus hard stepTimeoutMs', async () => {
  let fakeNow = 100_000;
  const sql = createTestSqliteHandle();

  // Phase 1: Turn triggers tool sleep -> suspends -> closes runtime (simulating DO cold eviction).
  const sidSleep = SessionId('turn-sleep-1');
  let toolExecCount = 0;
  {
    const ctx1 = new Context();
    await ctx1.plugin(Storage);
    const backend1 = new DurableStorageBackend(sql);
    const sp1 = new DurableSessionPersistence(ctx1, sql);
    const policy1 = await openDurablePolicyRuntime(backend1);
    const approvals1 = createDurableToolApprovalLedger(backend1, { now: () => fakeNow });
    await approvals1.open();
    const harness1 = createDurableHarness({ sessionPersistence: sp1, policy: policy1, approvals: approvals1, now: () => fakeNow });
    const scheduler1 = createDurableTaskScheduler({ backend: backend1, now: () => fakeNow });
    await scheduler1.open();

    const h = await sp1.create({ version: SESSION_FORMAT_VERSION, id: sidSleep, createdAt: fakeNow, isSeeded: false });
    await h.close();

    const runner1 = createDurableTurnRunner({
      backend: backend1,
      sessionPersistence: sp1,
      durableHarness: harness1,
      policy: policy1,
      approvals: approvals1,
      scheduler: scheduler1,
      now: () => fakeNow,
      model: {
        async generateStep({ step }) {
          if (step === 1) {
            return {
              text: 'Sleeping before checking',
              toolCalls: [{ callId: 'call-sleep-1', name: 'wait_a_bit', arguments: '{}' }],
            };
          }
          return { text: 'Woke up and finished.' };
        },
      },
      tools: {
        async execute() {
          toolExecCount += 1;
          return {
            suspended: true,
            suspension: { kind: 'sleep', delayMs: 500, payload: { reason: 'cooldown' } },
          };
        },
      },
    });
    await runner1.open();

    const paused = await runner1.submitTurn({ sessionId: sidSleep, requestId: 'req-sleep-1', prompt: 'Sleep and continue' });
    assert.equal(paused.status, 'sleeping');
    assert.equal(toolExecCount, 1);

    await runner1.close();
    await scheduler1.close();
    await approvals1.close();
    await policy1.close();
    await backend1.close();
    await ctx1.fiber.dispose();
  }

  // Phase 2: Reopen fresh runtime after time advances -> processDueTasks wakes and resumes turn without re-running tool!
  {
    fakeNow += 600;
    const ctx2 = new Context();
    await ctx2.plugin(Storage);
    const backend2 = new DurableStorageBackend(sql);
    const sp2 = new DurableSessionPersistence(ctx2, sql);
    const policy2 = await openDurablePolicyRuntime(backend2);
    const approvals2 = createDurableToolApprovalLedger(backend2, { now: () => fakeNow });
    await approvals2.open();
    const harness2 = createDurableHarness({ sessionPersistence: sp2, policy: policy2, approvals: approvals2, now: () => fakeNow });

    let runner2Ref: ReturnType<typeof createDurableTurnRunner> | undefined;
    const scheduler2 = createDurableTaskScheduler({
      backend: backend2,
      now: () => fakeNow,
      onTaskDue: async task => {
        if (task.kind === 'sleep' && runner2Ref !== undefined) {
          await runner2Ref.resumeTurn(task.sessionId);
        }
      },
    });
    await scheduler2.open();

    const runner2 = createDurableTurnRunner({
      backend: backend2,
      sessionPersistence: sp2,
      durableHarness: harness2,
      policy: policy2,
      approvals: approvals2,
      scheduler: scheduler2,
      now: () => fakeNow,
      model: {
        async generateStep({ step, events }) {
          if (step === 1) {
            return { text: 'unexpected step 1' };
          }
          const toolRes = [...events].reverse().find(e => e.type === 'tool/result');
          assert.ok(toolRes?.type === 'tool/result');
          assert.ok(JSON.stringify(toolRes.data.message.content).includes('cooldown'));
          return { text: 'Woke up and finished.' };
        },
      },
      tools: {
        async execute() {
          toolExecCount += 1;
          return { isError: false, value: {}, content: [{ type: 'text', text: '{}' }] };
        },
      },
    });
    runner2Ref = runner2;
    await runner2.open();

    // Before due task fires, resumeTurn keeps sleeping.
    const due = await scheduler2.processDueTasks();
    assert.equal(due.length, 1);
    assert.equal(runner2.getTurnState(sidSleep)?.status, 'completed');
    assert.equal(toolExecCount, 1);
    await runner2.close();

    // Also test waitForEvent + signalEvent and stepTimeoutMs hard timeout on an uncooperative model adapter.
    const sidWait = SessionId('turn-wait-1');
    const hw = await sp2.create({ version: SESSION_FORMAT_VERSION, id: sidWait, createdAt: fakeNow, isSeeded: false });
    await hw.close();

    const runnerWait = createDurableTurnRunner({
      backend: backend2,
      sessionPersistence: sp2,
      durableHarness: harness2,
      policy: policy2,
      approvals: approvals2,
      scheduler: scheduler2,
      stepTimeoutMs: 25,
      now: () => fakeNow,
      model: {
        async generateStep({ step, events }) {
          const lastUser = [...events].reverse().find(e => e.type === 'user/message');
          if (lastUser !== undefined && JSON.stringify(lastUser).includes('hang forever')) {
            return new Promise<never>(() => {});
          }
          if (lastUser !== undefined && !JSON.stringify(lastUser).includes('Wait hook')) {
            return { text: 'Ok.' };
          }
          if (step === 1) {
            return {
              text: 'Waiting for webhook',
              toolCalls: [{ callId: 'call-wait-1', name: 'await_hook', arguments: '{}' }],
            };
          }
          const toolRes = [...events].reverse().find(e => e.type === 'tool/result');
          assert.ok(toolRes?.type === 'tool/result');
          assert.ok(JSON.stringify(toolRes.data.message.content).includes('paid-42'));
          return { text: 'Webhook received.' };
        },
      },
      tools: {
        async execute() {
          return {
            suspended: true,
            suspension: { kind: 'wait_for_event', eventKey: 'webhook:paid', timeoutMs: 10_000 },
          };
        },
      },
    });
    await runnerWait.open();

    const waiting = await runnerWait.submitTurn({ sessionId: sidWait, requestId: 'req-wait-1', prompt: 'Wait hook' });
    assert.equal(waiting.status, 'waiting_for_event');
    await scheduler2.signalEvent(sidWait, 'webhook:paid', { orderId: 'paid-42' });
    const resumed = await runnerWait.resumeTurn(sidWait);
    assert.equal(resumed.status, 'completed');

    // Hard stepTimeoutMs aborts hanging model adapter that ignores AbortSignal, closes open turn, and frees session lock.
    await assert.rejects(
      () => runnerWait.submitTurn({ sessionId: sidWait, requestId: 'req-hang-1', prompt: 'hang forever' }),
      TurnStepTimeoutError,
    );
    assert.equal(runnerWait.getTurnState(sidWait)?.status, 'failed');

    // Subsequent turn on the same session succeeds cleanly without TurnAlreadyActiveError,
    // and close() -> open() does not duplicate queued inputs.
    await runnerWait.enqueueInput({ sessionId: sidWait, requestId: 'q-reopen', prompt: 'queued before reopen' });
    await runnerWait.close();
    await runnerWait.open();
    assert.equal(runnerWait.listQueue(sidWait).length, 1);

    const afterTimeout = await runnerWait.submitTurn({
      sessionId: sidWait,
      requestId: 'req-after-timeout',
      prompt: 'Recover after timeout',
    });
    assert.equal(afterTimeout.status, 'completed');
    assert.equal(runnerWait.listQueue(sidWait).length, 0);

    await runnerWait.close();
    await scheduler2.close();
    await approvals2.close();
    await policy2.close();
    await backend2.close();
    await ctx2.fiber.dispose();
  }

  sql.close();
});

test('DurableTurnRunner cancelTurn closes dangling tool/call with synthetic tool/result before step/end and turn/end', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });

  const sid = SessionId('cancel-approval-call');
  await (await sp.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: 1000, isSeeded: false })).close();

  const runner = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    requireApproval: call => ({ v: 1, tool: call.name }),
    model: {
      async generateStep({ turn }) {
        if (turn === 1) {
          return {
            text: 'Requesting approval',
            toolCalls: [{ callId: 'call-cancel-1', name: 'delete_prod', arguments: '{}' }],
          };
        }
        return { text: 'Second turn succeeded.' };
      },
    },
    tools: {
      async execute() {
        return { isError: false, value: { ok: true }, content: [{ type: 'text', text: '{}' }] };
      },
    },
  });
  await runner.open();

  const paused = await runner.submitTurn({ sessionId: sid, requestId: 'req-c1', prompt: 'Delete it' });
  assert.equal(paused.status, 'awaiting_approval');

  const cancelled = await runner.cancelTurn(sid, 'user_abort');
  assert.equal(cancelled.cancelled, true);
  assert.equal(cancelled.state?.status, 'cancelled');

  const rh = await sp.open(sid, 'read');
  const events = (await rh.read(0)).events;
  await rh.close();

  const toolCallIdx = events.findIndex(e => e.type === 'tool/call' && e.data.callId === 'call-cancel-1');
  const toolResultIdx = events.findIndex(
    e => e.type === 'tool/result' && e.data.message.toolCallId === 'call-cancel-1',
  );
  const stepEndIdx = events.findIndex(e => e.type === 'step/end');
  const turnEndIdx = events.findIndex(e => e.type === 'turn/end');

  assert.ok(toolCallIdx >= 0);
  assert.ok(toolResultIdx > toolCallIdx);
  assert.ok(stepEndIdx > toolResultIdx);
  assert.ok(turnEndIdx > stepEndIdx);
  const resultEv = events[toolResultIdx]!;
  assert.equal(resultEv.type, 'tool/result');
  if (resultEv.type === 'tool/result') {
    assert.equal(resultEv.data.message.isError, true);
  }

  const nextTurn = await runner.submitTurn({ sessionId: sid, requestId: 'req-c2', prompt: 'Continue cleanly' });
  assert.equal(nextTurn.status, 'completed');

  await runner.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});
