import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, ToolCallRecovery } from '@deepseek-ai/dsh-session';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness, type DurableHarnessEvent } from '../src/harness.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('DurableHarness submit deduplicates, isolates throwing subscribers, and records failures', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  const sessionPersistence = new DurableSessionPersistence(ctx, sql);
  const backend = new DurableStorageBackend(sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();

  const harness = createDurableHarness({ sessionPersistence, policy, approvals });
  const sid = SessionId('harness-s1');

  const received: DurableHarnessEvent[] = [];
  const otherSessionEvents: DurableHarnessEvent[] = [];
  const unsubThrows = harness.subscribe(() => {
    throw new Error('subscriber boom');
  });
  const unsubGood = harness.subscribeSession(sid, event => received.push(event));
  const unsubOther = harness.subscribeSession(SessionId('other'), event => otherSessionEvents.push(event));

  const first = await harness.submit({
    requestId: 'req-h1',
    fingerprint: 'fp-1',
    sessionId: sid,
    run: async () => ({ answer: 42 }),
  });
  assert.deepEqual(first, { status: 'executed', result: { answer: 42 } });

  const retry = await harness.submit({
    requestId: 'req-h1',
    fingerprint: 'fp-1',
    sessionId: sid,
    run: async () => {
      throw new Error('should not execute twice');
    },
  });
  assert.equal(retry.status, 'duplicate');
  if (retry.status === 'duplicate') {
    assert.deepEqual(retry.duplicate, { kind: 'duplicate', status: 'completed', result: { answer: 42 } });
  }

  await assert.rejects(
    () =>
      harness.submit({
        requestId: 'req-h2',
        fingerprint: 'fp-2',
        sessionId: sid,
        run: async () => {
          throw new TypeError('bad_input');
        },
      }),
    /bad_input/,
  );

  assert.equal(otherSessionEvents.length, 0);
  assert.deepEqual(
    received.map(e => e.kind),
    ['request_admitted', 'request_completed', 'request_admitted', 'request_failed'],
  );

  unsubThrows();
  unsubGood();
  unsubOther();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('DurableHarness forkSession closes open turns cleanly and recoverSession repairs crashed logs', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  const sessionPersistence = new DurableSessionPersistence(ctx, sql);
  const backend = new DurableStorageBackend(sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();

  const harness = createDurableHarness({ sessionPersistence, policy, approvals });
  const parentId = SessionId('parent-open');
  const parentHandle = await sessionPersistence.create({
    version: SESSION_FORMAT_VERSION,
    id: parentId,
    createdAt: 1000,
    isSeeded: false,
  });

  await parentHandle.append([
    { type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } },
    { type: 'step/start', seq: SessionSeq(1), time: 1002, data: { turn: 1, step: 1 } },
    {
      type: 'assistant/message',
      seq: SessionSeq(2),
      time: 1003,
      data: {
        turn: 1,
        step: 1,
        stream: [],
        message: {
          id: 'm1' as never,
          role: 'assistant',
          content: [{ type: 'tool-call', id: 'tc-1' as never, name: 'charge_credits', arguments: '{}' }],
          source: { kind: 'model', provider: 'deepseek', model: 'deepseek-chat' },
        } as never,
      },
      surfaceOp: 'append',
    },
    {
      type: 'tool/call',
      seq: SessionSeq(3),
      time: 1004,
      data: { turn: 1, step: 1, callId: 'tc-1' as never, name: 'charge_credits', arguments: '{}' },
    },
  ]);
  await parentHandle.flush();

  // Fork right in the middle of the open turn -> child seed must be balanced with zero dangling calls.
  const childId = SessionId('fork-child-1');
  const forked = await harness.forkSession({
    sourceSessionId: parentId,
    newSessionId: childId,
  });
  assert.equal(forked.inheritedEventCount, 4);
  assert.equal(forked.repairedToolCalls, 1);

  const childEvents = (await forked.handle.read(0)).events;
  assert.equal(childEvents.length, 7);
  assert.equal(childEvents[4]?.type, 'tool/result');
  assert.equal(childEvents[5]?.type, 'step/end');
  assert.equal(childEvents[6]?.type, 'turn/end');

  const checkChild = new ToolCallRecovery({ kind: 'forked' });
  for (const ev of childEvents) checkChild.observe(ev);
  assert.deepEqual(checkChild.results(), []);
  await forked.handle.close();

  // Close parent without closing its open turn (simulating crash), then recoverSession + applyRepair().
  await parentHandle.close();
  const recovered = await harness.recoverSession(parentId);
  assert.equal(recovered.interruptedToolCalls, 1);
  assert.equal(recovered.repairClosers.length, 3);
  await recovered.applyRepair();
  await recovered.handle.close();

  const secondRecover = await harness.recoverSession(parentId);
  assert.equal(secondRecover.interruptedToolCalls, 0);
  assert.deepEqual(secondRecover.repairClosers, []);
  await secondRecover.handle.close();

  // Re-open open turn to test idempotent concurrent applyRepair() and out-of-range fork atSeq.
  const writeParent = await sessionPersistence.open(parentId, 'write');
  await writeParent.append([
    { type: 'turn/start', seq: SessionSeq(7), time: 2000, data: { turn: 2 } },
  ]);
  await writeParent.close();

  await assert.rejects(
    () => harness.forkSession({ sourceSessionId: parentId, newSessionId: SessionId('bad-fork'), atSeq: 999 }),
    RangeError,
  );

  let recoverEvents = 0;
  const unsub = harness.subscribeSession(parentId, ev => {
    if (ev.kind === 'session_recovered') recoverEvents += 1;
  });
  const recConcurrent = await harness.recoverSession(parentId);
  await Promise.all([recConcurrent.applyRepair(), recConcurrent.applyRepair()]);
  await recConcurrent.applyRepair();
  assert.equal(recoverEvents, 1);
  unsub();
  await recConcurrent.handle.close();

  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('forkSession closes child write handle if entityStore.forkSessionEntities throws', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();

  const harness = createDurableHarness({
    sessionPersistence: sp,
    policy,
    approvals,
    entityStore: {
      async forkSessionEntities() {
        throw new Error('simulated entity fork failure');
      },
    },
  });

  const srcId = SessionId('fork-err-src');
  const dstId = SessionId('fork-err-dst');
  await (await sp.create({ version: SESSION_FORMAT_VERSION, id: srcId, createdAt: 1000, isSeeded: false })).close();

  await assert.rejects(
    () => harness.forkSession({ sourceSessionId: srcId, newSessionId: dstId }),
    /simulated entity fork failure/,
  );
  assert.equal(sp.isWriteOwned(dstId), false);

  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});
