import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, ToolCallRecovery } from '@deepseek-ai/dsh-session';
import { createNodeDurableRuntime } from '../src/node-runtime.ts';

test('Node WAL SQLite runtime survives full crash-restart recovery across all durable stores', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-durable-node-e2e-'));
  const filename = join(dir, 'runtime.sqlite');

  try {
    // 1. Boot Node runtime #1 over WAL SQLite file.
    const rt1 = await createNodeDurableRuntime({ filename });
    const sid = SessionId('node-sess-1');
    const handle1 = await rt1.sessionPersistence.create({
      version: SESSION_FORMAT_VERSION,
      id: sid,
      createdAt: 1_700_000_000_000,
      isSeeded: false,
    });
    await handle1.append([
      { type: 'turn/start', seq: SessionSeq(0), time: 1_700_000_000_001, data: { turn: 1 } },
      { type: 'step/start', seq: SessionSeq(1), time: 1_700_000_000_002, data: { turn: 1, step: 1 } },
      {
        type: 'assistant/message',
        seq: SessionSeq(2),
        time: 1_700_000_000_003,
        data: {
          turn: 1,
          step: 1,
          stream: [],
          message: {
            id: 'msg-1' as never,
            role: 'assistant',
            content: [{ type: 'tool-call', id: 'call-node-bill' as never, name: 'charge_credits', arguments: '{}' }],
            source: { kind: 'model', provider: 'deepseek', model: 'deepseek-chat' },
          } as never,
        },
        surfaceOp: 'append',
      },
      {
        type: 'tool/call',
        seq: SessionSeq(3),
        time: 1_700_000_000_004,
        data: { turn: 1, step: 1, callId: 'call-node-bill' as never, name: 'charge_credits', arguments: '{}' },
      },
    ]);

    assert.deepEqual(await rt1.policy.requests.begin('req-node-1', 'fp-node'), { kind: 'admitted' });
    rt1.policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
    assert.deepEqual(await rt1.policy.toolReplay.prepareExecution('call-node-bill', 'charge_credits'), {
      action: 'execute',
    });

    await rt1.credentials.set('deepseek:default' as never, 'sk-node-persisted');
    const approval = await rt1.approvals.issue({ v: 1, tool: 'deploy_prod' });

    await rt1.shutdown();

    // 2. Boot brand-new Node runtime #2 on the same SQLite file.
    const rt2 = await createNodeDurableRuntime({ filename });
    rt2.policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });

    const reopened = await rt2.sessionPersistence.open(sid, 'write');
    const readBack = await reopened.read(0);
    assert.equal(readBack.events.length, 4);

    const recovery = new ToolCallRecovery({ kind: 'interrupted' });
    for (const ev of readBack.events) recovery.observe(ev);
    assert.equal(recovery.results().length, 1);

    assert.deepEqual(await rt2.policy.requests.begin('req-node-1', 'fp-node'), {
      kind: 'duplicate',
      status: 'in-flight',
    });
    assert.deepEqual(await rt2.policy.toolReplay.prepareExecution('call-node-bill', 'charge_credits'), {
      action: 'block',
      reason: 'requires_reconciliation',
      sideEffect: 'billing',
      replay: 'never',
    });

    rt2.policy.reconcilers.register({
      kind: 'billing',
      async reconcile(operationId) {
        return { ok: true, status: 'completed', receipt: { operationId, settled: true } };
      },
    });
    const rec = await rt2.policy.reconcileToolCall('call-node-bill', 'billing', 'tx-node-1');
    assert.equal(rec.ok, true);
    assert.deepEqual(await rt2.policy.toolReplay.prepareExecution('call-node-bill', 'charge_credits'), {
      action: 'return_reconciled',
      receipt: { operationId: 'tx-node-1', settled: true },
    });

    assert.deepEqual(await rt2.credentials.resolve('deepseek:default' as never), {
      value: 'sk-node-persisted',
      source: 'host-storage',
    });

    await rt2.approvals.decide(approval.id, approval.token, 'approve');
    await rt2.approvals.redeem(approval.id, approval.token);

    await rt2.shutdown();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Node runtime shutdown cancels pending timers cleanly without firing after shutdown', async () => {
  const rt = await createNodeDurableRuntime();
  let fired = 0;
  rt.clock.createTimer(() => {
    fired += 1;
  }, 20);
  await rt.shutdown();
  await rt.shutdown();
  await new Promise(resolve => setTimeout(resolve, 45));
  assert.equal(fired, 0);
  await assert.rejects(() => rt.approvals.issue({ v: 1, tool: 'noop' }), /not open/);
});

test('Node runtime cleans up SQLite handle when partial boot fails', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-durable-node-failboot-'));
  const filename = join(dir, 'runtime.sqlite');
  try {
    await assert.rejects(
      () => createNodeDurableRuntime({ filename, policyConfig: { unitName: 'INVALID UNIT NAME!' } }),
    );
    const rt = await createNodeDurableRuntime({ filename });
    await rt.shutdown();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Node runtime re-arms volatile alarm for persisted pending tasks on cold restart', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-durable-node-rearm-'));
  const filename = join(dir, 'runtime.sqlite');
  try {
    const rt1 = await createNodeDurableRuntime({ filename });
    const sid = SessionId('rearm-sess');
    const h = await rt1.sessionPersistence.create({
      version: SESSION_FORMAT_VERSION,
      id: sid,
      createdAt: Date.now(),
      isSeeded: false,
    });
    await h.close();

    await rt1.scheduler.scheduleInterval(sid, {
      key: 'cold-rearm',
      intervalMs: 40,
      maxRuns: 1,
      payload: { marker: 'rearmed' },
    });
    await rt1.shutdown();

    let firedResolve!: (taskId: string) => void;
    const firedPromise = new Promise<string>(resolve => {
      firedResolve = resolve;
    });
    const rt2 = await createNodeDurableRuntime({
      filename,
      onScheduledTaskDue: task => {
        if (task.scheduleKey === 'cold-rearm') {
          firedResolve(task.id);
        }
      },
    });
    try {
      const firedTaskId = await Promise.race([
        firedPromise,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('Persisted schedule did not auto-fire after cold restart')), 1500),
        ),
      ]);
      assert.equal(typeof firedTaskId, 'string');
      assert.equal(rt2.scheduler.listPending(sid).length, 0);
    } finally {
      await rt2.shutdown();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Node runtime respects custom options.now clock without premature alarm firing or spin', async () => {
  const fixedNow = 10_000;
  let dueCalls = 0;
  const rt = await createNodeDurableRuntime({
    now: () => fixedNow,
    onScheduledTaskDue: () => {
      dueCalls += 1;
    },
  });
  try {
    const sid = SessionId('custom-clock-sess');
    await rt.scheduler.scheduleSleep(sid, 5_000);
    await new Promise(resolve => setTimeout(resolve, 25));
    assert.equal(dueCalls, 0);
    assert.equal(rt.scheduler.listPending(sid).length, 1);
  } finally {
    await rt.shutdown();
  }
});
