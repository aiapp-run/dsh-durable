import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId } from '@deepseek-ai/dsh-session';
import { StorageError } from '@deepseek-ai/dsh-storage';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness } from '../src/harness.ts';
import { createDurableTaskScheduler } from '../src/scheduler.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableSubagentCoordinator } from '../src/subagent.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createDurableTurnRunner } from '../src/turn-runner.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('IndexedDurableStorageBackend supports getRecord, listRecords prefix/limit, and countRecords', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const unit = await backend.kv.open({
    name: 'idx_unit',
    version: 1,
    tables: ['items'],
    hasGlobal: false,
  });
  await unit.putRecord('items', 'a:1', { n: 1 });
  await unit.putRecord('items', 'a:2', { n: 2 });
  await unit.putRecord('items', 'b:1', { n: 3 });

  assert.deepEqual(backend.getRecord('idx_unit', 'items', 'a:2'), { n: 2 });
  assert.equal(backend.getRecord('idx_unit', 'items', 'missing'), undefined);
  assert.equal(backend.countRecords('idx_unit', 'items'), 3);
  assert.deepEqual(backend.listRecords('idx_unit', 'items', { keyPrefix: 'a:' }), {
    'a:1': { n: 1 },
    'a:2': { n: 2 },
  });
  assert.deepEqual(backend.listRecords('idx_unit', 'items', { limit: 2 }), {
    'a:1': { n: 1 },
    'a:2': { n: 2 },
  });

  await unit.close();
  await backend.close();
  assert.throws(
    () => backend.getRecord('idx_unit', 'items', 'a:1'),
    (err: unknown) => err instanceof StorageError && err.code === 'closed',
  );
  assert.throws(
    () => backend.listRecords('idx_unit', 'items'),
    (err: unknown) => err instanceof StorageError && err.code === 'closed',
  );
  assert.throws(
    () => backend.countRecords('idx_unit', 'items'),
    (err: unknown) => err instanceof StorageError && err.code === 'closed',
  );
  assert.throws(
    () => backend.isActiveIndexInitialized('idx_unit', 'items'),
    (err: unknown) => err instanceof StorageError && err.code === 'closed',
  );
  await assert.rejects(
    () => backend.markActiveIndexInitialized('idx_unit', 'items', []),
    (err: unknown) => err instanceof StorageError && err.code === 'closed',
  );
  assert.throws(
    () => backend.setRecordActive('idx_unit', 'items', 'a:1', true),
    (err: unknown) => err instanceof StorageError && err.code === 'closed',
  );
  assert.throws(
    () => backend.listActiveRecords('idx_unit', 'items'),
    (err: unknown) => err instanceof StorageError && err.code === 'closed',
  );
  sql.close();
});

test('Working-set eviction keeps terminal turns, tasks, and subagents out of RAM while serving SQLite lookups, reuse, purge, and GC', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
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
  const turnRunner = createDurableTurnRunner({
    backend,
    sessionPersistence,
    durableHarness,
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
        return { isError: false, value: { ok: true }, content: [{ type: 'text', text: 'ok' }] };
      },
    },
  });
  await turnRunner.open();

  for (let i = 0; i < 20; i += 1) {
    const sid = SessionId(`ws-s-${i}`);
    const h = await sessionPersistence.create({
      version: SESSION_FORMAT_VERSION,
      id: sid,
      createdAt: 100 + i,
      isSeeded: false,
    });
    await h.close();
    const out = await turnRunner.submitTurn({ sessionId: sid, requestId: `req-${i}`, prompt: `hi ${i}` });
    assert.equal(out.status, 'completed');

    const w = await scheduler.waitForEvent(sid, `ev-${i}`);
    await scheduler.signalEvent(sid, `ev-${i}`, { i });
    assert.equal(scheduler.getTask(w.id)?.status, 'resolved');

    if (i < 10) {
      const sp = await subagents.spawn({ parentSessionId: sid, subagentKey: `sub-${i}`, prompt: 'child', registerWait: false });
      await subagents.complete(sp.record.id, { done: i });
    }
  }

  // Leave 1 active pending task and 1 running subagent.
  const activeSid = SessionId('ws-s-0');
  await scheduler.waitForEvent(activeSid, 'still-pending');
  await subagents.spawn({ parentSessionId: activeSid, subagentKey: 'sub-active', prompt: 'running', registerWait: false });

  assert.equal(turnRunner.getWorkingSetStats().activeCount, 0);
  assert.equal(turnRunner.getWorkingSetStats().storedCount, 20);
  assert.equal(scheduler.getWorkingSetStats().activeCount, 1);
  assert.equal(scheduler.getWorkingSetStats().storedCount, 21);
  assert.equal(subagents.getWorkingSetStats().activeCount, 1);
  assert.equal(subagents.getWorkingSetStats().storedCount, 11);

  // Close & re-open to simulate cold boot; verify active counts stay bounded and SQLite queries work.
  await turnRunner.close();
  await subagents.close();
  await scheduler.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();

  const ctx2 = new Context();
  const backend2 = new DurableStorageBackend(sql);
  const sp2 = new DurableSessionPersistence(ctx2, sql);
  const pol2 = await openDurablePolicyRuntime(backend2);
  const app2 = createDurableToolApprovalLedger(backend2);
  await app2.open();
  const dh2 = createDurableHarness({ sessionPersistence: sp2, policy: pol2, approvals: app2 });
  const sch2 = createDurableTaskScheduler({ backend: backend2, maxHistoryRecords: 5 });
  await sch2.open();
  const sub2 = createDurableSubagentCoordinator({ backend: backend2, durableHarness: dh2, sessionPersistence: sp2, scheduler: sch2, maxHistoryRecords: 3 });
  await sub2.open();
  const tr2 = createDurableTurnRunner({
    backend: backend2,
    sessionPersistence: sp2,
    durableHarness: dh2,
    policy: pol2,
    approvals: app2,
    scheduler: sch2,
    maxHistoryRecords: 5,
    model: { async generateStep() { return { text: 'ok' }; } },
    tools: { async execute() { return { isError: false, value: {}, content: [{ type: 'text', text: 'ok' }] }; } },
  });
  await tr2.open();

  // GC ran on open(): terminal counts pruned to maxHistoryRecords while active records stay intact.
  assert.equal(tr2.getWorkingSetStats().activeCount, 0);
  assert.equal(tr2.getWorkingSetStats().storedCount, 5);
  assert.equal(tr2.getWorkingSetStats().coldBootMode, 'indexed-active');
  assert.equal(tr2.getWorkingSetStats().coldBootLoadedRows, 0);
  assert.equal(sch2.getWorkingSetStats().activeCount, 1);
  assert.equal(sch2.getWorkingSetStats().storedCount, 6);
  assert.equal(sch2.getWorkingSetStats().coldBootMode, 'indexed-active');
  assert.equal(sch2.getWorkingSetStats().coldBootLoadedRows, 1);
  assert.equal(sub2.getWorkingSetStats().activeCount, 1);
  assert.equal(sub2.getWorkingSetStats().storedCount, 4);
  assert.equal(sub2.getWorkingSetStats().coldBootMode, 'indexed-active');
  assert.equal(sub2.getWorkingSetStats().coldBootLoadedRows, 1);

  // Check SQLite-backed reads & idempotent subagent reuse from disk.
  const latestTurn = tr2.getTurnState(SessionId('ws-s-19'));
  assert.equal(latestTurn?.status, 'completed');
  assert.ok(sch2.listTasks(activeSid).length >= 1);
  const retainedSub = sub2.listAll().find(r => r.status === 'completed');
  assert.ok(retainedSub);
  const reused = await sub2.spawn({
    parentSessionId: retainedSub.parentSessionId,
    subagentKey: retainedSub.subagentKey,
    prompt: 'child',
    registerWait: false,
  });
  assert.equal(reused.reused, true);
  assert.equal(reused.record.id, retainedSub.id);

  // purgeSession deletes persisted terminal rows too.
  await tr2.purgeSession(SessionId('ws-s-19'));
  assert.equal(tr2.getTurnState(SessionId('ws-s-19')), undefined);

  await tr2.close();
  await sub2.close();
  await sch2.close();
  await app2.close();
  await pol2.close();
  await backend2.close();
  await ctx2.fiber.dispose();
  sql.close();
});

test('O(active) cold boot upgrades legacy SQLite rows cleanly and self-heals stale active keys after crashes', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  const backend = new DurableStorageBackend(sql);
  const unitName = 'dsh_durable_scheduler';
  // Seed legacy dsh_storage_records directly without touching dsh_storage_active_meta.
  sql.sql.exec('INSERT INTO dsh_storage_units(name, version, global_value) VALUES(?, 1, NULL)', unitName);
  sql.sql.exec(
    'INSERT INTO dsh_storage_records(unit, tab, key, value) VALUES(?, ?, ?, ?)',
    unitName,
    'tasks',
    'legacy-done',
    JSON.stringify({
      id: 'legacy-done',
      kind: 'sleep',
      sessionId: 's-1',
      status: 'resolved',
      wakeAt: 100,
      createdAt: 50,
      updatedAt: 100,
    }),
  );
  sql.sql.exec(
    'INSERT INTO dsh_storage_records(unit, tab, key, value) VALUES(?, ?, ?, ?)',
    unitName,
    'tasks',
    'legacy-pending',
    JSON.stringify({
      id: 'legacy-pending',
      kind: 'sleep',
      sessionId: 's-1',
      status: 'pending',
      wakeAt: 999999,
      createdAt: 50,
      updatedAt: 50,
    }),
  );

  // First boot on legacy DB uses full-scan and backfills active index with only 'legacy-pending'.
  const sch1 = createDurableTaskScheduler({ backend, unitName });
  await sch1.open();
  assert.deepEqual(sch1.getWorkingSetStats(), {
    activeCount: 1,
    storedCount: 2,
    coldBootMode: 'full-scan',
    coldBootLoadedRows: 2,
  });
  await sch1.close();
  await backend.close();

  // Second boot uses indexed-active and loads only the 1 active row.
  const backend2 = new DurableStorageBackend(sql);
  const sch2 = createDurableTaskScheduler({ backend: backend2, unitName });
  await sch2.open();
  assert.deepEqual(sch2.getWorkingSetStats(), {
    activeCount: 1,
    storedCount: 2,
    coldBootMode: 'indexed-active',
    coldBootLoadedRows: 1,
  });
  await sch2.cancelTask('legacy-pending');
  await sch2.close();
  await backend2.close();

  // Simulate crash between putRecord(terminal) and setRecordActive(..., false): manually re-mark terminal row active.
  const backend3 = new DurableStorageBackend(sql);
  backend3.setRecordActive(unitName, 'tasks', 'legacy-done', true);
  const sch3 = createDurableTaskScheduler({ backend: backend3, unitName });
  await sch3.open();
  assert.equal(sch3.getWorkingSetStats().activeCount, 0);
  assert.equal(sch3.getWorkingSetStats().coldBootMode, 'indexed-active');
  await sch3.close();
  await backend3.close();

  // Fourth boot confirms stale key was self-healed on sch3.open(): 0 rows loaded.
  const backend4 = new DurableStorageBackend(sql);
  const sch4 = createDurableTaskScheduler({ backend: backend4, unitName });
  await sch4.open();
  assert.deepEqual(sch4.getWorkingSetStats(), {
    activeCount: 0,
    storedCount: 2,
    coldBootMode: 'indexed-active',
    coldBootLoadedRows: 0,
  });
  await sch4.close();
  await backend4.close();
  await ctx.fiber.dispose();
  sql.close();
});
