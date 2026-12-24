import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { DurableObjectState, DurableObjectStorage } from '@cloudflare/workers-types';
import { Context } from '@deepseek-ai/cordis';
import {
  DshDurableObjectHarness,
  adaptCloudflareDurableStorage,
  createDshDurableObjectRuntime,
} from '../src/index.ts';
import { createTestSqliteHandle } from '../../dsh-durable-core/tests/sqlite-test-handle.ts';

test('adaptCloudflareDurableStorage + DshDurableObjectHarness coordinates SQLite, alarms, and flush', async () => {
  const sqlite = createTestSqliteHandle();
  const kvMap = new Map<string, unknown>();
  const alarms: (number | Date)[] = [];
  const waitUntilPromises: Promise<void>[] = [];

  const mockDoStorage = {
    sql: sqlite.sql,
    transactionSync: sqlite.transactionSync,
    sync: sqlite.sync,
    get: async (key: string) => kvMap.get(key),
    put: async (key: string, value: unknown) => {
      kvMap.set(key, value);
    },
    delete: async (key: string) => kvMap.delete(key),
    list: async (opts?: { prefix?: string }) => {
      const out = new Map<string, unknown>();
      for (const [k, v] of kvMap) {
        if (!opts?.prefix || k.startsWith(opts.prefix)) out.set(k, v);
      }
      return out;
    },
    setAlarm: async (scheduledTime: number | Date) => {
      alarms.push(scheduledTime);
    },
    deleteAlarm: async () => {
      alarms.length = 0;
    },
  } as unknown as DurableObjectStorage;

  const mockState: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'> = {
    blockConcurrencyWhile: fn => fn(),
    waitUntil: p => {
      waitUntilPromises.push(p.then(() => undefined));
    },
  };

  const adapted = adaptCloudflareDurableStorage(mockDoStorage, p => mockState.waitUntil(p));
  let flushed = false;
  const harness = new DshDurableObjectHarness({
    state: mockState,
    clock: adapted.clock,
    onFlush: async () => {
      flushed = true;
    },
  });

  const ctx = new Context();
  const persistence = await harness.blockConcurrencyWhile(async () => adapted.createSessionPersistence(ctx));
  const handle = await persistence.create({
    version: 4,
    id: 'do-session-1' as never,
    createdAt: 1000,
    isSeeded: false,
  });
  await handle.close();

  let alarmWoke = 0;
  adapted.clock.createTimer(() => {
    alarmWoke += 1;
  }, 50);
  harness.onAlarm();
  assert.equal(alarmWoke, 1);

  await harness.confirmWakeup();
  await harness.flush();
  await Promise.all(waitUntilPromises);

  assert.equal(flushed, true);
  assert.ok(alarms.length >= 1);
  sqlite.close();
});

test('Phase 3 E2E: createDshDurableObjectRuntime survives full hibernation and wakeup over SQLite', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-durable-do-e2e-'));
  const dbPath = join(dir, 'do-state.sqlite');
  const kvMap = new Map<string, unknown>();
  const alarms: (number | Date)[] = [];

  const makeStorageAndState = (sqlite: ReturnType<typeof createTestSqliteHandle>) => {
    const storage = {
      sql: sqlite.sql,
      transactionSync: sqlite.transactionSync,
      sync: sqlite.sync,
      get: async (key: string) => kvMap.get(key),
      put: async (key: string, value: unknown) => {
        kvMap.set(key, value);
      },
      delete: async (key: string) => kvMap.delete(key),
      list: async (opts?: { prefix?: string }) => {
        const out = new Map<string, unknown>();
        for (const [k, v] of kvMap) {
          if (!opts?.prefix || k.startsWith(opts.prefix)) out.set(k, v);
        }
        return out;
      },
      setAlarm: async (scheduledTime: number | Date) => {
        alarms.push(scheduledTime);
      },
      deleteAlarm: async () => {
        alarms.length = 0;
      },
    } as unknown as DurableObjectStorage;

    const state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'> = {
      blockConcurrencyWhile: fn => fn(),
      waitUntil: () => {},
    };
    return { storage, state };
  };

  try {
    // 1. Boot DO runtime #1, create session + in-flight billing call + requestId + approval, then hibernate.
    const sql1 = createTestSqliteHandle(dbPath);
    const env1 = makeStorageAndState(sql1);
    const rt1 = await createDshDurableObjectRuntime({ state: env1.state, storage: env1.storage });

    const handle1 = await rt1.sessionPersistence.create({
      version: 4,
      id: 'do-e2e-1' as never,
      createdAt: 1000,
      isSeeded: false,
    });
    await handle1.append([
      { type: 'turn/start', seq: 0 as never, time: 1001, data: { turn: 1 } },
    ]);

    assert.deepEqual(await rt1.policy.requests.begin('req-do-1', 'fp-do'), { kind: 'admitted' });
    rt1.policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
    assert.deepEqual(await rt1.policy.toolReplay.prepareExecution('call-do-bill', 'charge_credits'), {
      action: 'execute',
    });

    const approval = await rt1.approvals.issue({ v: 1, tool: 'deploy_worker' });
    const alarmsBeforeIdleHibernate = alarms.length;
    await rt1.hibernate();
    assert.equal(alarms.length, alarmsBeforeIdleHibernate);
    sql1.close();

    // 2. Wake up brand-new DO runtime #2 on the same SQLite file.
    const sql2 = createTestSqliteHandle(dbPath);
    const env2 = makeStorageAndState(sql2);
    const rt2 = await createDshDurableObjectRuntime({ state: env2.state, storage: env2.storage });
    rt2.policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });

    const reopened = await rt2.sessionPersistence.open('do-e2e-1' as never, 'write');
    assert.equal((await reopened.read()).events.length, 1);

    assert.deepEqual(await rt2.policy.requests.begin('req-do-1', 'fp-do'), {
      kind: 'duplicate',
      status: 'in-flight',
    });
    assert.deepEqual(await rt2.policy.toolReplay.prepareExecution('call-do-bill', 'charge_credits'), {
      action: 'block',
      reason: 'requires_reconciliation',
      sideEffect: 'billing',
      replay: 'never',
    });

    await rt2.approvals.decide(approval.id, approval.token, 'approve');
    await rt2.approvals.redeem(approval.id, approval.token);

    let woke = 0;
    rt2.clock.createTimer(() => {
      woke += 1;
    }, 10);
    rt2.harness.onAlarm();
    assert.equal(woke, 1);

    const alarmsBeforeKeepWakeup = alarms.length;
    await rt2.hibernate({ keepWakeup: true });
    assert.equal(alarms.length, alarmsBeforeKeepWakeup + 1);
    sql2.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('DshDurableObjectHarness.flush() syncs sessionPersistence and hibernate() completes teardown on sync error', async () => {
  const sqlite = createTestSqliteHandle(':memory:');
  let syncCalls = 0;
  let failSync = false;
  const kvMap = new Map<string, unknown>();

  const storage = {
    sql: sqlite.sql,
    transactionSync: sqlite.transactionSync,
    sync: async () => {
      syncCalls += 1;
      if (failSync) {
        throw new Error('simulated sync failure');
      }
      await sqlite.sync();
    },
    get: async (key: string) => kvMap.get(key),
    put: async (key: string, value: unknown) => {
      kvMap.set(key, value);
    },
    delete: async (key: string) => kvMap.delete(key),
    list: async () => new Map<string, unknown>(),
    setAlarm: async () => {},
    deleteAlarm: async () => {},
  } as unknown as DurableObjectStorage;

  const state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'> = {
    blockConcurrencyWhile: fn => fn(),
    waitUntil: () => {},
  };

  const rt = await createDshDurableObjectRuntime({ state, storage });
  const handle = await rt.sessionPersistence.create({
    version: 4,
    id: 'do-flush-1' as never,
    createdAt: 1000,
    isSeeded: false,
  });
  const beforeFlush = syncCalls;
  await rt.harness.flush();
  assert.ok(syncCalls > beforeFlush, 'Expected harness.flush() to flush active session handles');

  failSync = true;
  await assert.rejects(
    () => rt.hibernate(),
    (err: unknown) =>
      err instanceof AggregateError &&
      err.errors.some(inner => inner instanceof Error && inner.message === 'simulated sync failure'),
  );
  // Approvals and backend should still have been closed despite sync failure.
  await assert.rejects(() => rt.approvals.issue({ v: 1, tool: 'noop' }), /not open/);
  await handle.close().catch(() => undefined);
  sqlite.close();
});
