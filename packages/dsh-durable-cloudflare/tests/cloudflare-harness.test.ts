import assert from 'node:assert/strict';
import test from 'node:test';
import type { DurableObjectState, DurableObjectStorage } from '@cloudflare/workers-types';
import { Context } from '@deepseek-ai/cordis';
import { DshDurableObjectHarness, adaptCloudflareDurableStorage } from '../src/index.ts';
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
