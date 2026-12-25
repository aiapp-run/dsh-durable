import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { StorageError } from '@deepseek-ai/dsh-storage';
import { createBotPersistErasureStep, createBotPersistStore } from '../src/bot-persist.ts';
import { DurableCredentials, type DurableCredentialsStorage } from '../src/credentials.ts';
import { DurableScheduleClock } from '../src/schedule-clock.ts';
import { DurableStorageBackend, STORAGE_UNIT_BYTES_CAP } from '../src/storage-backend.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

function createMemoryKv(): DurableCredentialsStorage {
  const map = new Map<string, unknown>();
  return {
    async get<T = unknown>(key: string) {
      return map.get(key) as T | undefined;
    },
    async put<T>(key: string, value: T) {
      map.set(key, value);
    },
    async delete(key: string) {
      return map.delete(key);
    },
    async list<T = unknown>(options?: { prefix?: string }) {
      const out = new Map<string, T>();
      for (const [k, v] of map) {
        if (!options?.prefix || k.startsWith(options.prefix)) {
          out.set(k, v as T);
        }
      }
      return out;
    },
  };
}

test('DurableStorageBackend persists records, quarantines corrupt JSON, and enforces budgets', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);

  const unit = await backend.kv.open({
    name: 'test_unit',
    version: 1,
    tables: ['items'],
    hasGlobal: true,
  });

  await unit.putRecord('items', 'k1', { count: 1 });
  await unit.setGlobal({ theme: 'dark' });

  // Inject corrupt JSON row directly into SQLite to verify quarantine-on-rot.
  sql.sql.exec("INSERT INTO dsh_storage_records VALUES ('test_unit', 'items', 'rot_row', '{broken')");
  const snap = await unit.loadAll();
  assert.deepEqual(snap.tables['items']?.['k1'], { count: 1 });
  assert.deepEqual(snap.global, { theme: 'dark' });
  assert.equal((snap as { corrupt?: unknown[] }).corrupt?.length, 1);

  // Oversized CJK value exceeding STORAGE_UNIT_BYTES_CAP is refused.
  const huge = '中'.repeat(STORAGE_UNIT_BYTES_CAP);
  await assert.rejects(() => unit.putRecord('items', 'huge', huge), StorageError);

  await backend.close();
  sql.close();
});

test('DurableScheduleClock schedules, cancels, fires, and confirms wakeup', async () => {
  const calls: string[] = [];
  const keepAliveWork: Promise<void>[] = [];
  const clock = new DurableScheduleClock(
    {
      async setAlarm(time) {
        calls.push(`set:${typeof time === 'number' ? 'num' : 'date'}`);
      },
      async deleteAlarm() {
        calls.push('delete');
      },
    },
    work => {
      keepAliveWork.push(work);
    },
  );

  let woke = 0;
  const cancel = clock.createTimer(() => {
    woke += 1;
  }, 500);
  cancel();
  clock.fire();
  assert.equal(woke, 0);

  clock.createTimer(() => {
    woke += 1;
  }, 100);
  clock.fire();
  assert.equal(woke, 1);

  await clock.confirmWakeup();
  await Promise.all(keepAliveWork);
  assert.ok(calls.includes('set:num'));
  assert.ok(calls.includes('delete'));
});

test('DurableCredentials stores and mutates records safely', async () => {
  const ctx = new Context();
  const creds = new DurableCredentials(ctx, createMemoryKv());
  await creds.set('openai:default' as never, 'sk-test-123');
  assert.deepEqual(await creds.resolve('openai:default' as never), {
    value: 'sk-test-123',
    source: 'host-storage',
  });
  await creds.unset('openai:default' as never);
  assert.equal(await creds.resolve('openai:default' as never), undefined);
});

test('BotPersistStore enforces CAS revision, transitions, and erasure step', async () => {
  const store = createBotPersistStore(createMemoryKv());
  const created = await store.createBot({ subjectId: 'user-1', botId: 'watcher', checkpoint: { cursor: 0 } });
  assert.equal(created.ok, true);
  if (!created.ok) return;

  const conflict = await store.transitionBot({
    subjectId: 'user-1',
    botId: 'watcher',
    expectedRevision: 99,
    toState: 'running',
  });
  assert.deepEqual(conflict, { ok: false, code: 'revision-conflict', currentRevision: 1 });

  const started = await store.transitionBot({
    subjectId: 'user-1',
    botId: 'watcher',
    expectedRevision: 1,
    toState: 'running',
    checkpoint: { cursor: 10 },
  });
  assert.equal(started.ok, true);

  const erasure = createBotPersistErasureStep(store);
  const deleted = await erasure.erase({ accountId: 'acc-1', subjectId: 'user-1' });
  assert.equal(deleted, 1);
  assert.deepEqual(await store.listBots('user-1'), []);
});

test('DurableScheduleClock.flush clears transient alarm failure after throwing once', async () => {
  let failNext = true;
  const clock = new DurableScheduleClock(
    {
      async setAlarm() {
        if (failNext) {
          failNext = false;
          throw new Error('transient alarm failure');
        }
      },
      async deleteAlarm() {},
    },
    work => {
      void work;
    },
  );

  clock.createTimer(() => {}, 10);
  await assert.rejects(() => clock.flush(), /transient alarm failure/);

  clock.createTimer(() => {}, 20);
  await clock.flush();
});

test('BotPersistStore serializes concurrent createBot and transitionBot operations and DurableCredentials rejects corrupt listRecords', async () => {
  const baseKv = createMemoryKv();
  const delayedKv: DurableCredentialsStorage = {
    async get<T = unknown>(key: string) {
      await new Promise(resolve => setTimeout(resolve, 5));
      return baseKv.get<T>(key);
    },
    async put<T>(key: string, value: T) {
      await new Promise(resolve => setTimeout(resolve, 5));
      return baseKv.put(key, value);
    },
    async delete(key: string) {
      return baseKv.delete(key);
    },
    async list<T = unknown>(options?: { prefix?: string }) {
      await new Promise(resolve => setTimeout(resolve, 5));
      return baseKv.list<T>(options);
    },
  };

  const store = createBotPersistStore(delayedKv, { maxBotsPerSubject: 1 });
  const [c1, c2] = await Promise.all([
    store.createBot({ subjectId: 'user-race', botId: 'bot-a' }),
    store.createBot({ subjectId: 'user-race', botId: 'bot-b' }),
  ]);
  const createdCount = [c1, c2].filter(r => r.ok).length;
  const capCount = [c1, c2].filter(r => !r.ok && r.code === 'bot-cap-reached').length;
  assert.equal(createdCount, 1);
  assert.equal(capCount, 1);

  const winnerBotId = c1.ok ? 'bot-a' : 'bot-b';
  const [t1, t2] = await Promise.all([
    store.transitionBot({ subjectId: 'user-race', botId: winnerBotId, expectedRevision: 1, toState: 'running' }),
    store.transitionBot({ subjectId: 'user-race', botId: winnerBotId, expectedRevision: 1, toState: 'running' }),
  ]);
  assert.equal([t1, t2].filter(r => r.ok).length, 1);
  assert.equal([t1, t2].filter(r => !r.ok && r.code === 'revision-conflict').length, 1);

  await baseKv.put('credential-record:openai:default', { corrupted: true });
  const creds = new DurableCredentials(new Context(), baseKv);
  await assert.rejects(() => creds.listRecords(), TypeError);
});
