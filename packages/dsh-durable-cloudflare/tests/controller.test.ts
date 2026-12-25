import assert from 'node:assert/strict';
import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import test from 'node:test';
import type { DurableObjectStorage, WebSocket as CfWebSocket } from '@cloudflare/workers-types';
import type { DurableSqlHandle, DurableSqlValue } from '@aiapp-dsh/dsh-durable-core';
import { createDshDurableObjectController } from '../src/controller.ts';

function createTestSql(): DurableSqlHandle & { close(): void } {
  const db = new DatabaseSync(':memory:');
  return {
    sql: {
      exec<T extends Record<string, DurableSqlValue> = Record<string, DurableSqlValue>>(
        query: string,
        ...bindings: unknown[]
      ) {
        const stmt = db.prepare(query);
        const rows = stmt.all(...(bindings as SQLInputValue[])) as T[];
        return { toArray: () => rows };
      },
    },
    transactionSync<T>(closure: () => T): T {
      db.exec('BEGIN IMMEDIATE');
      try {
        const result = closure();
        db.exec('COMMIT');
        return result;
      } catch (error) {
        db.exec('ROLLBACK');
        throw error;
      }
    },
    sync: async () => {},
    close: () => db.close(),
  };
}

test('createDshDurableObjectController supports retryable lazy boot, custom routes, ws/alarm, and hibernate reboot', async () => {
  const sql = createTestSql();
  let failBootOnce = true;
  const kvMap = new Map<string, unknown>();

  const storage = {
    sql: sql.sql,
    transactionSync: sql.transactionSync,
    sync: sql.sync,
    get: async (k: string) => kvMap.get(k),
    put: async (k: string, v: unknown) => {
      kvMap.set(k, v);
    },
    delete: async (k: string) => kvMap.delete(k),
    list: async () => new Map<string, unknown>(),
    setAlarm: async () => {},
    deleteAlarm: async () => {},
  } as unknown as DurableObjectStorage;

  const sockets = new Map<CfWebSocket, string[]>();
  const controller = createDshDurableObjectController({
    state: {
      blockConcurrencyWhile: fn => {
        if (failBootOnce) {
          failBootOnce = false;
          return Promise.reject(new Error('transient storage boot failure'));
        }
        return fn();
      },
      waitUntil: () => {},
      acceptWebSocket(ws, tags = []) {
        sockets.set(ws, [...tags]);
      },
      getWebSockets(tag) {
        if (tag === undefined) return [...sockets.keys()];
        return [...sockets.entries()].filter(([, t]) => t.includes(tag)).map(([ws]) => ws);
      },
    },
    storage,
    async onCustomFetch(request) {
      if (new URL(request.url).pathname === '/custom') {
        return new Response(JSON.stringify({ custom: true }), { status: 200 });
      }
      return undefined;
    },
  });

  // First boot fails during approvals.open() -> controller resets bootPromise so retry succeeds.
  await assert.rejects(() => controller.fetch(new Request('https://do.test/health')), /transient storage boot failure/);

  const health = await controller.fetch(new Request('https://do.test/health'));
  assert.equal(health.status, 200);
  assert.deepEqual(await health.json(), { ok: true });

  const custom = await controller.fetch(new Request('https://do.test/custom'));
  assert.deepEqual(await custom.json(), { custom: true });

  // Verify webSocketMessage + alarm dispatch.
  const sent: unknown[] = [];
  const fakeWs = {
    send(data: string) {
      sent.push(JSON.parse(data));
    },
    serializeAttachment() {},
    deserializeAttachment() {
      return null;
    },
  } as unknown as CfWebSocket;
  await controller.webSocketMessage(fakeWs, JSON.stringify({ type: 'ping' }));
  assert.deepEqual(sent, [{ type: 'pong' }]);

  const rt1 = await controller.getRuntime();
  let fired = 0;
  rt1.clock.createTimer(() => {
    fired += 1;
  }, 10);
  await controller.alarm();
  assert.equal(fired, 1);

  // Hibernate, then verify next fetch cleanly re-boots a fresh runtime.
  await controller.hibernate();
  const rt2 = await controller.getRuntime();
  assert.notEqual(rt1, rt2);

  // Concurrent fetch() during hibernate() waits for hibernation to finish before booting runtime #3.
  const h = await rt2.sessionPersistence.create({
    version: 4,
    id: 'ctrl-race-1' as never,
    createdAt: 1000,
    isSeeded: false,
  });
  await h.append([{ type: 'turn/start', seq: 0 as never, time: 1001, data: { turn: 1 } }]);

  let releaseSync!: () => void;
  const syncPaused = new Promise<void>(resolve => {
    releaseSync = resolve;
  });
  let syncStartedResolve!: () => void;
  const syncStarted = new Promise<void>(resolve => {
    syncStartedResolve = resolve;
  });
  const origSync = storage.sync;
  let pauseOnce = true;
  (storage as { sync: () => Promise<void> }).sync = async () => {
    if (pauseOnce) {
      pauseOnce = false;
      syncStartedResolve();
      await syncPaused;
    }
    return origSync.call(storage);
  };

  const hibPromise = controller.hibernate();
  await syncStarted;
  let rebootResolved = false;
  const rebootPromise = controller.fetch(new Request('https://do.test/health')).then(res => {
    rebootResolved = true;
    return res;
  });
  await new Promise(resolve => setTimeout(resolve, 15));
  assert.equal(rebootResolved, false);

  releaseSync();
  await hibPromise;
  const rebootRes = await rebootPromise;
  assert.equal(rebootRes.status, 200);
  const rt3 = await controller.getRuntime();
  assert.notEqual(rt2, rt3);

  await controller.hibernate();
  sql.close();
});

test('createDshDurableObjectController wakes cold-evicted scheduled tasks via alarm()', async () => {
  const sql = createTestSql();
  const kvMap = new Map<string, unknown>();
  const storage = {
    sql: sql.sql,
    transactionSync: sql.transactionSync,
    sync: sql.sync,
    get: async (k: string) => kvMap.get(k),
    put: async (k: string, v: unknown) => {
      kvMap.set(k, v);
    },
    delete: async (k: string) => kvMap.delete(k),
    list: async () => new Map<string, unknown>(),
    setAlarm: async () => {},
    deleteAlarm: async () => {},
  } as unknown as DurableObjectStorage;

  const firedTasks: string[] = [];
  const makeController = () =>
    createDshDurableObjectController({
      state: {
        blockConcurrencyWhile: fn => fn(),
        waitUntil: () => {},
      },
      storage,
      onScheduledTaskDue(task) {
        firedTasks.push(task.id);
      },
    });

  const c1 = makeController();
  const rt1 = await c1.getRuntime();
  const task = await rt1.scheduler.scheduleSleep('cold-sess' as never, 0, { hello: 'world' });
  await c1.hibernate();

  // Simulate cold eviction with a brand-new controller instance on the same SQLite DB.
  const c2 = makeController();
  await c2.alarm();
  assert.deepEqual(firedTasks, [task.id]);
  const rt2 = await c2.getRuntime();
  assert.equal(rt2.scheduler.getTask(task.id)?.status, 'resolved');

  await c2.hibernate();
  sql.close();
});
