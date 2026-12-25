import assert from 'node:assert/strict';
import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import {
  DurableSessionPersistence,
  DurableStorageBackend,
  createDurableHarness,
  createDurableToolApprovalLedger,
  createSessionEventStream,
  openDurablePolicyRuntime,
  type DurableSqlHandle,
  type DurableSqlValue,
} from '../src/index.ts';
import { Storage } from '@deepseek-ai/dsh-storage';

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

test('SessionEventStream.subscribeWithCatchUp delivers zero-gap, zero-duplicate events across concurrent live writes', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const sid = SessionId('stream-sess-1');

  const writeHandle = await persistence.create({
    version: SESSION_FORMAT_VERSION,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await writeHandle.append([
    { type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } },
    { type: 'step/start', seq: SessionSeq(1), time: 1002, data: { turn: 1, step: 1 } },
  ]);

  let releaseRead!: () => void;
  const readPaused = new Promise<void>(resolve => {
    releaseRead = resolve;
  });
  let readStartedResolve!: () => void;
  const readStarted = new Promise<void>(resolve => {
    readStartedResolve = resolve;
  });

  const wrappedPersistence = {
    async open(id: SessionId, access: 'read' | 'write') {
      const handle = await persistence.open(id, access);
      if (access !== 'read') return handle;
      return {
        ...handle,
        header: handle.header,
        id: handle.id,
        access: handle.access,
        inheritedEventCount: handle.inheritedEventCount,
        async read(offset?: number, length?: number) {
          readStartedResolve();
          await readPaused;
          return handle.read(offset, length);
        },
        close: () => handle.close(),
      };
    },
  } as unknown as DurableSessionPersistence;

  const stream = createSessionEventStream(wrappedPersistence);
  const received: number[] = [];
  let catchUpNextSeq: number | undefined;

  const subPromise = stream.subscribeWithCatchUp(sid, {
    afterSeq: 0,
    onEvent(ev) {
      received.push(ev.seq);
    },
    onCatchUpComplete(nextSeq) {
      catchUpNextSeq = nextSeq;
    },
  });

  await readStarted;
  // While catch-up read is paused in flight, append seq 2 and publish it live.
  await stream.appendAndPublish(writeHandle, [
    { type: 'step/end', seq: SessionSeq(2), time: 1003, data: { turn: 1, step: 1 } },
  ]);
  releaseRead();

  const unsubscribe = await subPromise;
  // Emit seq 3 live after catch-up finishes.
  await stream.appendAndPublish(writeHandle, [
    { type: 'turn/end', seq: SessionSeq(3), time: 1004, data: { turn: 1, reason: { kind: 'completed' } } } as SessionEvent,
  ]);

  assert.deepEqual(received, [0, 1, 2, 3]);
  assert.equal(catchUpNextSeq, 3);

  unsubscribe();
  await writeHandle.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('SessionEventStream suppresses deliveries if unsubscribed before catch-up resolves, and DurableHarness.events publishes repair closers', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  ctx.storage.backend.register('durable', backend);
  const sessionPersistence = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();

  const harness = createDurableHarness({ sessionPersistence, policy, approvals });
  const sid = SessionId('stream-recover-1');
  const h = await sessionPersistence.create({
    version: SESSION_FORMAT_VERSION,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await h.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } }]);
  await h.close();

  const liveTypes: string[] = [];
  const unsub = await harness.events.subscribeWithCatchUp(sid, {
    afterSeq: 1,
    onEvent(ev) {
      liveTypes.push(ev.type);
    },
  });

  const recovered = await harness.recoverSession(sid);
  await recovered.applyRepair();
  await recovered.handle.close();

  assert.deepEqual(liveTypes, ['turn/end']);
  unsub();

  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('SessionEventStream honors AbortSignal during catch-up and subscribeAll isolates throwing listeners', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const sid = SessionId('stream-abort-1');
  const writeHandle = await persistence.create({
    version: SESSION_FORMAT_VERSION,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await writeHandle.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } }]);

  let releaseRead!: () => void;
  const readPaused = new Promise<void>(resolve => {
    releaseRead = resolve;
  });
  let readStartedResolve!: () => void;
  const readStarted = new Promise<void>(resolve => {
    readStartedResolve = resolve;
  });

  const wrappedPersistence = {
    async open(id: SessionId, access: 'read' | 'write') {
      const handle = await persistence.open(id, access);
      if (access !== 'read') return handle;
      return {
        ...handle,
        header: handle.header,
        id: handle.id,
        access: handle.access,
        inheritedEventCount: handle.inheritedEventCount,
        async read(offset?: number, length?: number) {
          readStartedResolve();
          await readPaused;
          return handle.read(offset, length);
        },
        close: () => handle.close(),
      };
    },
  } as unknown as DurableSessionPersistence;

  const stream = createSessionEventStream(wrappedPersistence);
  const controller = new AbortController();
  const delivered: number[] = [];
  let catchUpCalled = false;

  const subPromise = stream.subscribeWithCatchUp(sid, {
    afterSeq: 0,
    signal: controller.signal,
    onEvent(ev) {
      delivered.push(ev.seq);
    },
    onCatchUpComplete() {
      catchUpCalled = true;
    },
  });

  await readStarted;
  controller.abort();
  releaseRead();

  const unsub = await subPromise;
  assert.deepEqual(delivered, []);
  assert.equal(catchUpCalled, false);
  unsub();

  const globalBatches: Array<{ id: SessionId; count: number }> = [];
  const unsubBad = stream.subscribeAll(() => {
    throw new Error('listener fault');
  });
  const unsubGood = stream.subscribeAll((id, events) => {
    globalBatches.push({ id, count: events.length });
  });
  await stream.appendAndPublish(writeHandle, [
    { type: 'turn/end', seq: SessionSeq(1), time: 1002, data: { turn: 1, reason: { kind: 'completed' } } } as SessionEvent,
  ]);
  assert.deepEqual(globalBatches, [{ id: sid, count: 1 }]);
  unsubBad();
  unsubGood();

  await writeHandle.close();
  await ctx.fiber.dispose();
  sql.close();
});
