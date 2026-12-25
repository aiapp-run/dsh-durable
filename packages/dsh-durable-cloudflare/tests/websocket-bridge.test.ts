import assert from 'node:assert/strict';
import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import test from 'node:test';
import type { DurableObjectState, WebSocket } from '@cloudflare/workers-types';
import { Context } from '@deepseek-ai/cordis';
import {
  DurableSessionPersistence,
  type DurableSqlHandle,
  type DurableSqlValue,
  type SessionEventStream,
} from '@aiapp-dsh/dsh-durable-core';
import { createDshDurableObjectRuntime } from '../src/do-harness.ts';
import { createHibernatableSessionBridge } from '../src/websocket-bridge.ts';

type SessionId = Parameters<SessionEventStream['publish']>[0];
type SessionEvent = Parameters<SessionEventStream['publish']>[1][number];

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

interface FakeSocketRecord {
  readonly ws: WebSocket;
  readonly sent: unknown[];
  readonly tags: string[];
  attachment: unknown;
}

function createFakeDoSocketHub() {
  const sockets: FakeSocketRecord[] = [];

  const createSocket = (): FakeSocketRecord => {
    const record: FakeSocketRecord = {
      sent: [],
      tags: [],
      attachment: null,
      ws: {
        send(data: string | ArrayBuffer) {
          record.sent.push(typeof data === 'string' ? JSON.parse(data) : data);
        },
        serializeAttachment(value: unknown) {
          record.attachment = structuredClone(value);
        },
        deserializeAttachment() {
          return record.attachment === null ? null : structuredClone(record.attachment);
        },
      } as unknown as WebSocket,
    };
    return record;
  };

  const state: Pick<DurableObjectState, 'acceptWebSocket' | 'getWebSockets'> = {
    acceptWebSocket(ws: WebSocket, tags: string[] = []) {
      const found = sockets.find(item => item.ws === ws);
      if (found) {
        found.tags.splice(0, found.tags.length, ...tags);
      }
    },
    getWebSockets(tag?: string) {
      if (tag === undefined) return sockets.map(s => s.ws);
      return sockets.filter(s => s.tags.includes(tag)).map(s => s.ws);
    },
  };

  return {
    state,
    addSocket(): FakeSocketRecord {
      const rec = createSocket();
      sockets.push(rec);
      return rec;
    },
  };
}

test('createHibernatableSessionBridge preserves cursor across hibernation, deduplicates live broadcasts, and handles frames safely', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const sid = 'ws-sess-1' as SessionId;
  const writeHandle = await persistence.create({
    version: 4,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  const ev0 = { type: 'turn/start', seq: 0 as never, time: 1001, data: { turn: 1 } } as SessionEvent;
  const ev1 = { type: 'step/start', seq: 1 as never, time: 1002, data: { turn: 1, step: 1 } } as SessionEvent;
  await writeHandle.append([ev0, ev1]);

  const hub = createFakeDoSocketHub();
  const sock = hub.addSocket();

  // Bridge #1 attaches socket and replays seq 0..1.
  const bridge1 = createHibernatableSessionBridge({
    state: hub.state,
    sessionPersistence: persistence,
    maxFrameBytes: 128,
  });
  const attached = await bridge1.attachSocket(sock.ws, sid, 0);
  assert.equal(attached.nextSeq, 2);
  assert.equal(sock.sent.length, 3);
  assert.deepEqual(sock.sent[2], { type: 'session/caught_up', sessionId: sid, nextSeq: 2 });
  bridge1.dispose();

  // Simulate DO hibernation wake-up: new bridge #2 uses ws.deserializeAttachment().
  const bridge2 = createHibernatableSessionBridge({
    state: hub.state,
    sessionPersistence: persistence,
    maxFrameBytes: 128,
  });

  const ev2 = { type: 'step/end', seq: 2 as never, time: 1003, data: { turn: 1, step: 1 } } as SessionEvent;
  await writeHandle.append([ev2]);

  sock.sent.length = 0;
  // Pass overlapping [ev1, ev2] -> only ev2 should be sent!
  const delivered = bridge2.broadcastSessionEvents(sid, [ev1, ev2]);
  assert.equal(delivered, 1);
  assert.equal(sock.sent.length, 1);
  assert.equal((sock.sent[0] as { event: SessionEvent }).event.seq, 2);

  // ping -> pong & session/resume -> replays full log.
  sock.sent.length = 0;
  await bridge2.handleWebSocketMessage(sock.ws, JSON.stringify({ type: 'ping' }));
  assert.deepEqual(sock.sent[0], { type: 'pong' });

  sock.sent.length = 0;
  await bridge2.handleWebSocketMessage(sock.ws, JSON.stringify({ type: 'session/resume', afterSeq: 0 }));
  assert.equal(sock.sent.length, 4);

  // Oversized & malformed frames fail closed with structured error frames.
  sock.sent.length = 0;
  await bridge2.handleWebSocketMessage(sock.ws, 'x'.repeat(256));
  assert.equal(Reflect.get(sock.sent[0] as object, 'code'), 'FRAME_TOO_LARGE');

  sock.sent.length = 0;
  await bridge2.handleWebSocketMessage(sock.ws, '{not-json');
  assert.equal(Reflect.get(sock.sent[0] as object, 'code'), 'INVALID_FRAME');

  // Missing session during session/resume returns RESUME_FAILED instead of throwing.
  sock.ws.serializeAttachment({ v: 1, sessionId: 'missing-session' as SessionId, lastSentSeq: -1 });
  sock.sent.length = 0;
  await bridge2.handleWebSocketMessage(sock.ws, JSON.stringify({ type: 'session/resume', afterSeq: 0 }));
  assert.equal(Reflect.get(sock.sent[0] as object, 'code'), 'RESUME_FAILED');

  bridge2.dispose();
  await writeHandle.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('createHibernatableSessionBridge buffers concurrent broadcasts during attachSocket and wires into createDshDurableObjectRuntime', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const sid = 'ws-race-1' as SessionId;
  const writeHandle = await persistence.create({
    version: 4,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  const ev0 = { type: 'turn/start', seq: 0 as never, time: 1001, data: { turn: 1 } } as SessionEvent;
  const ev1 = { type: 'step/start', seq: 1 as never, time: 1002, data: { turn: 1, step: 1 } } as SessionEvent;
  await writeHandle.append([ev0]);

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

  const hub = createFakeDoSocketHub();
  const sock = hub.addSocket();
  const bridge = createHibernatableSessionBridge({
    state: hub.state,
    sessionPersistence: wrappedPersistence,
  });

  const attachPromise = bridge.attachSocket(sock.ws, sid, 0);
  await readStarted;
  // Broadcast ev1 while attachSocket read() is still in flight.
  await writeHandle.append([ev1]);
  bridge.broadcastSessionEvents(sid, [ev1]);
  releaseRead();

  const attached = await attachPromise;
  assert.equal(attached.nextSeq, 2);
  assert.deepEqual(
    sock.sent.map(frame => Reflect.get(frame as object, 'type')),
    ['session/event', 'session/event', 'session/caught_up'],
  );
  assert.equal((sock.sent[0] as { event: SessionEvent }).event.seq, 0);
  assert.equal((sock.sent[1] as { event: SessionEvent }).event.seq, 1);

  bridge.dispose();
  await writeHandle.close();
  await ctx.fiber.dispose();
  sql.close();

  // Verify createDshDurableObjectRuntime auto-wires websocketBridge + sessionStream.
  const doSql = createTestSql();
  const doHub = createFakeDoSocketHub();
  const doSock = doHub.addSocket();
  const kvMap = new Map<string, unknown>();
  const storage = {
    sql: doSql.sql,
    transactionSync: doSql.transactionSync,
    sync: doSql.sync,
    get: async (k: string) => kvMap.get(k),
    put: async (k: string, v: unknown) => {
      kvMap.set(k, v);
    },
    delete: async (k: string) => kvMap.delete(k),
    list: async () => new Map<string, unknown>(),
    setAlarm: async () => {},
    deleteAlarm: async () => {},
  } as never;

  const rt = await createDshDurableObjectRuntime({
    state: {
      blockConcurrencyWhile: fn => fn(),
      waitUntil: () => {},
      acceptWebSocket: doHub.state.acceptWebSocket,
      getWebSockets: doHub.state.getWebSockets,
    },
    storage,
  });
  assert.ok(rt.websocketBridge);

  const rtSid = 'do-ws-1' as SessionId;
  const rtHandle = await rt.sessionPersistence.create({
    version: 4,
    id: rtSid,
    createdAt: 1000,
    isSeeded: false,
  });
  await rt.websocketBridge.attachSocket(doSock.ws, rtSid, 0);
  doSock.sent.length = 0;

  await rt.durableHarness.events.appendAndPublish(rtHandle, [ev0]);
  assert.equal(doSock.sent.length, 1);
  assert.equal((doSock.sent[0] as { event: SessionEvent }).event.seq, 0);

  await rtHandle.close();
  await rt.hibernate();
  doSql.close();
});

test('createHibernatableSessionBridge short-circuits replay and skips caught_up when ws.send throws mid-replay', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const sid = 'ws-broken-1' as SessionId;
  const writeHandle = await persistence.create({
    version: 4,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await writeHandle.append([
    { type: 'turn/start', seq: 0 as never, time: 1001, data: { turn: 1 } } as SessionEvent,
    { type: 'step/start', seq: 1 as never, time: 1002, data: { turn: 1, step: 1 } } as SessionEvent,
  ]);

  const sent: unknown[] = [];
  let attachment: unknown = null;
  let sendCalls = 0;
  const brokenWs = {
    send(data: string) {
      sendCalls += 1;
      if (sendCalls === 2) {
        throw new Error('socket closed');
      }
      sent.push(JSON.parse(data));
    },
    serializeAttachment(value: unknown) {
      attachment = structuredClone(value);
    },
    deserializeAttachment() {
      return attachment === null ? null : structuredClone(attachment);
    },
  } as unknown as WebSocket;

  const bridge = createHibernatableSessionBridge({
    state: {
      acceptWebSocket() {},
      getWebSockets() {
        return [brokenWs];
      },
    },
    sessionPersistence: persistence,
  });

  const res = await bridge.attachSocket(brokenWs, sid, 0);
  assert.equal(res.nextSeq, 1);
  assert.equal(sent.length, 1);
  assert.deepEqual(attachment, { v: 1, sessionId: sid, lastSentSeq: 0 });

  bridge.dispose();
  await writeHandle.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('createHibernatableSessionBridge serializes concurrent session/resume calls and closes socket on attach failure', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const sid = 'ws-serial-1' as SessionId;
  const writeHandle = await persistence.create({
    version: 4,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await writeHandle.append([
    { type: 'turn/start', seq: 0 as never, time: 1001, data: { turn: 1 } } as SessionEvent,
    { type: 'step/start', seq: 1 as never, time: 1002, data: { turn: 1, step: 1 } } as SessionEvent,
  ]);
  await writeHandle.close();

  const hub = createFakeDoSocketHub();
  const sock = hub.addSocket();
  const bridge = createHibernatableSessionBridge({
    state: hub.state,
    sessionPersistence: persistence,
  });

  await bridge.attachSocket(sock.ws, sid, 0);
  sock.sent.length = 0;

  await Promise.all([
    bridge.handleWebSocketMessage(sock.ws, JSON.stringify({ type: 'session/resume', afterSeq: 0 })),
    bridge.handleWebSocketMessage(sock.ws, JSON.stringify({ type: 'session/resume', afterSeq: 1 })),
  ]);

  const caughtUp = sock.sent.filter(f => Reflect.get(f as object, 'type') === 'session/caught_up');
  assert.equal(caughtUp.length, 2);

  let closeCode: number | undefined;
  const failingBridge = createHibernatableSessionBridge({
    state: {
      acceptWebSocket() {},
      getWebSockets() {
        return [];
      },
    },
    sessionPersistence: persistence,
  });
  const badWs = {
    send() {},
    close(code?: number) {
      closeCode = code;
    },
    serializeAttachment() {},
    deserializeAttachment() {
      return null;
    },
  } as unknown as WebSocket;

  await assert.rejects(() => failingBridge.attachSocket(badWs, 'missing-session' as SessionId, 0));
  assert.equal(closeCode, 1011);

  failingBridge.dispose();
  bridge.dispose();
  await ctx.fiber.dispose();
  sql.close();
});

test('createHibernatableSessionBridge replays missed entity changes via afterEntitySeq and session/resume', async () => {
  const sql = createTestSql();
  const hub = createFakeDoSocketHub();
  const sock = hub.addSocket();
  const rt = await createDshDurableObjectRuntime({
    state: {
      blockConcurrencyWhile: fn => fn(),
      waitUntil: () => {},
      acceptWebSocket: hub.state.acceptWebSocket,
      getWebSockets: hub.state.getWebSockets,
    },
    storage: {
      sql: sql.sql,
      transactionSync: sql.transactionSync,
      sync: sql.sync,
      get: async () => undefined,
      put: async () => {},
      delete: async () => false,
      list: async () => new Map<string, unknown>(),
      setAlarm: async () => {},
      deleteAlarm: async () => {},
    } as never,
  });

  const sid = 'ws-ent-1' as SessionId;
  const h = await rt.sessionPersistence.create({
    version: 4,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await h.close();

  await rt.entityStore.putRaw({
    scope: 'session',
    sessionId: sid,
    entityType: 'plugin:app/todo',
    entityId: 't1',
    value: { title: 'first' },
  });
  await rt.entityStore.putRaw({
    scope: 'session',
    sessionId: sid,
    entityType: 'plugin:app/todo',
    entityId: 't2',
    value: { title: 'second' },
  });

  const res = await rt.websocketBridge!.attachSocket(sock.ws, sid, 0, 1);
  assert.equal(res.nextEntitySeq, 2);
  assert.equal(res.entitySyncTruncated, false);
  assert.deepEqual(
    sock.sent.map(f => Reflect.get(f as object, 'type')),
    ['entity/update', 'session/caught_up'],
  );
  assert.equal((sock.sent[0] as { entityId: string; entitySeq: number }).entityId, 't2');
  assert.equal((sock.sent[0] as { entityId: string; entitySeq: number }).entitySeq, 1);

  sock.sent.length = 0;
  await rt.websocketBridge!.handleWebSocketMessage(
    sock.ws,
    JSON.stringify({ type: 'session/resume', afterSeq: 0, afterEntitySeq: 0 }),
  );
  assert.deepEqual(
    sock.sent.map(f => Reflect.get(f as object, 'type')),
    ['entity/update', 'entity/update', 'session/caught_up'],
  );

  await rt.hibernate();
  sql.close();
});

test('createHibernatableSessionBridge broadcasts session/delta and presence/update across attach and close', async () => {
  const sql = createTestSql();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const sid = 'ws-presence-1' as SessionId;
  const h = await persistence.create({ version: 4, id: sid, createdAt: 1000, isSeeded: false });
  await h.close();

  const hub = createFakeDoSocketHub();
  const s1 = hub.addSocket();
  const s2 = hub.addSocket();
  const bridge = createHibernatableSessionBridge({
    state: hub.state,
    sessionPersistence: persistence,
  });

  await bridge.attachSocket(s1.ws, sid, 0);
  await bridge.attachSocket(s2.ws, sid, 0);
  s1.sent.length = 0;
  s2.sent.length = 0;

  bridge.broadcastSessionDelta({ sessionId: sid, turn: 1, step: 1, channel: 'text', delta: 'hello' });
  assert.deepEqual(s1.sent[0], {
    type: 'session/delta',
    sessionId: sid,
    turn: 1,
    step: 1,
    channel: 'text',
    delta: 'hello',
  });

  await bridge.handleWebSocketMessage(s1.ws, JSON.stringify({ type: 'presence/set', clientId: 'c1', label: 'Alice', status: 'typing' }));
  await bridge.handleWebSocketMessage(s2.ws, JSON.stringify({ type: 'presence/set', clientId: 'c2', label: 'Bob', status: 'viewing' }));
  const lastS1 = s1.sent[s1.sent.length - 1] as { type: string; clients: Array<{ clientId: string }> };
  assert.equal(lastS1.type, 'presence/update');
  assert.deepEqual(lastS1.clients.map(c => c.clientId), ['c1', 'c2']);

  bridge.handleWebSocketClose(s2.ws);
  const afterClose = s1.sent[s1.sent.length - 1] as { type: string; clients: Array<{ clientId: string }> };
  assert.equal(afterClose.type, 'presence/update');
  assert.deepEqual(afterClose.clients.map(c => c.clientId), ['c1']);

  bridge.dispose();
  await ctx.fiber.dispose();
  sql.close();
});

test('createHibernatableSessionBridge replays missed entity changes via afterEntitySeq and session/resume', async () => {
  const sql = createTestSql();
  const hub = createFakeDoSocketHub();
  const sock = hub.addSocket();
  const rt = await createDshDurableObjectRuntime({
    state: {
      blockConcurrencyWhile: fn => fn(),
      waitUntil: () => {},
      acceptWebSocket: hub.state.acceptWebSocket,
      getWebSockets: hub.state.getWebSockets,
    },
    storage: {
      sql: sql.sql,
      transactionSync: sql.transactionSync,
      sync: sql.sync,
      get: async () => undefined,
      put: async () => {},
      delete: async () => false,
      list: async () => new Map<string, unknown>(),
      setAlarm: async () => {},
      deleteAlarm: async () => {},
    } as never,
  });

  const sid = 'ws-ent-1' as SessionId;
  const h = await rt.sessionPersistence.create({
    version: 4,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await h.close();

  await rt.entityStore.putRaw({
    scope: 'session',
    sessionId: sid,
    entityType: 'plugin:app/todo',
    entityId: 't1',
    value: { title: 'first' },
  });
  await rt.entityStore.putRaw({
    scope: 'session',
    sessionId: sid,
    entityType: 'plugin:app/todo',
    entityId: 't2',
    value: { title: 'second' },
  });

  const res = await rt.websocketBridge!.attachSocket(sock.ws, sid, 0, 1);
  assert.equal(res.nextEntitySeq, 2);
  assert.equal(res.entitySyncTruncated, false);
  assert.deepEqual(
    sock.sent.map(f => Reflect.get(f as object, 'type')),
    ['entity/update', 'session/caught_up'],
  );
  assert.equal((sock.sent[0] as { entityId: string; entitySeq: number }).entityId, 't2');
  assert.equal((sock.sent[0] as { entityId: string; entitySeq: number }).entitySeq, 1);

  sock.sent.length = 0;
  await rt.websocketBridge!.handleWebSocketMessage(
    sock.ws,
    JSON.stringify({ type: 'session/resume', afterSeq: 0, afterEntitySeq: 0 }),
  );
  assert.deepEqual(
    sock.sent.map(f => Reflect.get(f as object, 'type')),
    ['entity/update', 'entity/update', 'session/caught_up'],
  );

  await rt.hibernate();
  sql.close();
});

test('createHibernatableSessionBridge preserves lastSentEntitySeq across session event broadcasts and drains live entity updates without afterEntitySeq', async () => {
  const sql = createTestSql();
  const hub = createFakeDoSocketHub();
  const s1 = hub.addSocket();
  const s2 = hub.addSocket();
  const rt = await createDshDurableObjectRuntime({
    state: {
      blockConcurrencyWhile: fn => fn(),
      waitUntil: () => {},
      acceptWebSocket: hub.state.acceptWebSocket,
      getWebSockets: hub.state.getWebSockets,
    },
    storage: {
      sql: sql.sql,
      transactionSync: sql.transactionSync,
      sync: sql.sync,
      get: async () => undefined,
      put: async () => {},
      delete: async () => false,
      list: async () => new Map<string, unknown>(),
      setAlarm: async () => {},
      deleteAlarm: async () => {},
    } as never,
  });

  const sid = 'ws-entity-preserve-1' as SessionId;
  const h = await rt.sessionPersistence.create({ version: 4, id: sid, createdAt: 1000, isSeeded: false });
  await h.close();

  // 1. Attach s1 with afterEntitySeq=0, emit an entity update -> lastSentEntitySeq becomes 0.
  await rt.websocketBridge!.attachSocket(s1.ws, sid, 0, 0);
  await rt.entityStore.putRaw({
    scope: 'session',
    sessionId: sid,
    entityType: 'plugin:app/todo',
    entityId: 't1',
    value: { title: 'first' },
  });
  const attBeforeEvent = s1.ws.deserializeAttachment() as { lastSentEntitySeq?: number };
  assert.equal(attBeforeEvent.lastSentEntitySeq, 0);

  // 2. Broadcast a session event -> must preserve lastSentEntitySeq on attachment.
  rt.durableHarness.events.publish(sid, [
    { type: 'user/message', seq: 0, time: 1001, data: { content: 'hi' } } as never,
  ]);
  const attAfterEvent = s1.ws.deserializeAttachment() as { lastSentEntitySeq?: number; lastSentSeq: number };
  assert.equal(attAfterEvent.lastSentSeq, 0);
  assert.equal(attAfterEvent.lastSentEntitySeq, 0);

  // 3. Attach s2 WITHOUT afterEntitySeq while a live entity/update is emitted during attachSocket.
  // Wrap sessionPersistence.open to emit a live entity update while s2 is in-flight.
  const origOpen = rt.sessionPersistence.open.bind(rt.sessionPersistence);
  let emittedDuringAttach = false;
  rt.sessionPersistence.open = async (openSid, mode) => {
    const handle = await origOpen(openSid, mode);
    if (!emittedDuringAttach && openSid === sid && mode === 'read') {
      emittedDuringAttach = true;
      await rt.entityStore.putRaw({
        scope: 'session',
        sessionId: sid,
        entityType: 'plugin:app/todo',
        entityId: 't2-inflight',
        value: { title: 'in-flight' },
      });
    }
    return handle;
  };
  await rt.websocketBridge!.attachSocket(s2.ws, sid, 0);
  const s2EntityFrames = s2.sent.filter(f => Reflect.get(f as object, 'type') === 'entity/update');
  assert.equal(s2EntityFrames.length, 1);
  assert.equal((s2EntityFrames[0] as { entityId: string }).entityId, 't2-inflight');

  await rt.hibernate();
  sql.close();
});
