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

  bridge2.dispose();
  await writeHandle.close();
  await ctx.fiber.dispose();
  sql.close();
});
